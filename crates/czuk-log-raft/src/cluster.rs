//! [`LocalCluster`], a `czuk-log` cluster whose replicas all run in one
//! process, with fault injection for tests and simulations.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use czuk_log::replica::{Replica, system_clock};
use czuk_log::{ConsensusTime, NodeId, Position, SessionPolicy, StateMachine};
use openraft::{BasicNode, Config, Raft, SnapshotPolicy};

use crate::disk::Disk;
use crate::machine::Machine;
use crate::primary::{Clock, Endpoint};
use crate::raft_log::RaftLog;
use crate::rng::SplitMix64;
use crate::router::{NetworkFaults, Router};

type NodeClock = Arc<dyn Fn(NodeId) -> ConsensusTime + Send + Sync>;

/// Error starting, crashing or restarting members of a [`LocalCluster`].
#[derive(Debug)]
pub struct ClusterError(String);

impl fmt::Display for ClusterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cluster error: {}", self.0)
    }
}

impl Error for ClusterError {}

fn cluster_error(error: impl fmt::Display) -> ClusterError {
    ClusterError(error.to_string())
}

/// A `czuk-log` cluster whose replicas all run in this process, with an
/// in-process network, storage kept in memory and majority quorums.
///
/// It exists for tests, simulations and development: products can exercise
/// their state machine on a real replicated log without a network. For
/// fault injection it can isolate members, lose and delay messages, crash
/// and restart members, and corrupt stored entries.
///
/// Each member's storage (its log and last snapshot) survives a
/// [`crash`](Self::crash); everything else the member held is lost, and
/// [`restart`](Self::restart) rebuilds it from that storage.
pub struct LocalCluster<S: StateMachine> {
    router: Router<S>,
    members: BTreeMap<u64, Member<S>>,
    session_policy: SessionPolicy,
    clock: NodeClock,
    /// Configuration of members added later.
    base: Config,
    deterministic: bool,
}

/// One member: its storage, its configuration and, unless it crashed, its
/// running replica.
struct Member<S: StateMachine> {
    disk: Disk,
    config: Arc<Config>,
    running: Option<RaftLog<S>>,
}

/// Configures a [`LocalCluster`]. Created by [`LocalCluster::builder`].
pub struct LocalClusterBuilder {
    size: u64,
    session_policy: SessionPolicy,
    clock: NodeClock,
    snapshot_after: Option<u64>,
    seed: Option<u64>,
}

impl LocalClusterBuilder {
    /// Number of voting members, numbered from 1. Default: 3.
    #[must_use]
    pub fn size(mut self, size: u64) -> Self {
        self.size = size;
        self
    }

    /// Client session policy of every replica. Default:
    /// [`SessionPolicy::default`].
    #[must_use]
    pub fn session_policy(mut self, policy: SessionPolicy) -> Self {
        self.session_policy = policy;
        self
    }

    /// Clock that primaries read to propose consensus time. Default: the
    /// system clock.
    #[must_use]
    pub fn clock(mut self, clock: impl Fn() -> ConsensusTime + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(move |_| clock());
        self
    }

    /// Gives each member its own clock, for example to simulate clocks that
    /// disagree. Replaces [`clock`](Self::clock).
    #[must_use]
    pub fn node_clock(
        mut self,
        clock: impl Fn(NodeId) -> ConsensusTime + Send + Sync + 'static,
    ) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Takes a snapshot every `entries` applied entries and drops the log
    /// before it, so that lagging replicas catch up from a snapshot.
    #[must_use]
    pub fn snapshot_after(mut self, entries: u64) -> Self {
        self.snapshot_after = Some(entries);
        self
    }

    /// Makes elections and network faults follow from `seed`.
    ///
    /// Each member gets a fixed election timeout drawn from the seed, all
    /// different, instead of a new random timeout at every election, and
    /// lost or delayed messages are drawn from the seed. Run on a
    /// single-threaded tokio runtime with paused time, the same seed then
    /// gives the same run.
    #[must_use]
    pub fn deterministic(mut self, seed: u64) -> Self {
        self.seed = Some(seed);
        self
    }

    /// Starts the replicas, each with the state machine `state_machine`
    /// returns for its node, and waits until a primary is elected.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] if the configuration is invalid or no
    /// primary is elected within ten seconds.
    pub async fn start<S: StateMachine>(
        self,
        mut state_machine: impl FnMut(NodeId) -> S,
    ) -> Result<LocalCluster<S>, ClusterError> {
        let mut base = Config {
            cluster_name: "czuk-log-local".into(),
            heartbeat_interval: 50,
            election_timeout_min: 150,
            election_timeout_max: 300,
            ..Config::default()
        };
        if let Some(entries) = self.snapshot_after {
            base.snapshot_policy = SnapshotPolicy::LogsSinceLast(entries);
            base.max_in_snapshot_log_to_keep = 0;
            base.purge_batch_size = 1;
        }
        let mut rng = SplitMix64::new(self.seed.unwrap_or(0));
        let timeouts = self.seed.map(|_| election_timeouts(&mut rng, self.size));

        let mut cluster = LocalCluster {
            router: Router::new(rng.next_u64()),
            members: BTreeMap::new(),
            session_policy: self.session_policy,
            clock: self.clock,
            base: base.clone(),
            deterministic: self.seed.is_some(),
        };
        for node in 1..=self.size {
            let mut config = base.clone();
            if let Some(timeouts) = &timeouts {
                let index = usize::try_from(node - 1).map_err(cluster_error)?;
                config.election_timeout_min = timeouts[index];
                config.election_timeout_max = timeouts[index] + 1;
            }
            let config = Arc::new(config.validate().map_err(cluster_error)?);
            let disk = Disk::default();
            let running = cluster
                .launch(node, &disk, &config, state_machine(NodeId::new(node)))
                .await?;
            cluster.members.insert(
                node,
                Member {
                    disk,
                    config,
                    running: Some(running),
                },
            );
        }

        let nodes: BTreeMap<u64, BasicNode> = (1..=self.size)
            .map(|node| (node, BasicNode::new(local_address(NodeId::new(node)))))
            .collect();
        let first = cluster
            .member(NodeId::new(1))
            .ok_or_else(|| cluster_error("a cluster needs at least one member"))?;
        first.raft.initialize(nodes).await.map_err(cluster_error)?;
        cluster
            .wait_for_primary(None, Duration::from_secs(10))
            .await
            .ok_or_else(|| cluster_error("no primary was elected"))?;
        Ok(cluster)
    }
}

/// The address of a member of a [`LocalCluster`], for
/// [`Log::add_follower`](czuk_log::Log::add_follower). Members of a local
/// cluster reach each other in process, so the address only names them.
pub fn local_address(node: NodeId) -> String {
    format!("local-{node}")
}

/// One fixed election timeout per member, in milliseconds: at least 40 ms
/// apart, so that two members never time out together.
fn election_timeouts(rng: &mut SplitMix64, size: u64) -> Vec<u64> {
    let mut slots: Vec<u64> = (0..size).collect();
    for i in (1..slots.len()).rev() {
        let j = usize::try_from(rng.below(i as u64 + 1)).unwrap_or(0);
        slots.swap(i, j);
    }
    slots
        .into_iter()
        .map(|slot| 150 + 40 * slot + rng.below(30))
        .collect()
}

impl<S: StateMachine> LocalCluster<S> {
    /// Starts configuring a cluster.
    pub fn builder() -> LocalClusterBuilder {
        LocalClusterBuilder {
            size: 3,
            session_policy: SessionPolicy::default(),
            clock: Arc::new(|_| system_clock()),
            snapshot_after: None,
            seed: None,
        }
    }

    /// Starts the replica of `node` on its storage.
    async fn launch(
        &self,
        node: u64,
        disk: &Disk,
        config: &Arc<Config>,
        state_machine: S,
    ) -> Result<RaftLog<S>, ClusterError> {
        let replica = Replica::new(state_machine, self.session_policy);
        let machine =
            Machine::recover(replica, Arc::clone(&disk.snapshot)).map_err(cluster_error)?;
        let raft = Raft::new(
            node,
            Arc::clone(config),
            self.router.network(node),
            disk.log.clone(),
            machine.clone(),
        )
        .await
        .map_err(cluster_error)?;
        let node_clock = Arc::clone(&self.clock);
        let clock: Clock = Arc::new(move || node_clock(NodeId::new(node)));
        let endpoint = Endpoint::new(node, raft, clock, machine.clone());
        self.router.add(node, endpoint.clone());
        Ok(RaftLog::new(
            endpoint,
            machine,
            Arc::new(self.router.clone()),
        ))
    }

    /// The member `node`, if it exists and has not crashed.
    pub fn member(&self, node: NodeId) -> Option<&RaftLog<S>> {
        self.members
            .get(&node.get())
            .and_then(|member| member.running.as_ref())
    }

    /// The members that have not crashed, in node order.
    pub fn members(&self) -> impl Iterator<Item = &RaftLog<S>> {
        self.members
            .values()
            .filter_map(|member| member.running.as_ref())
    }

    /// Waits until a running member other than `excluding` is the primary
    /// and returns it, or `None` after `timeout`. When several members
    /// believe they are primary, for example an isolated old primary, the
    /// one with the latest epoch is returned.
    pub async fn wait_for_primary(
        &self,
        excluding: Option<NodeId>,
        timeout: Duration,
    ) -> Option<&RaftLog<S>> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let primary = self
                .members()
                .filter(|member| Some(member.node()) != excluding)
                .filter(|member| member.raft.is_leader())
                .max_by_key(|member| czuk_log::Log::status(*member).epoch);
            if primary.is_some() {
                return primary;
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Cuts `node` off from the other members.
    pub fn isolate(&self, node: NodeId) {
        self.router.isolate(node.get());
    }

    /// Lets `node` talk to the other members again.
    pub fn reconnect(&self, node: NodeId) {
        self.router.reconnect(node.get());
    }

    /// Sets the faults the network injects into every message from now
    /// on. [`NetworkFaults::default`] turns them off.
    pub fn set_network_faults(&self, faults: NetworkFaults) {
        self.router.set_faults(faults);
    }

    /// Stops `node` as if its process died: its replica and everything it
    /// held in memory are lost; its storage survives.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] if `node` does not exist or is already down.
    pub async fn crash(&mut self, node: NodeId) -> Result<(), ClusterError> {
        let member = self
            .members
            .get_mut(&node.get())
            .ok_or_else(|| cluster_error(format!("node {node} does not exist")))?;
        let running = member
            .running
            .take()
            .ok_or_else(|| cluster_error(format!("node {node} is already down")))?;
        self.router.remove(node.get());
        running.raft.shutdown().await.map_err(cluster_error)?;
        Ok(())
    }

    /// Starts `node` again on the storage it left when it crashed, with a
    /// new instance of the product's state machine, which is restored from
    /// the stored snapshot before the stored log is applied again.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] if `node` does not exist, is running, or
    /// cannot be started on its storage.
    pub async fn restart(&mut self, node: NodeId, state_machine: S) -> Result<(), ClusterError> {
        let member = self
            .members
            .get(&node.get())
            .ok_or_else(|| cluster_error(format!("node {node} does not exist")))?;
        if member.running.is_some() {
            return Err(cluster_error(format!("node {node} is running")));
        }
        let (disk, config) = (member.disk.clone(), Arc::clone(&member.config));
        let running = self
            .launch(node.get(), &disk, &config, state_machine)
            .await?;
        if let Some(member) = self.members.get_mut(&node.get()) {
            member.running = Some(running);
        }
        Ok(())
    }

    /// Starts member `node` with an empty log, outside the cluster, so that
    /// it can join with [`Log::add_follower`](czuk_log::Log::add_follower)
    /// at [`local_address`].
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError`] if `node` already exists.
    pub async fn add_member(&mut self, node: NodeId, state_machine: S) -> Result<(), ClusterError> {
        if self.members.contains_key(&node.get()) {
            return Err(cluster_error(format!("node {node} already exists")));
        }
        let mut config = self.base.clone();
        if self.deterministic {
            // A timeout slot of its own, after those of the first members.
            let timeout = 150 + 40 * node.get().saturating_sub(1);
            config.election_timeout_min = timeout;
            config.election_timeout_max = timeout + 1;
        }
        let config = Arc::new(config.validate().map_err(cluster_error)?);
        let disk = Disk::default();
        let running = self
            .launch(node.get(), &disk, &config, state_machine)
            .await?;
        self.members.insert(
            node.get(),
            Member {
                disk,
                config,
                running: Some(running),
            },
        );
        Ok(())
    }

    /// Flips one bit of the entry stored at `position` on `node`, as disk
    /// corruption would. The member must detect it when it reads the entry
    /// and stop rather than use it. Returns whether such an entry exists.
    pub fn corrupt_entry(&self, node: NodeId, position: Position) -> bool {
        self.members
            .get(&node.get())
            .is_some_and(|member| member.disk.log.corrupt(position.get()))
    }
}

#[cfg(test)]
mod tests {
    use czuk_log::{Log, RequestNumber};
    use czuk_log_conformance::Probe;

    use super::*;

    const WAIT: Duration = Duration::from_secs(10);

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("tokio runtime")
    }

    fn request(n: u64) -> RequestNumber {
        RequestNumber::new(n)
    }

    fn history(member: &RaftLog<Probe>) -> Vec<Vec<u8>> {
        Probe::decode_history(&member.read_local(&[]))
            .expect("probe history")
            .into_iter()
            .map(|applied| applied.command)
            .collect()
    }

    #[test]
    fn a_lagging_replica_catches_up_from_a_snapshot() {
        runtime().block_on(async {
            let cluster = LocalCluster::<Probe>::builder()
                .snapshot_after(5)
                .start(|_| Probe::new())
                .await
                .unwrap();
            let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
            let mut others = cluster
                .members()
                .filter(|member| member.node() != primary.node())
                .cloned();
            let follower = others.next().unwrap();
            let lagging = others.next().unwrap();
            cluster.isolate(lagging.node());

            let session = primary.open_session().await.unwrap();
            let mut last = Position::default();
            for n in 1..=30_u64 {
                last = primary
                    .propose(session, request(n), n.to_be_bytes().to_vec())
                    .await
                    .unwrap()
                    .position;
            }
            assert!(follower.wait_applied(last, WAIT).await);
            tokio::time::sleep(Duration::from_millis(300)).await;

            // The up-to-date follower, which dropped its early log after its
            // snapshots, becomes primary and must send the lagging replica a
            // snapshot.
            cluster.isolate(primary.node());
            cluster.reconnect(lagging.node());
            let new = cluster
                .wait_for_primary(Some(primary.node()), WAIT)
                .await
                .expect("a new primary is elected")
                .clone();
            assert_eq!(new.node(), follower.node());

            assert!(
                lagging.wait_applied(last, WAIT).await,
                "lagging replica catches up"
            );

            assert_eq!(
                lagging.machine.installed_snapshots(),
                1,
                "it caught up from a snapshot"
            );
            assert_eq!(history(&lagging), history(&new));

            let retry = new
                .propose(session, request(30), 30_u64.to_be_bytes().to_vec())
                .await
                .unwrap();
            assert_eq!(retry.position, last, "sessions survive the snapshot");
        });
    }

    #[test]
    fn election_timeouts_differ_and_follow_the_seed() {
        let first = election_timeouts(&mut SplitMix64::new(11), 5);
        assert_eq!(first, election_timeouts(&mut SplitMix64::new(11), 5));
        let mut sorted = first.clone();
        sorted.sort_unstable();
        assert!(sorted.windows(2).all(|pair| pair[1] - pair[0] >= 11));
        assert!(sorted.iter().all(|&t| (150..360).contains(&t)));
    }
}
