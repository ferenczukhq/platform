//! [`RaftLog`], the implementation of the `czuk-log` contract on openraft,
//! and [`LocalCluster`], a cluster of replicas in one process.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use czuk_log::format::EntryKind;
use czuk_log::replica::{Outcome, Replica, system_clock};
use czuk_log::{
    Committed, ConsensusTime, Epoch, Log, MembershipError, NodeId, Position, ProposeError,
    ReadError, RequestNumber, Role, SessionId, SessionPolicy, StateMachine, StateMachineVersion,
    Status,
};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::error::{ClientWriteError, RaftError};
use openraft::raft::ReadPolicy;
use openraft::{BasicNode, Config, Raft, ServerState, SnapshotPolicy};

use crate::config::{Proposal, TypeConfig};
use crate::log_store::LogStore;
use crate::machine::Machine;
use crate::router::Router;

const NOT_PRIMARY: &str = "this member is not the primary; forwarding is not implemented yet";
const NO_MEMBERSHIP: &str = "membership changes are not implemented yet";

/// How long a new primary keeps retrying a request it refused before
/// writing anything, while its leadership is not yet confirmed.
const SETTLE: Duration = Duration::from_secs(2);
const RETRY_INTERVAL: Duration = Duration::from_millis(10);

type Clock = Arc<dyn Fn() -> ConsensusTime + Send + Sync>;

/// One member of a `czuk-log` cluster, running on openraft.
///
/// `RaftLog` implements [`Log`]: the product proposes commands and reads its
/// state through it, and every replica applies the committed entries with
/// the shared [`Replica`], so all replicas take the same decisions at the
/// same positions.
///
/// Current limitations, to be lifted in later versions:
///
/// - Only the primary serves [`Log::propose`], [`Log::open_session`],
///   [`Log::propose_upgrade`] and [`Log::read`]; other members reject them
///   with a definite [`ProposeError::Rejected`] or [`ReadError::Rejected`]
///   instead of forwarding them to the primary. A primary whose leadership
///   is not yet confirmed by a quorum (right after an election) retries for
///   up to two seconds before rejecting, because nothing was written yet.
/// - A write that fails after its entry was handed to openraft (lost
///   leadership, shutdown) returns [`ProposeError::UnknownOutcome`]; retry it
///   with the same session and request number.
/// - Membership operations and [`Log::transfer_primary`] are rejected.
/// - Replicas keep their log and snapshots in memory and talk to each other
///   in process; see [`LocalCluster`].
pub struct RaftLog<S: StateMachine> {
    node: u64,
    raft: Raft<TypeConfig, Machine<S>>,
    machine: Machine<S>,
    clock: Clock,
}

impl<S: StateMachine> Clone for RaftLog<S> {
    fn clone(&self) -> Self {
        Self {
            node: self.node,
            raft: self.raft.clone(),
            machine: self.machine.clone(),
            clock: Arc::clone(&self.clock),
        }
    }
}

impl<S: StateMachine> RaftLog<S> {
    /// This member.
    pub fn node(&self) -> NodeId {
        NodeId::new(self.node)
    }

    /// Answers `query` with this replica's state as it is now, without
    /// linearizability: the answer may miss commands committed elsewhere.
    /// For tests and diagnostics; products read through [`Log::read`].
    pub fn read_local(&self, query: &[u8]) -> Vec<u8> {
        self.machine.query(query)
    }

    /// Waits until this replica has applied `position`, or `timeout`
    /// passes. Returns whether it got there.
    pub async fn wait_applied(&self, position: Position, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        while self.machine.applied() < position {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        true
    }

    async fn write(&self, kind: EntryKind) -> Result<Outcome, ProposeError> {
        let proposal = Proposal {
            consensus_time: (self.clock)(),
            kind,
        };
        let deadline = Instant::now() + SETTLE;
        loop {
            if !self.raft.is_leader() {
                return Err(ProposeError::Rejected(NOT_PRIMARY.into()));
            }
            match self.raft.client_write(proposal.clone()).await {
                Ok(response) => return Ok(response.data),
                // Refused before an entry was appended: the proposal was
                // definitely not committed, so trying again is safe.
                Err(RaftError::APIError(ClientWriteError::ForwardToLeader(refusal))) => {
                    if Instant::now() >= deadline {
                        return Err(ProposeError::Rejected(format!("{NOT_PRIMARY}: {refusal}")));
                    }
                    tokio::time::sleep(RETRY_INTERVAL).await;
                }
                // The entry was appended and then discarded, or the member
                // stopped: the entry may still be committed.
                Err(_) => return Err(ProposeError::UnknownOutcome),
            }
        }
    }

    async fn ensure_linearizable(&self) -> Result<(), ReadError> {
        let deadline = Instant::now() + SETTLE;
        loop {
            if !self.raft.is_leader() {
                return Err(ReadError::Rejected(NOT_PRIMARY.into()));
            }
            match self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
                Ok(_) => return Ok(()),
                Err(_) if Instant::now() < deadline && self.raft.is_leader() => {
                    tokio::time::sleep(RETRY_INTERVAL).await;
                }
                Err(error) => return Err(ReadError::Rejected(error.to_string())),
            }
        }
    }
}

impl<S: StateMachine> Log for RaftLog<S> {
    async fn open_session(&self) -> Result<SessionId, ProposeError> {
        self.write(EntryKind::OpenSession).await?.into_session()
    }

    async fn propose(
        &self,
        session: SessionId,
        request: RequestNumber,
        command: Vec<u8>,
    ) -> Result<Committed, ProposeError> {
        let kind = EntryKind::Command {
            session,
            request,
            command,
        };
        self.write(kind).await?.into_committed()
    }

    async fn read(&self, query: Vec<u8>) -> Result<Vec<u8>, ReadError> {
        self.ensure_linearizable().await?;
        Ok(self.machine.query(&query))
    }

    async fn add_follower(&self, _node: NodeId, _address: String) -> Result<(), MembershipError> {
        Err(MembershipError::Rejected(NO_MEMBERSHIP.into()))
    }

    async fn promote(&self, _node: NodeId) -> Result<(), MembershipError> {
        Err(MembershipError::Rejected(NO_MEMBERSHIP.into()))
    }

    async fn remove(&self, _node: NodeId) -> Result<(), MembershipError> {
        Err(MembershipError::Rejected(NO_MEMBERSHIP.into()))
    }

    async fn transfer_primary(&self, _to: NodeId) -> Result<(), MembershipError> {
        Err(MembershipError::Rejected(NO_MEMBERSHIP.into()))
    }

    async fn propose_upgrade(
        &self,
        version: StateMachineVersion,
    ) -> Result<Position, ProposeError> {
        self.write(EntryKind::Upgrade(version))
            .await?
            .into_upgrade()
    }

    fn status(&self) -> Status {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let role = match metrics.state {
            ServerState::Leader => Role::Primary,
            ServerState::Follower | ServerState::Candidate => Role::Voter,
            ServerState::Learner => Role::Follower,
            _ => Role::Unavailable,
        };
        let applied = self.machine.applied();
        let committed = metrics
            .local_committed
            .map_or(applied, |id| Position::new(id.index).max(applied));
        Status::new(
            NodeId::new(self.node),
            role,
            Epoch::new(metrics.current_term),
            metrics.current_leader.map(NodeId::new),
            committed,
            applied,
            self.machine.version(),
        )
    }
}

/// Error starting a [`LocalCluster`].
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
/// in-process network and in-memory storage.
///
/// It exists for tests and development: products can exercise their state
/// machine on a real replicated log without a network. The cluster uses
/// majority quorums.
pub struct LocalCluster<S: StateMachine> {
    router: Router<S>,
    members: BTreeMap<u64, RaftLog<S>>,
}

/// Configures a [`LocalCluster`]. Created by [`LocalCluster::builder`].
pub struct LocalClusterBuilder {
    size: u64,
    session_policy: SessionPolicy,
    clock: Clock,
    snapshot_after: Option<u64>,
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
        let mut config = Config {
            cluster_name: "czuk-log-local".into(),
            heartbeat_interval: 50,
            election_timeout_min: 150,
            election_timeout_max: 300,
            ..Config::default()
        };
        if let Some(entries) = self.snapshot_after {
            config.snapshot_policy = SnapshotPolicy::LogsSinceLast(entries);
            config.max_in_snapshot_log_to_keep = 0;
            config.purge_batch_size = 1;
        }
        let config = Arc::new(config.validate().map_err(cluster_error)?);

        let router = Router::new();
        let mut members = BTreeMap::new();
        for node in 1..=self.size {
            let replica = Replica::new(state_machine(NodeId::new(node)), self.session_policy);
            let machine = Machine::new(replica);
            let raft = Raft::new(
                node,
                Arc::clone(&config),
                router.network(node),
                LogStore::default(),
                machine.clone(),
            )
            .await
            .map_err(cluster_error)?;
            router.add(node, raft.clone());
            members.insert(
                node,
                RaftLog {
                    node,
                    raft,
                    machine,
                    clock: Arc::clone(&self.clock),
                },
            );
        }

        let nodes: BTreeMap<u64, BasicNode> = (1..=self.size)
            .map(|node| (node, BasicNode::new(format!("local-{node}"))))
            .collect();
        let first = members
            .get(&1)
            .ok_or_else(|| cluster_error("a cluster needs at least one member"))?;
        first.raft.initialize(nodes).await.map_err(cluster_error)?;

        let cluster = LocalCluster { router, members };
        cluster
            .wait_for_primary(None, Duration::from_secs(10))
            .await
            .ok_or_else(|| cluster_error("no primary was elected"))?;
        Ok(cluster)
    }
}

impl<S: StateMachine> LocalCluster<S> {
    /// Starts configuring a cluster.
    pub fn builder() -> LocalClusterBuilder {
        LocalClusterBuilder {
            size: 3,
            session_policy: SessionPolicy::default(),
            clock: Arc::new(system_clock),
            snapshot_after: None,
        }
    }

    /// The member `node`, if it exists.
    pub fn member(&self, node: NodeId) -> Option<&RaftLog<S>> {
        self.members.get(&node.get())
    }

    /// All members, in node order.
    pub fn members(&self) -> impl Iterator<Item = &RaftLog<S>> {
        self.members.values()
    }

    /// Waits until a member other than `excluding` is the primary and
    /// returns it, or `None` after `timeout`.
    pub async fn wait_for_primary(
        &self,
        excluding: Option<NodeId>,
        timeout: Duration,
    ) -> Option<&RaftLog<S>> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let primary = self
                .members
                .values()
                .filter(|member| Some(member.node()) != excluding)
                .find(|member| member.raft.is_leader());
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
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use czuk_log::{Log, Position, RequestNumber};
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
}
