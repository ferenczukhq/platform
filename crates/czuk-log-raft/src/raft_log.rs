//! [`RaftLog`], the implementation of the `czuk-log` contract on openraft.

use std::collections::BTreeSet;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use czuk_log::format::EntryKind;
use czuk_log::replica::Outcome;
use czuk_log::{
    Committed, Epoch, Log, MemberRole, MembershipError, NodeId, Position, ProposeError, ReadError,
    RequestNumber, Role, SessionId, StateMachine, StateMachineVersion, Status,
};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::raft::linearizable_read::Linearizer;
use openraft::type_config::alias::InstantOf;
use openraft::{Instant as _, Raft, RaftMetrics, ServerState};

use crate::config::TypeConfig;
use crate::machine::Machine;
use crate::primary::{Attempt, Endpoint, MembershipChange, QUORUM_TIMEOUT, ReadIndex};
use crate::transport::{Reply, Transport, Undelivered};

const NO_PRIMARY: &str = "no primary is known";

/// How long a member keeps trying to reach a primary for a request that
/// nothing has written yet: while an election runs, or while a new
/// primary's leadership is not yet confirmed by a quorum.
const SETTLE: Duration = Duration::from_secs(2);
const RETRY_INTERVAL: Duration = Duration::from_millis(10);

/// One member of a `czuk-log` cluster, running on openraft.
///
/// `RaftLog` implements [`Log`]: the product proposes commands and reads its
/// state through it, and every replica applies the committed entries with
/// the shared [`Replica`](czuk_log::replica::Replica), so all replicas take
/// the same decisions at the same positions.
///
/// Every member serves every request (ADR-0012):
///
/// - A member that is not the primary forwards [`Log::open_session`],
///   [`Log::propose`] and [`Log::propose_upgrade`] to the primary it knows.
///   The primary stamps the entry with its own clock and never forwards it
///   again. While no primary is known, while the one it knows cannot be
///   reached, or while a new primary's leadership is not yet confirmed, the
///   member tries again for up to two seconds and then rejects the request
///   with a definite [`ProposeError::Rejected`].
/// - A write whose forwarded request or answer is lost, that fails after
///   its entry was handed to openraft (lost leadership, shutdown), or that
///   no quorum commits within five seconds returns
///   [`ProposeError::UnknownOutcome`]; retry it with the same session and
///   request number.
/// - A write answered by the primary returns once the member it was sent to
///   has applied it too, or after five more seconds if that member lags, so
///   that the member's own [`Log::status`] reflects the write.
/// - [`Log::read`] on any member is linearizable: the member asks the
///   primary for its read index, which the primary confirms with a quorum,
///   waits until it has applied up to that index, and answers from its own
///   state. A read that cannot get a read index, or that the member cannot
///   catch up with within five seconds, is rejected.
/// - Membership changes and [`Log::transfer_primary`] go through the
///   primary too, and succeed without change when already in force, so a
///   retry after [`MembershipError::UnknownOutcome`] is safe (ADR-0013).
///   [`Log::add_follower`] first checks that the new member can be reached
///   and speaks this cluster's protocol; [`Log::promote`] waits, for up to
///   five seconds, for the follower to catch up with the log.
/// - Replicas keep their log and snapshots in memory. They talk to each
///   other over gRPC (see [`GrpcNode`](crate::grpc::GrpcNode)) or in process
///   (see [`LocalCluster`](crate::LocalCluster)).
pub struct RaftLog<S: StateMachine> {
    pub(crate) node: u64,
    pub(crate) raft: Raft<TypeConfig, Machine<S>>,
    pub(crate) machine: Machine<S>,
    endpoint: Endpoint<S>,
    transport: Arc<dyn Transport>,
}

impl<S: StateMachine> Clone for RaftLog<S> {
    fn clone(&self) -> Self {
        Self {
            node: self.node,
            raft: self.raft.clone(),
            machine: self.machine.clone(),
            endpoint: self.endpoint.clone(),
            transport: Arc::clone(&self.transport),
        }
    }
}

impl<S: StateMachine> RaftLog<S> {
    pub(crate) fn new(
        endpoint: Endpoint<S>,
        machine: Machine<S>,
        transport: Arc<dyn Transport>,
    ) -> Self {
        Self {
            node: endpoint.node,
            raft: endpoint.raft.clone(),
            machine,
            endpoint,
            transport,
        }
    }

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

    /// The primary this member knows of, if any.
    /// Whether a quorum acknowledged this leader recently enough for it to
    /// accept writes: openraft's check-quorum lease, which lasts
    /// `election_timeout_max`. A leader that alone is a quorum always
    /// holds it.
    fn holds_quorum_lease(&self, metrics: &RaftMetrics<TypeConfig>) -> bool {
        let alone = metrics
            .membership_config
            .membership()
            .get_joint_config()
            .iter()
            .all(|voters| voters.len() == 1 && voters.contains(&self.node));
        if alone {
            return true;
        }
        let lease = Duration::from_millis(self.raft.config().election_timeout_max);
        metrics
            .last_quorum_acked
            .as_ref()
            .is_some_and(|acked| InstantOf::<TypeConfig>::now() < **acked + lease)
    }

    fn known_primary(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    /// Runs `attempt` on the primary: here when this member is the primary,
    /// otherwise on the primary it knows, through the network. Tries again
    /// while no primary can take the request, for up to [`SETTLE`]. When a
    /// forwarded request gets no answer, `lost` says what to return, or
    /// `None` to try again.
    async fn on_primary<T, E, F>(
        &self,
        local: impl Fn(Endpoint<S>) -> F,
        remote: impl Fn(&dyn Transport, u64) -> Reply<Result<T, Attempt<E>>>,
        rejected: impl Fn(String) -> E,
        lost: impl Fn() -> Option<E>,
    ) -> Result<T, E>
    where
        F: std::future::Future<Output = Result<T, Attempt<E>>>,
    {
        let deadline = Instant::now() + SETTLE;
        loop {
            let refusal = match self.known_primary() {
                Some(primary) if primary == self.node => match local(self.endpoint.clone()).await {
                    Ok(answer) => return Ok(answer),
                    Err(Attempt::Failed(error)) => return Err(error),
                    Err(Attempt::NotPrimary(refusal)) => refusal,
                },
                Some(primary) => {
                    match remote(self.transport.as_ref(), primary).await {
                        Ok(Ok(answer)) => return Ok(answer),
                        Ok(Err(Attempt::Failed(error))) => return Err(error),
                        Ok(Err(Attempt::NotPrimary(refusal))) => refusal,
                        // The primary could not be reached: nothing was
                        // written, so try again, maybe with a new primary.
                        Err(Undelivered::Refused(reason) | Undelivered::Incompatible(reason)) => {
                            reason
                        }
                        // The request may or may not have reached the
                        // primary: only the caller can tell what that means.
                        Err(Undelivered::Lost(reason)) => match lost() {
                            Some(error) => return Err(error),
                            None => reason,
                        },
                    }
                }
                None => NO_PRIMARY.to_string(),
            };
            if Instant::now() >= deadline {
                return Err(rejected(refusal));
            }
            tokio::time::sleep(RETRY_INTERVAL).await;
        }
    }

    /// Writes `kind` through the primary. When the entry was written, also
    /// waits, for up to five seconds, until this member has applied it, so
    /// that this member's own state reflects the write when the caller gets
    /// its answer, wherever the primary is.
    async fn write(&self, kind: EntryKind) -> Result<Outcome, ProposeError> {
        let outcome = self.write_on_primary(kind).await?;
        if let Some(position) = written_at(&outcome) {
            // Committed either way: a member that lags behind still
            // returns the outcome.
            let _caught_up = self
                .raft
                .wait(Some(QUORUM_TIMEOUT))
                .applied_index_at_least(Some(position.get()), "write applied here")
                .await;
        }
        Ok(outcome)
    }

    async fn write_on_primary(&self, kind: EntryKind) -> Result<Outcome, ProposeError> {
        self.on_primary(
            |primary| {
                let kind = kind.clone();
                async move { primary.write(kind).await }
            },
            |transport, primary| transport.forward_write(self.node, primary, kind.clone()),
            ProposeError::Rejected,
            || Some(ProposeError::UnknownOutcome),
        )
        .await
    }

    /// Applies a membership change through the primary (ADR-0013).
    async fn change(&self, change: MembershipChange) -> Result<(), MembershipError> {
        self.on_primary(
            |primary| {
                let change = change.clone();
                async move { primary.change(change).await }
            },
            |transport, primary| transport.forward_membership(self.node, primary, change.clone()),
            MembershipError::Rejected,
            || Some(MembershipError::UnknownOutcome),
        )
        .await
    }

    /// The address of `node` in the membership this member knows.
    fn address_of(&self, node: u64) -> Option<String> {
        self.raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .get_node(&node)
            .map(|member| member.addr.clone())
    }

    /// Waits until this replica has applied everything the primary had
    /// committed when a quorum confirmed it, so that a read here is
    /// linearizable.
    async fn catch_up(&self) -> Result<(), ReadError> {
        let index: ReadIndex = self
            .on_primary(
                |primary| async move { primary.read_index().await },
                |transport, primary| transport.read_index(self.node, primary),
                ReadError::Rejected,
                // Asking for a read index changes nothing: ask again.
                || None,
            )
            .await?;
        let linearizer =
            Linearizer::<TypeConfig>::new(index.primary, index.noop, index.committed, None);
        match linearizer
            .try_await_ready(&self.raft, Some(QUORUM_TIMEOUT))
            .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) => Err(ReadError::Rejected(
                "this member did not catch up with the primary in time".into(),
            )),
            Err(fatal) => Err(ReadError::Rejected(fatal.to_string())),
        }
    }
}

impl<S: StateMachine> RaftLog<S> {
    /// Refuses a member whose binary cannot apply the state machine version
    /// in force (ADR-0014).
    fn check_runs_version_in_force(
        &self,
        node: u64,
        versions: &RangeInclusive<StateMachineVersion>,
    ) -> Result<(), MembershipError> {
        let current = self.machine.version();
        if versions.contains(&current) {
            Ok(())
        } else {
            Err(MembershipError::IncompatibleVersion(format!(
                "node {node} supports state machine versions {}..={}, but version {current} \
                 is in force",
                versions.start(),
                versions.end()
            )))
        }
    }

    /// Asks every other member, now, whether its binary supports `version`.
    /// A member that cannot be asked counts as one that does not.
    async fn check_every_member_supports(
        &self,
        version: StateMachineVersion,
    ) -> Result<(), ProposeError> {
        for (node, _) in self.status().members {
            let node = node.get();
            if node == self.node {
                continue;
            }
            let versions = self
                .transport
                .supported_versions(self.node, node)
                .await
                .map_err(|undelivered| {
                    ProposeError::Rejected(format!(
                        "cannot confirm that node {node} supports state machine version \
                         {version}: {undelivered}"
                    ))
                })?;
            if !versions.contains(&version) {
                return Err(ProposeError::Rejected(format!(
                    "node {node} supports state machine versions {}..={}, not {version}",
                    versions.start(),
                    versions.end()
                )));
            }
        }
        Ok(())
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
        self.catch_up().await?;
        Ok(self.machine.query(&query))
    }

    async fn add_follower(&self, node: NodeId, address: String) -> Result<(), MembershipError> {
        let (node, known) = (node.get(), self.address_of(node.get()));
        // A retry of a change already in force needs no new check.
        if known.as_deref() != Some(address.as_str()) {
            match self.transport.probe(self.node, node, address.clone()).await {
                Ok(versions) => self.check_runs_version_in_force(node, &versions)?,
                Err(Undelivered::Incompatible(detail)) => {
                    return Err(MembershipError::IncompatibleVersion(detail));
                }
                Err(unreachable) => {
                    return Err(MembershipError::Rejected(format!(
                        "cannot reach node {node} at {address}: {unreachable}"
                    )));
                }
            }
        }
        self.change(MembershipChange::AddFollower { node, address })
            .await
    }

    async fn promote(&self, node: NodeId) -> Result<(), MembershipError> {
        let node = node.get();
        if node != self.node {
            match self.transport.supported_versions(self.node, node).await {
                Ok(versions) => self.check_runs_version_in_force(node, &versions)?,
                Err(Undelivered::Incompatible(detail)) => {
                    return Err(MembershipError::IncompatibleVersion(detail));
                }
                Err(unreachable) => {
                    return Err(MembershipError::Rejected(format!(
                        "cannot reach node {node}: {unreachable}"
                    )));
                }
            }
        }
        self.change(MembershipChange::Promote(node)).await
    }

    async fn remove(&self, node: NodeId) -> Result<(), MembershipError> {
        self.change(MembershipChange::Remove(node.get())).await
    }

    async fn transfer_primary(&self, to: NodeId) -> Result<(), MembershipError> {
        self.change(MembershipChange::TransferPrimary(to.get()))
            .await
    }

    async fn propose_upgrade(
        &self,
        version: StateMachineVersion,
    ) -> Result<Position, ProposeError> {
        let node = self.node;
        self.machine
            .check_upgrade(version)
            .map_err(|error| match error {
                ProposeError::Rejected(reason) => {
                    ProposeError::Rejected(format!("node {node}: {reason}"))
                }
                other => other,
            })?;
        self.check_every_member_supports(version).await?;
        self.write(EntryKind::Upgrade(version))
            .await?
            .into_upgrade()
    }

    fn status(&self) -> Status {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let (role, primary) = match (metrics.state, metrics.current_leader) {
            // openraft keeps a leader that lost its quorum in the Leader
            // state, but it accepts no write once its quorum lease expires:
            // report it as unavailable, as it is.
            (ServerState::Leader, _) if self.holds_quorum_lease(&metrics) => {
                (Role::Primary, Some(self.node))
            }
            (ServerState::Follower, Some(primary)) => (Role::Voter, Some(primary)),
            (ServerState::Learner, Some(primary)) => (Role::Follower, Some(primary)),
            // A leader without a quorum, a candidate, or a member that
            // knows no primary cannot serve requests right now.
            _ => (Role::Unavailable, None),
        };
        let membership = metrics.membership_config.membership();
        let voters: BTreeSet<u64> = membership.voter_ids().collect();
        let members = membership
            .nodes()
            .map(|(node, _)| {
                let role = if voters.contains(node) {
                    MemberRole::Voter
                } else {
                    MemberRole::Follower
                };
                (NodeId::new(*node), role)
            })
            .collect();
        let applied = self.machine.applied();
        let committed = metrics
            .local_committed
            .map_or(applied, |id| Position::new(id.index).max(applied));
        Status::new(
            NodeId::new(self.node),
            role,
            Epoch::new(metrics.current_term),
            primary.map(NodeId::new),
            committed,
            applied,
            self.machine.version(),
        )
        .with_members(members)
    }
}

/// Where the entry an outcome describes was applied, for outcomes that
/// change the state.
fn written_at(outcome: &Outcome) -> Option<Position> {
    match outcome {
        Outcome::SessionOpened(session) => u64::try_from(session.get()).ok().map(Position::new),
        Outcome::Applied(committed) | Outcome::Duplicate(committed) => Some(committed.position),
        Outcome::Upgraded(position) => Some(*position),
        _ => None,
    }
}
