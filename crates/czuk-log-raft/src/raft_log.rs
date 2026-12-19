//! [`RaftLog`], the implementation of the `czuk-log` contract on openraft.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use czuk_log::format::EntryKind;
use czuk_log::replica::Outcome;
use czuk_log::{
    Committed, ConsensusTime, Epoch, Log, MembershipError, NodeId, Position, ProposeError,
    ReadError, RequestNumber, Role, SessionId, StateMachine, StateMachineVersion, Status,
};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::error::{ClientWriteError, RaftError};
use openraft::raft::ReadPolicy;
use openraft::{Raft, ServerState};

use crate::config::{Proposal, TypeConfig};
use crate::machine::Machine;

const NOT_PRIMARY: &str = "this member is not the primary; forwarding is not implemented yet";
const NO_MEMBERSHIP: &str = "membership changes are not implemented yet";

/// How long a new primary keeps retrying a request it refused before
/// writing anything, while its leadership is not yet confirmed.
const SETTLE: Duration = Duration::from_secs(2);
const RETRY_INTERVAL: Duration = Duration::from_millis(10);
/// How long a write or a read waits for a quorum. openraft waits without
/// limit, so a primary cut off from the others would never answer.
const QUORUM_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) type Clock = Arc<dyn Fn() -> ConsensusTime + Send + Sync>;

/// One member of a `czuk-log` cluster, running on openraft.
///
/// `RaftLog` implements [`Log`]: the product proposes commands and reads its
/// state through it, and every replica applies the committed entries with
/// the shared [`Replica`](czuk_log::replica::Replica), so all replicas take
/// the same decisions at the same positions.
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
///   leadership, shutdown) or that no quorum commits within five seconds
///   returns [`ProposeError::UnknownOutcome`]; retry it with the same
///   session and request number. A read that no quorum confirms within five
///   seconds is rejected.
/// - Membership operations and [`Log::transfer_primary`] are rejected.
/// - Replicas keep their log and snapshots in memory and talk to each other
///   in process; see [`LocalCluster`](crate::LocalCluster).
pub struct RaftLog<S: StateMachine> {
    pub(crate) node: u64,
    pub(crate) raft: Raft<TypeConfig, Machine<S>>,
    pub(crate) machine: Machine<S>,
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
    pub(crate) fn new(
        node: u64,
        raft: Raft<TypeConfig, Machine<S>>,
        machine: Machine<S>,
        clock: Clock,
    ) -> Self {
        Self {
            node,
            raft,
            machine,
            clock,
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
            let write = self.raft.client_write(proposal.clone());
            let Ok(result) = tokio::time::timeout(QUORUM_TIMEOUT, write).await else {
                return Err(ProposeError::UnknownOutcome);
            };
            match result {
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
            let confirm = self.raft.ensure_linearizable(ReadPolicy::ReadIndex);
            let Ok(result) = tokio::time::timeout(QUORUM_TIMEOUT, confirm).await else {
                return Err(ReadError::Rejected("no quorum confirmed the read".into()));
            };
            match result {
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
