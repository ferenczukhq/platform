//! What the primary does for a request, whether a client sent it to the
//! primary or another member forwarded it there.

use std::sync::Arc;
use std::time::Duration;

use czuk_log::format::EntryKind;
use czuk_log::replica::Outcome;
use std::collections::BTreeSet;
use std::ops::RangeInclusive;

use czuk_log::{
    ConsensusTime, MembershipError, ProposeError, ReadError, StateMachine, StateMachineVersion,
};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::error::{
    ChangeMembershipError, ClientWriteError, ForwardReason, ForwardToLeader, LinearizableReadError,
    RaftError,
};
use openraft::raft::ReadPolicy;
use openraft::{BasicNode, ChangeMembers, Raft};
use tokio::time::Instant;

use crate::config::{LogId, Proposal, TypeConfig};
use crate::machine::Machine;

/// How long a write or a read waits for a quorum. openraft waits without
/// limit, so a primary cut off from the others would never answer.
pub(crate) const QUORUM_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) type Clock = Arc<dyn Fn() -> ConsensusTime + Send + Sync>;

/// The outcome of one attempt on a member that may not be the primary.
#[derive(Debug)]
pub(crate) enum Attempt<E> {
    /// The member is not the primary, or its leadership is not confirmed
    /// yet. Nothing was written, so another attempt is safe.
    NotPrimary(String),
    /// The attempt ended with an error to return to the client.
    Failed(E),
}

/// How long `promote` waits for a follower to catch up with the log.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// A change of the cluster's members (ADR-0013).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MembershipChange {
    AddFollower { node: u64, address: String },
    Promote(u64),
    Remove(u64),
    TransferPrimary(u64),
}

/// The point a read must wait for: the log ids the primary held when a
/// quorum confirmed its leadership. The primary's first entry of its epoch
/// (`noop`) and its committed entry; a replica that has applied both has
/// every command committed before the read started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadIndex {
    pub(crate) primary: u64,
    pub(crate) noop: LogId,
    pub(crate) committed: Option<LogId>,
}

/// One member's openraft handle and clock: what it needs to serve a
/// request as primary.
pub(crate) struct Endpoint<S: StateMachine> {
    pub(crate) node: u64,
    pub(crate) raft: Raft<TypeConfig, Machine<S>>,
    clock: Clock,
    machine: Machine<S>,
}

impl<S: StateMachine> Clone for Endpoint<S> {
    fn clone(&self) -> Self {
        Self {
            node: self.node,
            raft: self.raft.clone(),
            clock: Arc::clone(&self.clock),
            machine: self.machine.clone(),
        }
    }
}

impl<S: StateMachine> Endpoint<S> {
    pub(crate) fn new(
        node: u64,
        raft: Raft<TypeConfig, Machine<S>>,
        clock: Clock,
        machine: Machine<S>,
    ) -> Self {
        Self {
            node,
            raft,
            clock,
            machine,
        }
    }

    /// State machine versions this member's binary supports.
    pub(crate) fn supported_versions(&self) -> RangeInclusive<StateMachineVersion> {
        self.machine.supported_versions()
    }

    /// Appends `kind`, stamped with this member's clock, and waits until it
    /// is committed and applied here.
    pub(crate) async fn write(&self, kind: EntryKind) -> Result<Outcome, Attempt<ProposeError>> {
        if !self.raft.is_leader() {
            return Err(Attempt::NotPrimary(format!(
                "member {} is not the primary",
                self.node
            )));
        }
        let proposal = Proposal {
            consensus_time: (self.clock)(),
            kind,
        };
        let write = self.raft.client_write(proposal);
        let Ok(result) = tokio::time::timeout(QUORUM_TIMEOUT, write).await else {
            return Err(Attempt::Failed(ProposeError::UnknownOutcome));
        };
        match result {
            Ok(response) => Ok(response.data),
            // Refused before an entry was appended: the proposal was
            // definitely not committed.
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(refusal))) => {
                Err(Attempt::NotPrimary(self.refusal(&refusal)))
            }
            // The entry was appended and then discarded, or the member
            // stopped: the entry may still be committed.
            Err(_) => Err(Attempt::Failed(ProposeError::UnknownOutcome)),
        }
    }

    /// Confirms with a quorum that this member is still the primary and
    /// returns the point a linearizable read must wait for.
    pub(crate) async fn read_index(&self) -> Result<ReadIndex, Attempt<ReadError>> {
        if !self.raft.is_leader() {
            return Err(Attempt::NotPrimary(format!(
                "member {} is not the primary",
                self.node
            )));
        }
        let confirm = self.raft.get_read_linearizer(ReadPolicy::ReadIndex);
        let Ok(result) = tokio::time::timeout(QUORUM_TIMEOUT, confirm).await else {
            return Err(Attempt::Failed(ReadError::Rejected(
                "no quorum confirmed the read".into(),
            )));
        };
        match result {
            Ok(linearizer) => Ok(ReadIndex {
                primary: self.node,
                noop: *linearizer.noop_log_id(),
                committed: linearizer.committed().copied(),
            }),
            Err(RaftError::APIError(LinearizableReadError::ForwardToLeader(refusal))) => {
                Err(Attempt::NotPrimary(self.refusal(&refusal)))
            }
            // Leadership not confirmed by a quorum yet, or the member
            // stopped.
            Err(_) => Err(Attempt::NotPrimary(format!(
                "member {} cannot reach a quorum",
                self.node
            ))),
        }
    }
}

fn rejected(reason: impl Into<String>) -> Attempt<MembershipError> {
    Attempt::Failed(MembershipError::Rejected(reason.into()))
}

fn not_primary(node: u64) -> Attempt<MembershipError> {
    Attempt::NotPrimary(format!("member {node} is not the primary"))
}

impl<S: StateMachine> Endpoint<S> {
    /// Applies `change` as primary and returns once the new membership is
    /// committed, or `to` is the primary for a transfer. Changes that are
    /// already in force succeed without writing anything, so that a retry
    /// after an unknown outcome is safe.
    pub(crate) async fn change(
        &self,
        change: MembershipChange,
    ) -> Result<(), Attempt<MembershipError>> {
        if !self.raft.is_leader() {
            return Err(not_primary(self.node));
        }
        let membership = self
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .clone();
        if membership.get_joint_config().len() > 1 {
            return Err(rejected("another membership change is in progress"));
        }
        let voters: BTreeSet<u64> = membership.voter_ids().collect();
        let address_of = |node: u64| membership.get_node(&node).map(|member| member.addr.clone());
        match change {
            MembershipChange::AddFollower { node, address } => {
                if voters.contains(&node) {
                    return Err(rejected(format!("node {node} already votes")));
                }
                match address_of(node) {
                    Some(known) if known == address => return Ok(()),
                    Some(known) => {
                        return Err(rejected(format!(
                            "node {node} is already a member at {known}"
                        )));
                    }
                    None => {}
                }
                let add = self.raft.add_learner(node, BasicNode::new(address), false);
                self.settle(add).await
            }
            MembershipChange::Promote(node) => {
                if voters.contains(&node) {
                    return Ok(());
                }
                if address_of(node).is_none() {
                    return Err(rejected(format!("node {node} is not a follower")));
                }
                self.wait_caught_up(node).await?;
                let promote = self
                    .raft
                    .change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([node])), false);
                self.settle(promote).await
            }
            MembershipChange::Remove(node) => {
                if address_of(node).is_none() {
                    return Ok(());
                }
                let change = if voters.contains(&node) {
                    if voters.len() == 1 {
                        return Err(rejected("the cluster would have no voter left"));
                    }
                    if node == self.node {
                        // The primary hands its role over first, and the
                        // new primary removes it.
                        let successor = self.most_caught_up(&voters);
                        self.hand_over(successor).await?;
                        return Err(Attempt::NotPrimary(format!(
                            "member {} handed the primary role to {successor} before leaving",
                            self.node
                        )));
                    }
                    ChangeMembers::RemoveVoters(BTreeSet::from([node]))
                } else {
                    ChangeMembers::RemoveNodes(BTreeSet::from([node]))
                };
                let remove = self.raft.change_membership(change, false);
                self.settle(remove).await
            }
            MembershipChange::TransferPrimary(to) => {
                if to == self.node {
                    return Ok(());
                }
                if !voters.contains(&to) {
                    return Err(rejected(format!("node {to} does not vote")));
                }
                self.hand_over(to).await
            }
        }
    }

    /// Asks voter `to` to take over as primary and waits until it has.
    async fn hand_over(&self, to: u64) -> Result<(), Attempt<MembershipError>> {
        self.raft
            .trigger()
            .transfer_leader(to)
            .await
            .map_err(|_| Attempt::Failed(MembershipError::UnknownOutcome))?;
        let deadline = Instant::now() + QUORUM_TIMEOUT;
        while self.raft.metrics().borrow_watched().current_leader != Some(to) {
            if Instant::now() >= deadline {
                return Err(Attempt::Failed(MembershipError::UnknownOutcome));
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        Ok(())
    }

    /// The voter other than this primary that holds the most of the log.
    fn most_caught_up(&self, voters: &BTreeSet<u64>) -> u64 {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let matched = |node: u64| {
            metrics
                .replication
                .as_ref()
                .and_then(|replication| replication.get(&node).cloned())
                .flatten()
                .map(|id| id.index)
        };
        voters
            .iter()
            .copied()
            .filter(|node| *node != self.node)
            .max_by_key(|node| (matched(*node), std::cmp::Reverse(*node)))
            .unwrap_or(self.node)
    }

    /// Waits until follower `node` holds every entry this primary holds.
    async fn wait_caught_up(&self, node: u64) -> Result<(), Attempt<MembershipError>> {
        let deadline = Instant::now() + CATCH_UP_TIMEOUT;
        loop {
            let caught_up = {
                let metrics = self.raft.metrics().borrow_watched().clone();
                let last = metrics.last_log_index;
                let matched = metrics
                    .replication
                    .as_ref()
                    .and_then(|replication| replication.get(&node).cloned())
                    .flatten()
                    .map(|id| id.index);
                if metrics.current_leader != Some(self.node) {
                    return Err(not_primary(self.node));
                }
                matched >= last
            };
            if caught_up {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(rejected(format!(
                    "node {node} has not caught up with the log"
                )));
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    /// Why this member refused a request as primary, in the contract's
    /// words rather than openraft's.
    fn refusal(&self, refusal: &ForwardToLeader<TypeConfig>) -> String {
        let node = self.node;
        match refusal.reason {
            ForwardReason::LeaseExpired => format!("member {node} cannot reach a quorum"),
            ForwardReason::LeadershipTransfer => {
                format!("member {node} is handing over the primary role")
            }
            _ => format!("member {node} is not the primary"),
        }
    }

    /// Waits for a membership change openraft is proposing, for up to
    /// [`QUORUM_TIMEOUT`], and says what its result means.
    async fn settle<T>(
        &self,
        change: impl std::future::Future<
            Output = Result<T, RaftError<TypeConfig, ClientWriteError<TypeConfig>>>,
        >,
    ) -> Result<(), Attempt<MembershipError>> {
        let Ok(result) = tokio::time::timeout(QUORUM_TIMEOUT, change).await else {
            return Err(Attempt::Failed(MembershipError::UnknownOutcome));
        };
        match result {
            Ok(_) => Ok(()),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(refusal))) => {
                Err(Attempt::NotPrimary(self.refusal(&refusal)))
            }
            // A new primary must commit an entry of its epoch before it
            // may change the membership: try again shortly.
            Err(RaftError::APIError(ClientWriteError::ChangeMembershipError(
                ChangeMembershipError::UncommittedLeaderLog(_),
            ))) => Err(Attempt::NotPrimary(format!(
                "member {} has not yet committed an entry as primary",
                self.node
            ))),
            // Refused before anything was appended.
            Err(RaftError::APIError(ClientWriteError::ChangeMembershipError(error))) => {
                Err(rejected(match error {
                    ChangeMembershipError::InProgress(_) => {
                        "another membership change is in progress"
                    }
                    ChangeMembershipError::EmptyMembership(_) => "the change would leave no voter",
                    ChangeMembershipError::LearnerNotFound(_) => {
                        "the node to promote is not a follower"
                    }
                    _ => "the membership change is not supported",
                }))
            }
            Err(_) => Err(Attempt::Failed(MembershipError::UnknownOutcome)),
        }
    }
}
