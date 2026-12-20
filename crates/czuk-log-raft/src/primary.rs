//! What the primary does for a request, whether a client sent it to the
//! primary or another member forwarded it there.

use std::sync::Arc;
use std::time::Duration;

use czuk_log::format::EntryKind;
use czuk_log::replica::Outcome;
use czuk_log::{ConsensusTime, ProposeError, ReadError, StateMachine};
use openraft::Raft;
use openraft::error::{ClientWriteError, RaftError};
use openraft::raft::ReadPolicy;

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
}

impl<S: StateMachine> Clone for Endpoint<S> {
    fn clone(&self) -> Self {
        Self {
            node: self.node,
            raft: self.raft.clone(),
            clock: Arc::clone(&self.clock),
        }
    }
}

impl<S: StateMachine> Endpoint<S> {
    pub(crate) fn new(node: u64, raft: Raft<TypeConfig, Machine<S>>, clock: Clock) -> Self {
        Self { node, raft, clock }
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
                Err(Attempt::NotPrimary(refusal.to_string()))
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
            // Not the primary, or leadership not confirmed yet.
            Err(error) => Err(Attempt::NotPrimary(error.to_string())),
        }
    }
}
