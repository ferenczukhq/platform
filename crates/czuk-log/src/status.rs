//! Status of a member, for monitoring.

use crate::{Epoch, NodeId, Position, StateMachineVersion};

/// Role of a member in its cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Role {
    /// Orders commands in the current epoch.
    Primary,
    /// Votes and stores the log, but does not order commands.
    Voter,
    /// Receives the log but does not vote.
    Follower,
    /// Cannot serve requests right now (for example, no primary is known, or
    /// the node is not a member of the cluster).
    Unavailable,
}

/// Snapshot of a member's state, returned by
/// [`Log::status`](crate::Log::status).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Status {
    /// This member.
    pub node: NodeId,
    /// Current role of this member.
    pub role: Role,
    /// Current epoch as seen by this member.
    pub epoch: Epoch,
    /// Primary known to this member, if any.
    pub primary: Option<NodeId>,
    /// Highest position known to be committed.
    pub committed: Position,
    /// Highest position applied to the state machine on this member.
    pub applied: Position,
    /// State machine version in force at the applied position.
    pub state_machine_version: StateMachineVersion,
}

impl Status {
    /// Creates a status. Used by implementations of [`Log`](crate::Log).
    pub const fn new(
        node: NodeId,
        role: Role,
        epoch: Epoch,
        primary: Option<NodeId>,
        committed: Position,
        applied: Position,
        state_machine_version: StateMachineVersion,
    ) -> Self {
        Self {
            node,
            role,
            epoch,
            primary,
            committed,
            applied,
            state_machine_version,
        }
    }
}
