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
    /// Cannot serve requests right now (for example, no primary is known, a
    /// primary has lost contact with a quorum, or the node is not a member of
    /// the cluster).
    Unavailable,
}

/// Whether a member of the cluster votes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[non_exhaustive]
pub enum MemberRole {
    /// Votes in elections and counts towards quorums.
    Voter,
    /// Receives the log but does not vote.
    Follower,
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
    /// Primary known to this member, if any: `None` while no member is known
    /// to be able to order commands.
    pub primary: Option<NodeId>,
    /// Highest position known to be committed.
    pub committed: Position,
    /// Highest position applied to the state machine on this member.
    pub applied: Position,
    /// State machine version in force at the applied position.
    pub state_machine_version: StateMachineVersion,
    /// Members of the cluster as this member sees them, in node order: the
    /// membership in force at the last membership change this member
    /// knows of. Empty if this member does not know the membership.
    pub members: Vec<(NodeId, MemberRole)>,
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
            members: Vec::new(),
        }
    }

    /// The same status with `members` as the cluster's members. Used by
    /// implementations of [`Log`](crate::Log).
    #[must_use]
    pub fn with_members(mut self, members: Vec<(NodeId, MemberRole)>) -> Self {
        self.members = members;
        self
    }
}
