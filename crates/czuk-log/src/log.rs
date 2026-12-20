//! What `czuk-log` provides to products.

use std::future::Future;

use crate::{
    MembershipError, NodeId, Position, ProposeError, ReadError, RequestNumber, SessionId,
    StateMachineVersion, Status,
};

/// Result of a committed command.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Committed {
    /// Position at which the command was committed.
    pub position: Position,
    /// Response returned by [`StateMachine::apply`](crate::StateMachine::apply).
    pub response: Vec<u8>,
}

impl Committed {
    /// Creates a result. Used by implementations of [`Log`].
    pub const fn new(position: Position, response: Vec<u8>) -> Self {
        Self { position, response }
    }
}

/// The replicated log, as seen by a product.
///
/// Every operation can be called on any member of the cluster. A member that
/// is not the primary forwards operations that need consensus to the primary
/// and returns the result; callers never handle redirects.
///
/// Operations are asynchronous because they wait for the network and the
/// disk. The contract does not depend on a specific async runtime.
pub trait Log: Send + Sync {
    /// Opens a client session.
    ///
    /// Opening a session is itself a command committed to the log, so that
    /// every replica knows the session.
    ///
    /// Sessions do not live forever: an idle session expires, and the least
    /// recently active session is evicted when the session table is full. See
    /// [`SessionPolicy`](crate::SessionPolicy).
    ///
    /// # Errors
    ///
    /// See [`ProposeError`].
    fn open_session(&self) -> impl Future<Output = Result<SessionId, ProposeError>> + Send;

    /// Proposes a command and waits until it is committed by quorum **and**
    /// applied.
    ///
    /// Request numbers start at 1 and increase by one per new request in the
    /// session. If a request with the same session and number was already
    /// applied, the command is not applied again and the original result is
    /// returned (exactly-once application).
    ///
    /// # Errors
    ///
    /// See [`ProposeError`]. After [`ProposeError::UnknownOutcome`], retry
    /// with the same session and request number.
    ///
    /// Exactly-once application holds while the session lives. If the
    /// session expires or is evicted before a retry, the retry fails with
    /// [`ProposeError::UnknownSession`], and whether the original command was
    /// applied can only be learned from the product's state. Retry promptly,
    /// well within the [`SessionPolicy`](crate::SessionPolicy) idle timeout.
    fn propose(
        &self,
        session: SessionId,
        request: RequestNumber,
        command: Vec<u8>,
    ) -> impl Future<Output = Result<Committed, ProposeError>> + Send;

    /// Runs a linearizable read.
    ///
    /// The answer, produced by
    /// [`StateMachine::query`](crate::StateMachine::query), reflects every
    /// command committed before the read started, whichever member serves it.
    ///
    /// # Errors
    ///
    /// See [`ReadError`]. Reads never change the state and can be retried.
    fn read(&self, query: Vec<u8>) -> impl Future<Output = Result<Vec<u8>, ReadError>> + Send;

    /// Adds a member that receives the log but does not vote.
    ///
    /// `address` is how other members reach the new member; its format
    /// depends on the transport.
    ///
    /// # Errors
    ///
    /// See [`MembershipError`].
    fn add_follower(
        &self,
        node: NodeId,
        address: String,
    ) -> impl Future<Output = Result<(), MembershipError>> + Send;

    /// Turns a follower into a voter.
    ///
    /// # Errors
    ///
    /// See [`MembershipError`].
    fn promote(&self, node: NodeId) -> impl Future<Output = Result<(), MembershipError>> + Send;

    /// Removes a member from the cluster.
    ///
    /// # Errors
    ///
    /// See [`MembershipError`].
    fn remove(&self, node: NodeId) -> impl Future<Output = Result<(), MembershipError>> + Send;

    /// Moves the primary role to another voter, for maintenance and rolling
    /// upgrades.
    ///
    /// # Errors
    ///
    /// See [`MembershipError`].
    fn transfer_primary(
        &self,
        to: NodeId,
    ) -> impl Future<Output = Result<(), MembershipError>> + Send;

    /// Records in the log the position from which every replica applies
    /// commands with state machine version `version` (guarantee G6).
    ///
    /// Call it once every replica runs a binary whose
    /// [`StateMachine::supported_versions`](crate::StateMachine::supported_versions)
    /// includes `version`. Returns the position of the upgrade.
    ///
    /// # Errors
    ///
    /// [`ProposeError::Rejected`] if `version` is not newer than the version
    /// in force, or if this member, or (for a replicated log) any member of
    /// the cluster, does not support it or cannot confirm that it does.
    /// Otherwise see [`ProposeError`].
    fn propose_upgrade(
        &self,
        version: StateMachineVersion,
    ) -> impl Future<Output = Result<Position, ProposeError>> + Send;

    /// Returns the status of this member, for monitoring.
    fn status(&self) -> Status;
}
