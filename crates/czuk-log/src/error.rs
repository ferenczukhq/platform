//! Errors returned by the `czuk-log` contract.
//!
//! The contract distinguishes outcomes that are certain from outcomes that are
//! not. A [`ProposeError::Rejected`] command was definitely not committed and
//! can be retried. A [`ProposeError::UnknownOutcome`] command may or may not
//! have been committed; retrying it with the same session and request number
//! is safe, because client sessions guarantee exactly-once application.

use std::error::Error;
use std::fmt;

/// Error returned when proposing a command or opening a session.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProposeError {
    /// The command was definitely not committed (for example, the member is
    /// shutting down). Retrying is safe.
    Rejected(String),
    /// The command may or may not have been committed (for example, a timeout
    /// or a lost connection). Retry with the same session and request number.
    UnknownOutcome,
    /// The session is unknown to the cluster, has expired or was evicted
    /// (see [`SessionPolicy`](crate::SessionPolicy)). Open a new session.
    ///
    /// If this follows [`UnknownOutcome`](Self::UnknownOutcome), whether the
    /// earlier command was applied is not known to `czuk-log`.
    UnknownSession,
    /// A replica or client speaks an unsupported protocol or format version.
    IncompatibleVersion(String),
}

impl fmt::Display for ProposeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "command rejected: {reason}"),
            Self::UnknownOutcome => {
                f.write_str("outcome unknown; retry with the same request number")
            }
            Self::UnknownSession => f.write_str("unknown or expired session"),
            Self::IncompatibleVersion(detail) => write!(f, "incompatible version: {detail}"),
        }
    }
}

impl Error for ProposeError {}

/// Error returned by a linearizable read.
///
/// Reads never change the state, so every read error can be retried safely.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadError {
    /// The read could not be served with linearizable consistency (for
    /// example, no primary is reachable).
    Rejected(String),
    /// A replica or client speaks an unsupported protocol or format version.
    IncompatibleVersion(String),
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "read rejected: {reason}"),
            Self::IncompatibleVersion(detail) => write!(f, "incompatible version: {detail}"),
        }
    }
}

impl Error for ReadError {}

/// Error returned by a membership operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum MembershipError {
    /// The change was definitely not applied. Retrying is safe.
    Rejected(String),
    /// The change may or may not have been applied. Check
    /// [`Log::status`](crate::Log::status) before retrying.
    UnknownOutcome,
    /// A replica speaks an unsupported protocol or format version.
    IncompatibleVersion(String),
}

impl fmt::Display for MembershipError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "membership change rejected: {reason}"),
            Self::UnknownOutcome => f.write_str("membership change outcome unknown"),
            Self::IncompatibleVersion(detail) => write!(f, "incompatible version: {detail}"),
        }
    }
}

impl Error for MembershipError {}

/// Error returned by [`StateMachine::restore`](crate::StateMachine::restore)
/// when a snapshot cannot be decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreError(String);

impl RestoreError {
    /// Creates a restore error with a description of the problem.
    pub fn new(description: impl Into<String>) -> Self {
        Self(description.into())
    }
}

impl fmt::Display for RestoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot restore snapshot: {}", self.0)
    }
}

impl Error for RestoreError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_describe_themselves() {
        assert_eq!(
            ProposeError::Rejected("shutting down".into()).to_string(),
            "command rejected: shutting down"
        );
        assert_eq!(
            RestoreError::new("truncated").to_string(),
            "cannot restore snapshot: truncated"
        );
    }
}
