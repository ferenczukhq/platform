//! Expiry policy for client sessions.

use std::num::NonZeroUsize;
use std::time::Duration;

/// How long idle client sessions live and how many a cluster keeps.
///
/// Client sessions give exactly-once application of commands, but the
/// session table cannot grow forever. Sessions are removed in two ways:
///
/// - **Idle timeout.** A session expires once more than
///   [`idle_timeout`](Self::idle_timeout) has passed, in consensus time,
///   since its last activity. Activity is opening the session or applying a
///   new request in it; a retry answered with the stored result is not
///   activity.
/// - **Size limit.** When the table already holds
///   [`max_sessions`](Self::max_sessions) sessions, opening a new session
///   evicts the least recently active one.
///
/// Both decisions depend only on the log (positions and
/// [`ConsensusTime`](crate::ConsensusTime)), never on a local clock, so every
/// replica removes the same sessions at the same position. For that to hold,
/// **every replica of a cluster must use the same policy.**
///
/// A request in an expired or evicted session fails with
/// [`ProposeError::UnknownSession`](crate::ProposeError::UnknownSession).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct SessionPolicy {
    idle_timeout: Duration,
    max_sessions: NonZeroUsize,
}

impl SessionPolicy {
    /// Default idle timeout: one hour.
    pub const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(60 * 60);

    /// Default maximum number of sessions: 10 000.
    pub const DEFAULT_MAX_SESSIONS: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

    /// Creates a policy.
    pub const fn new(idle_timeout: Duration, max_sessions: NonZeroUsize) -> Self {
        Self {
            idle_timeout,
            max_sessions,
        }
    }

    /// Time without activity after which a session expires.
    pub const fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }

    /// Maximum number of sessions kept at once.
    pub const fn max_sessions(&self) -> NonZeroUsize {
        self.max_sessions
    }
}

impl Default for SessionPolicy {
    /// One hour of idle timeout and at most 10 000 sessions.
    fn default() -> Self {
        Self::new(Self::DEFAULT_IDLE_TIMEOUT, Self::DEFAULT_MAX_SESSIONS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policy() {
        let policy = SessionPolicy::default();
        assert_eq!(policy.idle_timeout(), Duration::from_secs(3600));
        assert_eq!(policy.max_sessions().get(), 10_000);
    }
}
