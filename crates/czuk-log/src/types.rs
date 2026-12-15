//! Identifiers and values used across the `czuk-log` contract.
//!
//! Every value is a distinct type, so that the compiler rejects, for example,
//! an [`Epoch`] where a [`Position`] is expected, even though both are
//! integers underneath.

use std::fmt;

macro_rules! newtype {
    ($(#[$meta:meta])* $name:ident($inner:ty)) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
        pub struct $name($inner);

        impl $name {
            /// Creates a value from its raw representation.
            pub const fn new(raw: $inner) -> Self {
                Self(raw)
            }

            /// Returns the raw representation.
            pub const fn get(self) -> $inner {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

newtype! {
    /// Position of a command in the log.
    ///
    /// Positions increase monotonically. The first command committed to a log
    /// is at position 1; position 0 means that nothing has been committed yet.
    Position(u64)
}

newtype! {
    /// Term of the replica that orders the log.
    ///
    /// Each time a new primary takes over, the epoch increases. Messages from
    /// an older epoch are ignored.
    Epoch(u64)
}

newtype! {
    /// Identifier of a member of a cluster.
    NodeId(u64)
}

newtype! {
    /// Version of a product's state machine rules.
    ///
    /// All replicas switch from one version to the next at the same log
    /// position (guarantee G6).
    StateMachineVersion(u32)
}

newtype! {
    /// Identifier of a client session.
    ///
    /// Sessions give exactly-once application of commands: a client numbers
    /// its requests within a session, and a duplicate request returns the
    /// original response instead of being applied again.
    SessionId(u128)
}

newtype! {
    /// Number of a request within a client session.
    ///
    /// Request numbers start at 1 and increase by one for each new request in
    /// the session. A retry reuses the number of the request it retries.
    RequestNumber(u64)
}

/// Timestamp assigned by the primary to a command before the command is
/// written to the log.
///
/// State machines receive it in [`ApplyContext`](crate::ApplyContext) and never
/// read a clock, so every replica sees the same time for the same command.
/// Consensus time is expressed in nanoseconds since the Unix epoch and never
/// decreases along the log, including across epochs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ConsensusTime(u64);

impl ConsensusTime {
    /// Creates a consensus time from nanoseconds since the Unix epoch.
    pub const fn from_unix_nanos(nanos: u64) -> Self {
        Self(nanos)
    }

    /// Returns the number of nanoseconds since the Unix epoch.
    pub const fn as_unix_nanos(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ConsensusTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}ns", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_round_trip_and_order() {
        assert_eq!(Position::new(7).get(), 7);
        assert!(Position::new(1) < Position::new(2));
        assert_eq!(Position::default(), Position::new(0));
        assert_eq!(Epoch::new(3).to_string(), "3");
        assert_eq!(ConsensusTime::from_unix_nanos(5).as_unix_nanos(), 5);
        assert_eq!(ConsensusTime::from_unix_nanos(5).to_string(), "5ns");
    }
}
