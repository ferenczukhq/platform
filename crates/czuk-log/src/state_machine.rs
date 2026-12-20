//! The state machine that each product implements.

use std::ops::RangeInclusive;

use crate::{ConsensusTime, Position, RestoreError, StateMachineVersion};

/// Information that `czuk-log` passes to [`StateMachine::apply`] together with
/// each committed command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApplyContext {
    position: Position,
    consensus_time: ConsensusTime,
    state_machine_version: StateMachineVersion,
}

impl ApplyContext {
    /// Creates an apply context.
    ///
    /// Implementations of [`Log`](crate::Log) build it for every committed
    /// command. Products only need it to exercise their state machine in tests.
    pub const fn new(
        position: Position,
        consensus_time: ConsensusTime,
        state_machine_version: StateMachineVersion,
    ) -> Self {
        Self {
            position,
            consensus_time,
            state_machine_version,
        }
    }

    /// Position of the command in the log.
    pub const fn position(&self) -> Position {
        self.position
    }

    /// Timestamp assigned to the command by the primary. Use it instead of a
    /// clock.
    pub const fn consensus_time(&self) -> ConsensusTime {
        self.consensus_time
    }

    /// Version of the state machine rules in force at this position.
    pub const fn state_machine_version(&self) -> StateMachineVersion {
        self.state_machine_version
    }
}

/// A product's deterministic state machine.
///
/// `czuk-log` calls [`apply`](Self::apply) with every committed command, in
/// log order, on every replica. For replicas to stay identical, the state
/// machine must be **deterministic**:
///
/// - the same commands, with the same [`ApplyContext`], in the same order, must
///   produce the same state and the same responses on every replica;
/// - it must not read a clock (use [`ApplyContext::consensus_time`]), generate
///   random values, perform I/O, or depend on iteration order of unordered
///   collections.
///
/// Commands, queries, responses and snapshots are opaque bytes. Each product
/// chooses its own encoding; `czuk-log` never interprets them.
///
/// # Example
///
/// ```
/// use czuk_log::{
///     ApplyContext, ConsensusTime, Position, RestoreError, StateMachine,
///     StateMachineVersion,
/// };
///
/// /// A counter. Each command adds its single byte to the total.
/// #[derive(Default)]
/// struct Counter {
///     total: u64,
/// }
///
/// impl StateMachine for Counter {
///     fn apply(&mut self, _ctx: &ApplyContext, command: &[u8]) -> Vec<u8> {
///         match command {
///             [amount] => {
///                 self.total += u64::from(*amount);
///                 self.total.to_be_bytes().to_vec()
///             }
///             // A rejected command is a response, not an error.
///             _ => b"invalid command".to_vec(),
///         }
///     }
///
///     fn query(&self, _query: &[u8]) -> Vec<u8> {
///         self.total.to_be_bytes().to_vec()
///     }
///
///     fn snapshot(&self) -> Vec<u8> {
///         self.total.to_be_bytes().to_vec()
///     }
///
///     fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError> {
///         let bytes: [u8; 8] = snapshot
///             .try_into()
///             .map_err(|_| RestoreError::new("snapshot must be 8 bytes"))?;
///         self.total = u64::from_be_bytes(bytes);
///         Ok(())
///     }
/// }
///
/// let ctx = ApplyContext::new(
///     Position::new(1),
///     ConsensusTime::from_unix_nanos(0),
///     StateMachineVersion::new(1),
/// );
/// let mut counter = Counter::default();
/// counter.apply(&ctx, &[5]);
/// counter.apply(&ctx, &[2]);
/// assert_eq!(counter.query(&[]), 7u64.to_be_bytes());
///
/// let mut restored = Counter::default();
/// restored.restore(&counter.snapshot())?;
/// assert_eq!(restored.query(&[]), counter.query(&[]));
/// # Ok::<(), RestoreError>(())
/// ```
pub trait StateMachine: Send + 'static {
    /// Applies a committed command and returns the response for the client.
    ///
    /// This method cannot fail. A business rule that refuses a command (for
    /// example, insufficient funds) is a response encoded in the returned
    /// bytes, not an error: if applying could fail on one replica and succeed
    /// on another, replicas would diverge.
    fn apply(&mut self, ctx: &ApplyContext, command: &[u8]) -> Vec<u8>;

    /// Answers a read-only query against the current state.
    ///
    /// `czuk-log` decides on which replica and at which moment to call it, so
    /// that the answer is linearizable (guarantee G4). Queries must not change
    /// the state.
    fn query(&self, query: &[u8]) -> Vec<u8>;

    /// Serializes the full state.
    fn snapshot(&self) -> Vec<u8>;

    /// Replaces the current state with the state serialized in `snapshot`.
    ///
    /// # Errors
    ///
    /// Returns [`RestoreError`] if the snapshot cannot be decoded.
    fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError>;

    /// State machine versions this binary can apply commands with.
    ///
    /// A log never switches to a version outside this range: it refuses
    /// [`Log::propose_upgrade`](crate::Log::propose_upgrade) to such a
    /// version, a replicated log refuses it unless every member supports
    /// it, and a replica that would have to apply it stops instead.
    ///
    /// The default supports only version 1. A binary that adds new rules
    /// keeps the old ones and returns, for example, `1..=2`.
    fn supported_versions(&self) -> RangeInclusive<StateMachineVersion> {
        StateMachineVersion::new(1)..=StateMachineVersion::new(1)
    }
}
