//! Conformance test suite for implementations of the `czuk-log` contract.
//!
//! Every implementation of [`Log`] must pass this suite. The scenarios use
//! only the public contract, so they apply unchanged to any implementation.
//!
//! # Status
//!
//! Version 0 checks behaviour without faults, through one member: total order
//! and exactly-once application, honest acknowledgement, linearizable reads,
//! consensus time, state machine upgrades and client session expiry. Injected
//! faults and membership changes are not covered yet.
//!
//! # Running the suite
//!
//! Each scenario is an `async fn` that takes an async function creating a
//! new log around a [`Probe`], with a [`SessionPolicy`] and a [`TestClock`]
//! that the log must use for consensus time. The suite does not depend on an async
//! runtime: the caller supplies one. [`conformance_suite!`] generates one
//! `#[test]` per scenario:
//!
//! ```ignore
//! czuk_log_conformance::conformance_suite!(
//!     new_log = async |probe: Probe, policy: SessionPolicy, clock: TestClock| {
//!         MemoryLog::builder(probe)
//!             .clock(clock.reader())
//!             .session_policy(policy)
//!             .build()
//!     },
//!     block_on = block_on,
//! );
//! ```
//!
//! The scenarios observe what was applied through [`Probe`], the suite's own
//! state machine, which answers every query with the full history of commands
//! it applied.

use std::num::NonZeroUsize;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use czuk_log::{
    ApplyContext, Committed, ConsensusTime, Log, Position, ProposeError, RequestNumber,
    RestoreError, SessionId, SessionPolicy, StateMachine, StateMachineVersion,
};

/// A manual clock that scenarios move to control consensus time.
///
/// Clones share the same time. Implementations under test read it through
/// [`reader`](Self::reader) wherever they would read a clock. The clock may
/// be set backwards; consensus time must still never decrease.
#[derive(Debug, Clone)]
pub struct TestClock(Arc<AtomicU64>);

impl TestClock {
    /// Time at which every scenario starts: one second after the Unix epoch.
    pub const START: ConsensusTime = ConsensusTime::from_unix_nanos(1_000_000_000);

    /// Creates a clock at [`START`](Self::START).
    pub fn new() -> Self {
        Self(Arc::new(AtomicU64::new(Self::START.as_unix_nanos())))
    }

    /// Current time of the clock.
    pub fn now(&self) -> ConsensusTime {
        ConsensusTime::from_unix_nanos(self.0.load(Ordering::SeqCst))
    }

    /// Sets the clock, forwards or backwards.
    pub fn set(&self, time: ConsensusTime) {
        self.0.store(time.as_unix_nanos(), Ordering::SeqCst);
    }

    /// Moves the clock forward.
    pub fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).expect("duration fits in u64 nanoseconds");
        self.0.fetch_add(nanos, Ordering::SeqCst);
    }

    /// A function that reads this clock, to give to the implementation.
    pub fn reader(&self) -> impl Fn() -> ConsensusTime + Send + Sync + 'static {
        let clock = self.clone();
        move || clock.now()
    }
}

impl Default for TestClock {
    fn default() -> Self {
        Self::new()
    }
}

/// A command as applied by [`Probe`], with its [`ApplyContext`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Applied {
    /// Position of the command in the log.
    pub position: Position,
    /// Consensus time of the command.
    pub consensus_time: ConsensusTime,
    /// State machine version in force at the position.
    pub state_machine_version: StateMachineVersion,
    /// The command.
    pub command: Vec<u8>,
}

impl Applied {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.position.get().to_be_bytes());
        out.extend_from_slice(&self.consensus_time.as_unix_nanos().to_be_bytes());
        out.extend_from_slice(&self.state_machine_version.get().to_be_bytes());
        let len = u32::try_from(self.command.len()).expect("commands are shorter than 4 GiB");
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(&self.command);
    }

    /// Decodes a sequence of encoded records.
    fn decode_all(mut bytes: &[u8]) -> Option<Vec<Self>> {
        let mut records = Vec::new();
        while !bytes.is_empty() {
            let (position, rest) = bytes.split_first_chunk::<8>()?;
            let (time, rest) = rest.split_first_chunk::<8>()?;
            let (version, rest) = rest.split_first_chunk::<4>()?;
            let (len, rest) = rest.split_first_chunk::<4>()?;
            let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
            if rest.len() < len {
                return None;
            }
            let (command, rest) = rest.split_at(len);
            records.push(Self {
                position: Position::new(u64::from_be_bytes(*position)),
                consensus_time: ConsensusTime::from_unix_nanos(u64::from_be_bytes(*time)),
                state_machine_version: StateMachineVersion::new(u32::from_be_bytes(*version)),
                command: command.to_vec(),
            });
            bytes = rest;
        }
        Some(records)
    }
}

/// The suite's state machine. It records every command it applies.
///
/// - [`apply`](StateMachine::apply) responds with the [`Applied`] record of
///   the command.
/// - [`query`](StateMachine::query) ignores its input and answers with the
///   full history; decode it with [`Probe::decode_history`].
/// - [`snapshot`](StateMachine::snapshot) holds the full history.
/// - [`supported_versions`](StateMachine::supported_versions) is `1..=3`
///   unless set with [`Probe::with_versions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Probe {
    history: Vec<Applied>,
    versions: RangeInclusive<StateMachineVersion>,
}

impl Default for Probe {
    fn default() -> Self {
        Self {
            history: Vec::new(),
            versions: StateMachineVersion::new(1)..=StateMachineVersion::new(3),
        }
    }
}

impl Probe {
    /// Creates a probe with an empty history.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a probe that supports state machine versions `versions`, as
    /// the binary of one release would.
    pub fn with_versions(versions: RangeInclusive<StateMachineVersion>) -> Self {
        Self {
            history: Vec::new(),
            versions,
        }
    }

    /// Decodes the answer to a query, or a response, into records.
    ///
    /// Returns `None` if the bytes are not records written by a probe.
    pub fn decode_history(bytes: &[u8]) -> Option<Vec<Applied>> {
        Applied::decode_all(bytes)
    }

    fn encode_history(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for applied in &self.history {
            applied.encode(&mut out);
        }
        out
    }
}

impl StateMachine for Probe {
    fn apply(&mut self, ctx: &ApplyContext, command: &[u8]) -> Vec<u8> {
        let applied = Applied {
            position: ctx.position(),
            consensus_time: ctx.consensus_time(),
            state_machine_version: ctx.state_machine_version(),
            command: command.to_vec(),
        };
        let mut response = Vec::new();
        applied.encode(&mut response);
        self.history.push(applied);
        response
    }

    fn query(&self, _query: &[u8]) -> Vec<u8> {
        self.encode_history()
    }

    fn snapshot(&self) -> Vec<u8> {
        self.encode_history()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError> {
        self.history = Applied::decode_all(snapshot)
            .ok_or_else(|| RestoreError::new("malformed probe history"))?;
        Ok(())
    }

    fn supported_versions(&self) -> RangeInclusive<StateMachineVersion> {
        self.versions.clone()
    }
}

/// Creates a log with `policy` and a fresh [`TestClock`].
async fn start<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
    policy: SessionPolicy,
) -> (L, TestClock) {
    let clock = TestClock::new();
    (new_log(Probe::new(), policy, clock.clone()).await, clock)
}

fn policy(idle_timeout: Duration, max_sessions: usize) -> SessionPolicy {
    SessionPolicy::new(
        idle_timeout,
        NonZeroUsize::new(max_sessions).expect("max_sessions is positive"),
    )
}

/// Reads the history of commands applied, through a linearizable read.
async fn history(log: &impl Log) -> Vec<Applied> {
    let answer = log.read(Vec::new()).await.expect("read failed");
    Probe::decode_history(&answer).expect("malformed history")
}

async fn open(log: &impl Log) -> SessionId {
    log.open_session().await.expect("open_session failed")
}

async fn propose(log: &impl Log, session: SessionId, request: u64, command: &[u8]) -> Committed {
    log.propose(session, RequestNumber::new(request), command.to_vec())
        .await
        .expect("propose failed")
}

/// The record that [`Probe`] returned for a committed command.
fn record(committed: &Committed) -> Applied {
    let mut records = Probe::decode_history(&committed.response).expect("malformed response");
    assert_eq!(records.len(), 1, "a response holds one record");
    records.remove(0)
}

/// Positions of committed commands increase strictly, and each command is
/// applied at the position reported in its result (G2).
pub async fn positions_increase_and_match_apply_context<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let session = open(&log).await;

    let mut last = Position::default();
    for request in 1..=5_u64 {
        let committed = propose(&log, session, request, &request.to_be_bytes()).await;
        assert!(
            committed.position > last,
            "position {} does not follow {last}",
            committed.position
        );
        assert_eq!(record(&committed).position, committed.position);
        last = committed.position;
    }
}

/// Commands are applied exactly in the order they were proposed (G2).
pub async fn commands_are_applied_in_proposed_order<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let session = open(&log).await;

    let commands: Vec<Vec<u8>> = (1..=10u8).map(|n| vec![n; usize::from(n)]).collect();
    for (request, command) in (1..).zip(&commands) {
        propose(&log, session, request, command).await;
    }
    let applied: Vec<Vec<u8>> = history(&log).await.into_iter().map(|a| a.command).collect();
    assert_eq!(applied, commands);
}

/// Retrying the last request of a session returns the original result and
/// does not apply the command again (G2, exactly once).
pub async fn retry_returns_the_original_result<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let session = open(&log).await;

    let first = propose(&log, session, 1, b"first").await;
    assert_eq!(propose(&log, session, 1, b"first").await, first);

    let second = propose(&log, session, 2, b"second").await;
    assert_eq!(propose(&log, session, 2, b"second").await, second);

    let applied: Vec<Vec<u8>> = history(&log).await.into_iter().map(|a| a.command).collect();
    assert_eq!(applied, [b"first".to_vec(), b"second".to_vec()]);
}

/// Interleaved sessions number their requests independently (G2).
pub async fn sessions_are_independent<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let a = open(&log).await;
    let b = open(&log).await;
    assert_ne!(a, b, "sessions must have distinct ids");

    propose(&log, a, 1, b"a1").await;
    propose(&log, b, 1, b"b1").await;
    let a2 = propose(&log, a, 2, b"a2").await;
    propose(&log, b, 2, b"b2").await;
    assert_eq!(propose(&log, a, 2, b"a2").await, a2);

    let applied: Vec<Vec<u8>> = history(&log).await.into_iter().map(|a| a.command).collect();
    assert_eq!(
        applied,
        [
            b"a1".to_vec(),
            b"b1".to_vec(),
            b"a2".to_vec(),
            b"b2".to_vec()
        ]
    );
}

/// A session that was never opened is reported as unknown.
pub async fn unknown_session_is_reported<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let result = log
        .propose(
            SessionId::new(u128::MAX),
            RequestNumber::new(1),
            b"x".to_vec(),
        )
        .await;
    assert_eq!(result, Err(ProposeError::UnknownSession));
    assert!(history(&log).await.is_empty());
}

/// Once `propose` succeeds, the command is applied, visible to reads and
/// reflected in the status (G3, G4).
pub async fn acknowledged_command_is_visible<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let session = open(&log).await;

    for request in 1..=3_u64 {
        let command = request.to_be_bytes();
        let committed = propose(&log, session, request, &command).await;

        let last = history(&log).await.pop().expect("history is empty");
        assert_eq!(last.position, committed.position);
        assert_eq!(last.command, command);

        let status = log.status();
        assert!(status.committed >= committed.position);
        assert!(status.applied >= committed.position);
    }
}

/// Consensus time never decreases along the log.
pub async fn consensus_time_never_decreases<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, clock) = start(new_log, SessionPolicy::default()).await;
    let session = open(&log).await;

    let start = TestClock::START.as_unix_nanos();
    let readings = [0, 5, 3, 3, 9, 1, 12, 12, 7, 20];
    for (request, reading) in (1..).zip(readings) {
        clock.set(ConsensusTime::from_unix_nanos(start + reading));
        propose(&log, session, request, &[]).await;
    }
    let times: Vec<ConsensusTime> = history(&log)
        .await
        .into_iter()
        .map(|a| a.consensus_time)
        .collect();
    assert!(
        times.is_sorted(),
        "consensus time decreased along the log: {times:?}"
    );
    assert!(
        times.last().unwrap().as_unix_nanos() >= start + 20,
        "consensus time does not follow the clock forward: {times:?}"
    );
}

/// A state machine upgrade takes effect right after its position (G6).
pub async fn upgrade_takes_effect_after_its_position<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let session = open(&log).await;
    let current = log.status().state_machine_version;
    let next = StateMachineVersion::new(current.get() + 1);

    let before = record(&propose(&log, session, 1, b"before").await);
    let upgrade = log.propose_upgrade(next).await.expect("upgrade failed");
    let after = record(&propose(&log, session, 2, b"after").await);

    assert!(before.position < upgrade && upgrade < after.position);
    assert_eq!(before.state_machine_version, current);
    assert_eq!(after.state_machine_version, next);
    assert_eq!(log.status().state_machine_version, next);
}

/// An upgrade to a version that is not newer than the one in force is
/// rejected, and nothing changes (G6).
pub async fn upgrade_to_a_version_not_newer_is_rejected<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let current = log.status().state_machine_version;
    for version in [current, StateMachineVersion::new(current.get() - 1)] {
        let refused = log.propose_upgrade(version).await;
        assert!(
            matches!(refused, Err(ProposeError::Rejected(_))),
            "upgrade to {version} while {current} is in force: {refused:?}"
        );
    }
    assert_eq!(log.status().state_machine_version, current);
}

/// An upgrade to a version the binary does not support is rejected, and
/// nothing changes (G6).
pub async fn upgrade_beyond_supported_versions_is_rejected<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, _clock) = start(new_log, SessionPolicy::default()).await;
    let current = log.status().state_machine_version;
    let beyond = StateMachineVersion::new(Probe::new().supported_versions().end().get() + 1);
    let refused = log.propose_upgrade(beyond).await;
    assert!(
        matches!(refused, Err(ProposeError::Rejected(_))),
        "upgrade to unsupported version {beyond}: {refused:?}"
    );
    assert_eq!(log.status().state_machine_version, current);
    // The log still works.
    let session = open(&log).await;
    propose(&log, session, 1, b"after").await;
}

/// An idle session expires once more than the idle timeout has passed since
/// its last activity, in consensus time.
pub async fn idle_session_expires<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let timeout = Duration::from_secs(10);
    let (log, clock) = start(new_log, policy(timeout, 100)).await;
    let session = open(&log).await;
    propose(&log, session, 1, b"first").await;

    clock.advance(timeout);
    propose(&log, session, 2, b"at the timeout").await;

    clock.advance(timeout + Duration::from_nanos(1));
    let result = log
        .propose(session, RequestNumber::new(3), b"too late".to_vec())
        .await;
    assert_eq!(result, Err(ProposeError::UnknownSession));

    let applied: Vec<Vec<u8>> = history(&log).await.into_iter().map(|a| a.command).collect();
    assert_eq!(applied, [b"first".to_vec(), b"at the timeout".to_vec()]);
}

/// Opening a session and applying new requests keep it alive; a retry
/// answered with the stored result does not.
pub async fn new_requests_renew_a_session<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let timeout = Duration::from_secs(10);
    let step = Duration::from_secs(6);
    let (log, clock) = start(new_log, policy(timeout, 100)).await;
    let session = open(&log).await;

    let mut last = None;
    for request in 1..=5 {
        clock.advance(step);
        last = Some(propose(&log, session, request, &request.to_be_bytes()).await);
    }

    clock.advance(step);
    let retry = propose(&log, session, 5, &5_u64.to_be_bytes()).await;
    assert_eq!(Some(retry), last);

    clock.advance(step);
    let result = log
        .propose(session, RequestNumber::new(5), 5_u64.to_be_bytes().to_vec())
        .await;
    assert_eq!(result, Err(ProposeError::UnknownSession));
}

/// When the session table is full, opening a session evicts the least
/// recently active one.
pub async fn least_recently_active_session_is_evicted<L: Log>(
    new_log: &impl AsyncFn(Probe, SessionPolicy, TestClock) -> L,
) {
    let (log, clock) = start(new_log, policy(Duration::from_secs(3600), 2)).await;
    let a = open(&log).await;
    clock.advance(Duration::from_secs(1));
    let b = open(&log).await;
    clock.advance(Duration::from_secs(1));
    propose(&log, a, 1, b"a1").await;
    clock.advance(Duration::from_secs(1));
    let c = open(&log).await;

    let result = log.propose(b, RequestNumber::new(1), b"b1".to_vec()).await;
    assert_eq!(result, Err(ProposeError::UnknownSession));
    propose(&log, a, 2, b"a2").await;
    propose(&log, c, 1, b"c1").await;

    let applied: Vec<Vec<u8>> = history(&log).await.into_iter().map(|a| a.command).collect();
    assert_eq!(applied, [b"a1".to_vec(), b"a2".to_vec(), b"c1".to_vec()]);
}

/// Generates one `#[test]` per conformance scenario.
///
/// - `new_log`: an expression of a type that implements
///   `AsyncFn(Probe, SessionPolicy, TestClock) -> L`, where `L` implements
///   [`Log`]. Each scenario calls it once to create a fresh log, which must
///   apply commands to the probe, expire sessions with the policy and take
///   consensus time from the clock.
/// - `block_on`: the path of a function that runs a future to completion,
///   `fn<F: Future>(F) -> F::Output`.
#[macro_export]
macro_rules! conformance_suite {
    (new_log = $new_log:expr, block_on = $block_on:path $(,)?) => {
        $crate::__conformance_tests!(
            $new_log,
            $block_on;
            positions_increase_and_match_apply_context,
            commands_are_applied_in_proposed_order,
            retry_returns_the_original_result,
            sessions_are_independent,
            unknown_session_is_reported,
            acknowledged_command_is_visible,
            consensus_time_never_decreases,
            upgrade_takes_effect_after_its_position,
            upgrade_to_a_version_not_newer_is_rejected,
            upgrade_beyond_supported_versions_is_rejected,
            idle_session_expires,
            new_requests_renew_a_session,
            least_recently_active_session_is_evicted,
        );
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __conformance_tests {
    ($new_log:expr, $block_on:path; $($scenario:ident),* $(,)?) => {
        $(
            #[test]
            fn $scenario() {
                $block_on($crate::$scenario(&$new_log));
            }
        )*
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_records_round_trip() {
        let mut probe = Probe::new();
        for (n, command) in [&b""[..], b"x", b"longer command"].into_iter().enumerate() {
            let n = n as u64 + 1;
            let ctx = ApplyContext::new(
                Position::new(n),
                ConsensusTime::from_unix_nanos(n * 10),
                StateMachineVersion::new(1),
            );
            let response = probe.apply(&ctx, command);
            assert_eq!(
                Probe::decode_history(&response),
                Some(vec![probe.history.last().unwrap().clone()])
            );
        }
        assert_eq!(
            Probe::decode_history(&probe.query(&[])),
            Some(probe.history.clone())
        );

        let mut restored = Probe::new();
        restored.restore(&probe.snapshot()).unwrap();
        assert_eq!(restored, probe);

        let snapshot = probe.snapshot();
        assert!(restored.restore(&snapshot[..snapshot.len() - 1]).is_err());
    }
}
