//! In-memory reference implementation of [`Log`].

use std::collections::{BTreeMap, BTreeSet};
use std::future::{self, Future};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{
    ApplyContext, Committed, ConsensusTime, Epoch, Log, MembershipError, NodeId, Position,
    ProposeError, ReadError, RequestNumber, Role, SessionId, SessionPolicy, StateMachine,
    StateMachineVersion, Status,
};

const NODE: NodeId = NodeId::new(1);
const EPOCH: Epoch = Epoch::new(1);
const INITIAL_VERSION: StateMachineVersion = StateMachineVersion::new(1);
const STOPPED: &str = "log stopped after a state machine panic";
const NO_MEMBERSHIP: &str = "not supported by the in-memory log";

type Clock = Box<dyn Fn() -> ConsensusTime + Send + Sync>;

/// A [`Log`] that runs in a single process, without network or disk.
///
/// `MemoryLog` is the reference implementation of the contract. It is meant
/// for tests of products and of `czuk-log` itself: it applies commands, client
/// sessions, [`ConsensusTime`] and state machine upgrades exactly as the
/// contract describes, but it keeps everything in memory and has a single
/// member.
///
/// - The only member is node 1, always the primary, in epoch 1.
/// - Every operation completes before it returns; the returned futures are
///   already ready and need no async runtime.
/// - Membership operations and [`Log::transfer_primary`] are not supported and
///   return [`MembershipError::Rejected`].
/// - Client sessions expire and are evicted as the [`SessionPolicy`]
///   describes. Expiry is checked whenever a session is opened or a command
///   is proposed, at the consensus time an entry would receive at that moment.
/// - Nothing survives the process: guarantee G1 (durability) and G5 (storage
///   integrity) do not apply.
///
/// If the state machine panics, the panic reaches the caller and the log
/// stops: every later operation is rejected and [`Log::status`] reports
/// [`Role::Unavailable`].
///
/// [`MemoryLog::new`] uses the system clock and the default
/// [`SessionPolicy`]; use [`MemoryLog::builder`] to choose either.
pub struct MemoryLog<S> {
    inner: Mutex<Inner<S>>,
    clock: Clock,
}

/// Builds a [`MemoryLog`]. Created by [`MemoryLog::builder`].
pub struct MemoryLogBuilder<S> {
    state_machine: S,
    clock: Clock,
    session_policy: SessionPolicy,
}

impl<S: StateMachine> MemoryLogBuilder<S> {
    /// Takes consensus time from `clock` instead of the system clock.
    ///
    /// The log never lets consensus time decrease: if `clock` goes back, the
    /// last consensus time is reused.
    #[must_use]
    pub fn clock(mut self, clock: impl Fn() -> ConsensusTime + Send + Sync + 'static) -> Self {
        self.clock = Box::new(clock);
        self
    }

    /// Uses `policy` to expire and evict client sessions instead of the
    /// default policy.
    #[must_use]
    pub fn session_policy(mut self, policy: SessionPolicy) -> Self {
        self.session_policy = policy;
        self
    }

    /// Creates the log.
    pub fn build(self) -> MemoryLog<S> {
        MemoryLog {
            inner: Mutex::new(Inner {
                state_machine: self.state_machine,
                entries: Vec::new(),
                applied: Position::default(),
                sessions: Sessions::new(self.session_policy),
                version: INITIAL_VERSION,
                last_time: ConsensusTime::default(),
            }),
            clock: self.clock,
        }
    }
}

impl<S: StateMachine> MemoryLog<S> {
    /// Creates a log that applies commands to `state_machine`, with consensus
    /// time taken from the system clock and the default [`SessionPolicy`].
    pub fn new(state_machine: S) -> Self {
        Self::builder(state_machine).build()
    }

    /// Creates a log that takes consensus time from `clock`, with the default
    /// [`SessionPolicy`].
    ///
    /// The log never lets consensus time decrease: if `clock` goes back, the
    /// last consensus time is reused.
    pub fn with_clock(
        state_machine: S,
        clock: impl Fn() -> ConsensusTime + Send + Sync + 'static,
    ) -> Self {
        Self::builder(state_machine).clock(clock).build()
    }

    /// Starts building a log that applies commands to `state_machine`.
    pub fn builder(state_machine: S) -> MemoryLogBuilder<S> {
        MemoryLogBuilder {
            state_machine,
            clock: Box::new(system_time),
            session_policy: SessionPolicy::default(),
        }
    }

    /// Locks the state, or returns `None` if a state machine panic stopped
    /// the log.
    fn lock(&self) -> Option<MutexGuard<'_, Inner<S>>> {
        self.inner.lock().ok()
    }

    /// Consensus time that an entry appended now would receive.
    fn now(&self, inner: &Inner<S>) -> ConsensusTime {
        inner.last_time.max((self.clock)())
    }

    fn open_session_now(&self) -> Result<SessionId, ProposeError> {
        let mut inner = self
            .lock()
            .ok_or_else(|| ProposeError::Rejected(STOPPED.into()))?;
        let now = self.now(&inner);
        inner.sessions.expire(now);
        inner.sessions.make_room();
        let position = inner.append(EntryKind::OpenSession, now);
        inner.applied = position;
        let session = SessionId::new(u128::from(position.get()));
        inner.sessions.open(session, now);
        Ok(session)
    }

    fn propose_now(
        &self,
        session: SessionId,
        request: RequestNumber,
        command: Vec<u8>,
    ) -> Result<Committed, ProposeError> {
        let mut inner = self
            .lock()
            .ok_or_else(|| ProposeError::Rejected(STOPPED.into()))?;
        let now = self.now(&inner);
        inner.sessions.expire(now);
        let state = inner
            .sessions
            .get(session)
            .ok_or(ProposeError::UnknownSession)?;
        let last = state.last_request.get();
        if request.get() == last
            && let Some(result) = &state.last_result
        {
            return Ok(result.clone());
        }
        if last.checked_add(1) != Some(request.get()) {
            return Err(ProposeError::Rejected(format!(
                "request number {request} out of order in session {session}; expected {}",
                last.saturating_add(1)
            )));
        }

        let position = inner.append(
            EntryKind::Command {
                session,
                request,
                command: command.clone(),
            },
            now,
        );
        let ctx = ApplyContext::new(position, inner.last_time, inner.version);
        let response = inner.state_machine.apply(&ctx, &command);
        inner.applied = position;

        let result = Committed::new(position, response);
        let time = inner.last_time;
        inner
            .sessions
            .record(session, request, result.clone(), time);
        Ok(result)
    }

    fn read_now(&self, query: &[u8]) -> Result<Vec<u8>, ReadError> {
        let inner = self
            .lock()
            .ok_or_else(|| ReadError::Rejected(STOPPED.into()))?;
        Ok(inner.state_machine.query(query))
    }

    fn propose_upgrade_now(&self, version: StateMachineVersion) -> Result<Position, ProposeError> {
        let mut inner = self
            .lock()
            .ok_or_else(|| ProposeError::Rejected(STOPPED.into()))?;
        if version <= inner.version {
            return Err(ProposeError::Rejected(format!(
                "state machine version {version} is not newer than version {} in force",
                inner.version
            )));
        }
        let now = self.now(&inner);
        let position = inner.append(EntryKind::Upgrade(version), now);
        inner.version = version;
        inner.applied = position;
        Ok(position)
    }
}

impl<S: StateMachine> Log for MemoryLog<S> {
    fn open_session(&self) -> impl Future<Output = Result<SessionId, ProposeError>> + Send {
        future::ready(self.open_session_now())
    }

    fn propose(
        &self,
        session: SessionId,
        request: RequestNumber,
        command: Vec<u8>,
    ) -> impl Future<Output = Result<Committed, ProposeError>> + Send {
        future::ready(self.propose_now(session, request, command))
    }

    fn read(&self, query: Vec<u8>) -> impl Future<Output = Result<Vec<u8>, ReadError>> + Send {
        future::ready(self.read_now(&query))
    }

    fn add_follower(
        &self,
        _node: NodeId,
        _address: String,
    ) -> impl Future<Output = Result<(), MembershipError>> + Send {
        future::ready(Err(MembershipError::Rejected(NO_MEMBERSHIP.into())))
    }

    fn promote(&self, _node: NodeId) -> impl Future<Output = Result<(), MembershipError>> + Send {
        future::ready(Err(MembershipError::Rejected(NO_MEMBERSHIP.into())))
    }

    fn remove(&self, _node: NodeId) -> impl Future<Output = Result<(), MembershipError>> + Send {
        future::ready(Err(MembershipError::Rejected(NO_MEMBERSHIP.into())))
    }

    fn transfer_primary(
        &self,
        _to: NodeId,
    ) -> impl Future<Output = Result<(), MembershipError>> + Send {
        future::ready(Err(MembershipError::Rejected(NO_MEMBERSHIP.into())))
    }

    fn propose_upgrade(
        &self,
        version: StateMachineVersion,
    ) -> impl Future<Output = Result<Position, ProposeError>> + Send {
        future::ready(self.propose_upgrade_now(version))
    }

    fn status(&self) -> Status {
        let stopped = self.inner.is_poisoned();
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let (role, primary) = if stopped {
            (Role::Unavailable, None)
        } else {
            (Role::Primary, Some(NODE))
        };
        Status::new(
            NODE,
            role,
            EPOCH,
            primary,
            inner.committed(),
            inner.applied,
            inner.version,
        )
    }
}

/// State of the log, guarded by a single mutex.
struct Inner<S> {
    state_machine: S,
    entries: Vec<Entry>,
    applied: Position,
    sessions: Sessions,
    version: StateMachineVersion,
    last_time: ConsensusTime,
}

impl<S> Inner<S> {
    /// Appends an entry stamped with consensus time and returns its position.
    fn append(&mut self, kind: EntryKind, now: ConsensusTime) -> Position {
        self.last_time = self.last_time.max(now);
        self.entries.push(Entry {
            consensus_time: self.last_time,
            kind,
        });
        self.committed()
    }

    /// Position of the last entry. With a single member, every appended entry
    /// is committed.
    fn committed(&self) -> Position {
        Position::new(self.entries.len() as u64)
    }
}

/// An entry of the log. Entries are kept, though nothing reads them yet, to
/// mirror what a durable implementation stores.
#[allow(dead_code, reason = "entries mirror what a durable log stores")]
struct Entry {
    consensus_time: ConsensusTime,
    kind: EntryKind,
}

#[allow(dead_code, reason = "entries mirror what a durable log stores")]
enum EntryKind {
    OpenSession,
    Command {
        session: SessionId,
        request: RequestNumber,
        command: Vec<u8>,
    },
    Upgrade(StateMachineVersion),
}

/// The client session table, with an index by last activity for expiry and
/// eviction.
struct Sessions {
    policy: SessionPolicy,
    table: BTreeMap<SessionId, Session>,
    by_activity: BTreeSet<(ConsensusTime, SessionId)>,
}

/// Last request of a client session, its result and the consensus time of
/// the session's last activity.
struct Session {
    last_request: RequestNumber,
    last_result: Option<Committed>,
    last_activity: ConsensusTime,
}

impl Sessions {
    fn new(policy: SessionPolicy) -> Self {
        Self {
            policy,
            table: BTreeMap::new(),
            by_activity: BTreeSet::new(),
        }
    }

    fn get(&self, session: SessionId) -> Option<&Session> {
        self.table.get(&session)
    }

    /// Removes sessions idle for more than the policy's timeout at `now`.
    fn expire(&mut self, now: ConsensusTime) {
        let timeout = u64::try_from(self.policy.idle_timeout().as_nanos()).unwrap_or(u64::MAX);
        while let Some(&(last_activity, session)) = self.by_activity.first() {
            let idle = now
                .as_unix_nanos()
                .saturating_sub(last_activity.as_unix_nanos());
            if idle <= timeout {
                break;
            }
            self.by_activity.pop_first();
            self.table.remove(&session);
        }
    }

    /// Evicts the least recently active sessions until a new one fits.
    fn make_room(&mut self) {
        while self.table.len() >= self.policy.max_sessions().get() {
            let Some((_, session)) = self.by_activity.pop_first() else {
                break;
            };
            self.table.remove(&session);
        }
    }

    fn open(&mut self, session: SessionId, now: ConsensusTime) {
        self.table.insert(
            session,
            Session {
                last_request: RequestNumber::default(),
                last_result: None,
                last_activity: now,
            },
        );
        self.by_activity.insert((now, session));
    }

    /// Records a newly applied request, which counts as activity.
    fn record(
        &mut self,
        session: SessionId,
        request: RequestNumber,
        result: Committed,
        now: ConsensusTime,
    ) {
        if let Some(state) = self.table.get_mut(&session) {
            self.by_activity.remove(&(state.last_activity, session));
            self.by_activity.insert((now, session));
            state.last_request = request;
            state.last_result = Some(result);
            state.last_activity = now;
        }
    }
}

/// Reads the system clock. Times before the Unix epoch read as zero; times
/// beyond `u64` nanoseconds (year 2554) saturate.
fn system_time() -> ConsensusTime {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
        });
    ConsensusTime::from_unix_nanos(nanos)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::panic::{self, AssertUnwindSafe};
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use super::*;
    use crate::RestoreError;

    /// Polls a future once. `MemoryLog` futures are always ready.
    fn block_on<F: Future>(future: F) -> F::Output {
        let mut future = pin!(future);
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("MemoryLog futures are always ready"),
        }
    }

    /// Responds with the apply context it received; panics on `b"panic"`;
    /// answers queries with the number of commands applied.
    #[derive(Default)]
    struct Recorder {
        applied: u64,
    }

    impl StateMachine for Recorder {
        fn apply(&mut self, ctx: &ApplyContext, command: &[u8]) -> Vec<u8> {
            assert!(command != b"panic", "state machine panic requested");
            self.applied += 1;
            let mut response = Vec::new();
            response.extend_from_slice(&ctx.position().get().to_be_bytes());
            response.extend_from_slice(&ctx.consensus_time().as_unix_nanos().to_be_bytes());
            response.extend_from_slice(&ctx.state_machine_version().get().to_be_bytes());
            response
        }

        fn query(&self, _query: &[u8]) -> Vec<u8> {
            self.applied.to_be_bytes().to_vec()
        }

        fn snapshot(&self) -> Vec<u8> {
            self.applied.to_be_bytes().to_vec()
        }

        fn restore(&mut self, _snapshot: &[u8]) -> Result<(), RestoreError> {
            Err(RestoreError::new("not used"))
        }
    }

    /// The apply context that `Recorder` encoded in a response.
    fn context(committed: &Committed) -> (u64, u64, u32) {
        let r = &committed.response;
        (
            u64::from_be_bytes(r[0..8].try_into().unwrap()),
            u64::from_be_bytes(r[8..16].try_into().unwrap()),
            u32::from_be_bytes(r[16..20].try_into().unwrap()),
        )
    }

    fn applied(log: &MemoryLog<Recorder>) -> u64 {
        let answer = block_on(log.read(Vec::new())).unwrap();
        u64::from_be_bytes(answer.try_into().unwrap())
    }

    fn request(n: u64) -> RequestNumber {
        RequestNumber::new(n)
    }

    fn fixed_clock(nanos: u64) -> impl Fn() -> ConsensusTime + Send + Sync + 'static {
        move || ConsensusTime::from_unix_nanos(nanos)
    }

    #[test]
    fn positions_start_at_one_and_sessions_take_one() {
        let log = MemoryLog::new(Recorder::default());
        assert_eq!(log.status().committed, Position::new(0));

        let session = block_on(log.open_session()).unwrap();
        assert_eq!(session, SessionId::new(1));

        let first = block_on(log.propose(session, request(1), b"a".to_vec())).unwrap();
        let second = block_on(log.propose(session, request(2), b"b".to_vec())).unwrap();
        assert_eq!(first.position, Position::new(2));
        assert_eq!(second.position, Position::new(3));
        assert_eq!(context(&second).0, 3);
        assert_eq!(applied(&log), 2);
    }

    #[test]
    fn duplicate_request_returns_original_result_without_applying() {
        let log = MemoryLog::new(Recorder::default());
        let session = block_on(log.open_session()).unwrap();

        let original = block_on(log.propose(session, request(1), b"a".to_vec())).unwrap();
        let retry = block_on(log.propose(session, request(1), b"a".to_vec())).unwrap();
        assert_eq!(retry, original);
        assert_eq!(applied(&log), 1);
        assert_eq!(log.status().committed, Position::new(2));
    }

    #[test]
    fn out_of_order_requests_are_rejected() {
        let log = MemoryLog::new(Recorder::default());
        let session = block_on(log.open_session()).unwrap();

        for n in [0, 2] {
            let error = block_on(log.propose(session, request(n), Vec::new())).unwrap_err();
            assert!(matches!(error, ProposeError::Rejected(_)), "{error}");
        }

        block_on(log.propose(session, request(1), Vec::new())).unwrap();
        block_on(log.propose(session, request(2), Vec::new())).unwrap();
        for n in [1, 4] {
            let error = block_on(log.propose(session, request(n), Vec::new())).unwrap_err();
            assert!(matches!(error, ProposeError::Rejected(_)), "{error}");
        }
        assert_eq!(applied(&log), 2);
    }

    #[test]
    fn sessions_are_independent() {
        let log = MemoryLog::new(Recorder::default());
        let a = block_on(log.open_session()).unwrap();
        let b = block_on(log.open_session()).unwrap();
        assert_ne!(a, b);

        block_on(log.propose(a, request(1), Vec::new())).unwrap();
        block_on(log.propose(b, request(1), Vec::new())).unwrap();
        assert_eq!(applied(&log), 2);
    }

    #[test]
    fn unknown_session_is_reported() {
        let log = MemoryLog::new(Recorder::default());
        let error = block_on(log.propose(SessionId::new(42), request(1), Vec::new())).unwrap_err();
        assert_eq!(error, ProposeError::UnknownSession);
    }

    #[test]
    fn consensus_time_never_decreases() {
        let now = Arc::new(AtomicU64::new(100));
        let clock = Arc::clone(&now);
        let log = MemoryLog::with_clock(Recorder::default(), move || {
            ConsensusTime::from_unix_nanos(clock.load(Ordering::SeqCst))
        });
        let session = block_on(log.open_session()).unwrap();

        let mut times = Vec::new();
        for (n, clock_value) in [(1, 100), (2, 50), (3, 200)] {
            now.store(clock_value, Ordering::SeqCst);
            let committed = block_on(log.propose(session, request(n), Vec::new())).unwrap();
            times.push(context(&committed).1);
        }
        assert_eq!(times, [100, 100, 200]);
    }

    #[test]
    fn system_clock_is_used_by_default() {
        let log = MemoryLog::new(Recorder::default());
        let session = block_on(log.open_session()).unwrap();
        let committed = block_on(log.propose(session, request(1), Vec::new())).unwrap();
        assert!(context(&committed).1 > 0);
    }

    #[test]
    fn upgrade_switches_version_after_its_position() {
        let log = MemoryLog::with_clock(Recorder::default(), fixed_clock(1));
        let session = block_on(log.open_session()).unwrap();

        let before = block_on(log.propose(session, request(1), Vec::new())).unwrap();
        let upgrade = block_on(log.propose_upgrade(StateMachineVersion::new(2))).unwrap();
        let after = block_on(log.propose(session, request(2), Vec::new())).unwrap();

        assert_eq!(context(&before).2, 1);
        assert_eq!(upgrade, Position::new(3));
        assert_eq!(after.position, Position::new(4));
        assert_eq!(context(&after).2, 2);
        assert_eq!(
            log.status().state_machine_version,
            StateMachineVersion::new(2)
        );
    }

    #[test]
    fn upgrade_to_an_older_or_equal_version_is_rejected() {
        let log = MemoryLog::new(Recorder::default());
        for version in [0, 1] {
            let error = block_on(log.propose_upgrade(StateMachineVersion::new(version)));
            assert!(matches!(error, Err(ProposeError::Rejected(_))));
        }
        assert_eq!(log.status().committed, Position::new(0));
    }

    #[test]
    fn membership_changes_are_not_supported() {
        let log = MemoryLog::new(Recorder::default());
        let node = NodeId::new(2);
        let results = [
            block_on(log.add_follower(node, "replica-2:7000".into())),
            block_on(log.promote(node)),
            block_on(log.remove(node)),
            block_on(log.transfer_primary(node)),
        ];
        for result in results {
            assert!(matches!(result, Err(MembershipError::Rejected(_))));
        }
    }

    #[test]
    fn status_reports_a_single_primary() {
        let log = MemoryLog::new(Recorder::default());
        let session = block_on(log.open_session()).unwrap();
        block_on(log.propose(session, request(1), Vec::new())).unwrap();

        let status = log.status();
        assert_eq!(status.node, NodeId::new(1));
        assert_eq!(status.role, Role::Primary);
        assert_eq!(status.epoch, Epoch::new(1));
        assert_eq!(status.primary, Some(NodeId::new(1)));
        assert_eq!(status.committed, Position::new(2));
        assert_eq!(status.applied, Position::new(2));
        assert_eq!(status.state_machine_version, StateMachineVersion::new(1));
    }

    #[test]
    fn state_machine_panic_stops_the_log() {
        let log = MemoryLog::new(Recorder::default());
        let session = block_on(log.open_session()).unwrap();
        block_on(log.propose(session, request(1), Vec::new())).unwrap();

        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            block_on(log.propose(session, request(2), b"panic".to_vec()))
        }));
        assert!(outcome.is_err());

        let status = log.status();
        assert_eq!(status.role, Role::Unavailable);
        assert_eq!(status.primary, None);
        assert_eq!(status.committed, Position::new(3));
        assert_eq!(status.applied, Position::new(2));

        let stopped = ProposeError::Rejected(STOPPED.into());
        assert_eq!(block_on(log.open_session()), Err(stopped.clone()));
        assert_eq!(
            block_on(log.propose(session, request(3), Vec::new())),
            Err(stopped.clone())
        );
        assert_eq!(
            block_on(log.propose_upgrade(StateMachineVersion::new(2))),
            Err(stopped)
        );
        assert!(matches!(
            block_on(log.read(Vec::new())),
            Err(ReadError::Rejected(_))
        ));
    }

    #[test]
    fn memory_log_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<MemoryLog<Recorder>>();
    }

    const SECOND: u64 = 1_000_000_000;

    /// A log with a manual clock, in seconds, and the given session policy.
    fn manual_log(idle_secs: u64, max_sessions: usize) -> (MemoryLog<Recorder>, Arc<AtomicU64>) {
        let now = Arc::new(AtomicU64::new(SECOND));
        let clock = Arc::clone(&now);
        let policy = SessionPolicy::new(
            Duration::from_secs(idle_secs),
            NonZeroUsize::new(max_sessions).unwrap(),
        );
        let log = MemoryLog::builder(Recorder::default())
            .clock(move || ConsensusTime::from_unix_nanos(clock.load(Ordering::SeqCst)))
            .session_policy(policy)
            .build();
        (log, now)
    }

    fn advance(now: &AtomicU64, nanos: u64) {
        now.fetch_add(nanos, Ordering::SeqCst);
    }

    #[test]
    fn session_expires_after_more_than_the_idle_timeout() {
        let (log, now) = manual_log(10, 100);
        let session = block_on(log.open_session()).unwrap();
        block_on(log.propose(session, request(1), Vec::new())).unwrap();

        advance(&now, 10 * SECOND);
        block_on(log.propose(session, request(2), Vec::new())).unwrap();

        advance(&now, 10 * SECOND + 1);
        let error = block_on(log.propose(session, request(3), Vec::new())).unwrap_err();
        assert_eq!(error, ProposeError::UnknownSession);
        assert_eq!(applied(&log), 2);
    }

    #[test]
    fn retry_does_not_renew_a_session() {
        let (log, now) = manual_log(10, 100);
        let session = block_on(log.open_session()).unwrap();
        let first = block_on(log.propose(session, request(1), Vec::new())).unwrap();

        advance(&now, 6 * SECOND);
        let retry = block_on(log.propose(session, request(1), Vec::new())).unwrap();
        assert_eq!(retry, first);

        advance(&now, 6 * SECOND);
        let error = block_on(log.propose(session, request(1), Vec::new())).unwrap_err();
        assert_eq!(error, ProposeError::UnknownSession);
    }

    #[test]
    fn expiry_uses_consensus_time_not_a_clock_going_back() {
        let (log, now) = manual_log(10, 100);
        let session = block_on(log.open_session()).unwrap();
        advance(&now, 20 * SECOND);
        let other = block_on(log.open_session()).unwrap();

        now.store(SECOND, Ordering::SeqCst);
        let error = block_on(log.propose(session, request(1), Vec::new())).unwrap_err();
        assert_eq!(error, ProposeError::UnknownSession);
        block_on(log.propose(other, request(1), Vec::new())).unwrap();
    }

    #[test]
    fn least_recently_active_session_is_evicted() {
        let (log, now) = manual_log(3600, 2);
        let a = block_on(log.open_session()).unwrap();
        advance(&now, SECOND);
        let b = block_on(log.open_session()).unwrap();
        advance(&now, SECOND);
        block_on(log.propose(a, request(1), Vec::new())).unwrap();
        advance(&now, SECOND);
        let c = block_on(log.open_session()).unwrap();

        let error = block_on(log.propose(b, request(1), Vec::new())).unwrap_err();
        assert_eq!(error, ProposeError::UnknownSession);
        block_on(log.propose(a, request(2), Vec::new())).unwrap();
        block_on(log.propose(c, request(1), Vec::new())).unwrap();
    }

    #[test]
    fn eviction_ties_go_to_the_oldest_session() {
        let (log, _now) = manual_log(3600, 2);
        let a = block_on(log.open_session()).unwrap();
        let b = block_on(log.open_session()).unwrap();
        block_on(log.open_session()).unwrap();

        let error = block_on(log.propose(a, request(1), Vec::new())).unwrap_err();
        assert_eq!(error, ProposeError::UnknownSession);
        block_on(log.propose(b, request(1), Vec::new())).unwrap();
    }

    #[test]
    fn default_policy_keeps_idle_sessions_for_an_hour() {
        let now = Arc::new(AtomicU64::new(SECOND));
        let clock = Arc::clone(&now);
        let log = MemoryLog::with_clock(Recorder::default(), move || {
            ConsensusTime::from_unix_nanos(clock.load(Ordering::SeqCst))
        });
        let session = block_on(log.open_session()).unwrap();
        advance(&now, 3600 * SECOND);
        block_on(log.propose(session, request(1), Vec::new())).unwrap();
        advance(&now, 3600 * SECOND + 1);
        let error = block_on(log.propose(session, request(2), Vec::new())).unwrap_err();
        assert_eq!(error, ProposeError::UnknownSession);
    }
}
