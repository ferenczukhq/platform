//! The deterministic part of a replica, shared by implementations of
//! [`Log`](crate::Log).
//!
//! A [`Replica`] holds what every replica of a log keeps identical: the
//! product's state machine, the client session table, the state machine
//! version in force, the last consensus time and the last applied position.
//! An implementation of [`Log`](crate::Log) writes entries to its log however
//! it likes and hands every committed entry to [`Replica::apply`], in log
//! order, on every replica.
//!
//! Every decision is taken in [`Replica::apply`], from the entry alone:
//! the effective consensus time, session expiry and eviction, duplicate and
//! out-of-order requests, and upgrades. All replicas therefore decide the
//! same at the same position, whoever proposed the entry and whatever their
//! clocks say (ADR-0011).
//!
//! This module is for implementations of [`Log`](crate::Log); products do
//! not need it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::format::{EntryKind, MembershipState, SessionRecord, SnapshotEnvelope};
use crate::{
    ApplyContext, Committed, ConsensusTime, Epoch, Position, ProposeError, RequestNumber,
    RestoreError, SessionId, SessionPolicy, StateMachine, StateMachineVersion,
};

/// Reads the system clock as a consensus time. Times before the Unix epoch
/// read as zero; times beyond `u64` nanoseconds (year 2554) saturate.
///
/// Implementations use it as the default clock of the primary.
pub fn system_clock() -> ConsensusTime {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
        });
    ConsensusTime::from_unix_nanos(nanos)
}

/// Version of the state machine rules when a log starts.
pub const INITIAL_VERSION: StateMachineVersion = StateMachineVersion::new(1);

/// What applying an entry decided.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// A client session was opened.
    SessionOpened(SessionId),
    /// A command was applied to the product's state machine.
    Applied(Committed),
    /// The request was already applied; this is its stored result. The
    /// product's state machine was not called.
    Duplicate(Committed),
    /// The session was never opened, has expired or was evicted.
    UnknownSession,
    /// The request number is neither the next request of the session nor
    /// the last one.
    OutOfOrder {
        /// The request number the session expects next.
        expected: RequestNumber,
    },
    /// The state machine version changed at this position.
    Upgraded(Position),
    /// The upgrade was refused: its version is not newer than the one in
    /// force.
    UpgradeRefused {
        /// The version in force.
        current: StateMachineVersion,
    },
    /// The entry has no effect on the product (a blank or membership entry).
    Recorded,
}

impl Outcome {
    /// The result of `Log::open_session` for this outcome.
    ///
    /// # Errors
    ///
    /// [`ProposeError::Rejected`] for any outcome but
    /// [`SessionOpened`](Self::SessionOpened).
    pub fn into_session(self) -> Result<SessionId, ProposeError> {
        match self {
            Self::SessionOpened(session) => Ok(session),
            other => Err(unexpected(&other)),
        }
    }

    /// The result of `Log::propose` for this outcome.
    ///
    /// # Errors
    ///
    /// [`ProposeError::UnknownSession`] or [`ProposeError::Rejected`], as the
    /// outcome says.
    pub fn into_committed(self) -> Result<Committed, ProposeError> {
        match self {
            Self::Applied(result) | Self::Duplicate(result) => Ok(result),
            Self::UnknownSession => Err(ProposeError::UnknownSession),
            Self::OutOfOrder { expected } => Err(ProposeError::Rejected(format!(
                "request number out of order; the session expects {expected}"
            ))),
            other => Err(unexpected(&other)),
        }
    }

    /// The result of `Log::propose_upgrade` for this outcome.
    ///
    /// # Errors
    ///
    /// [`ProposeError::Rejected`] if the upgrade was refused.
    pub fn into_upgrade(self) -> Result<Position, ProposeError> {
        match self {
            Self::Upgraded(position) => Ok(position),
            Self::UpgradeRefused { current } => Err(ProposeError::Rejected(format!(
                "state machine version is not newer than version {current} in force"
            ))),
            other => Err(unexpected(&other)),
        }
    }
}

fn unexpected(outcome: &Outcome) -> ProposeError {
    ProposeError::Rejected(format!("unexpected outcome: {outcome:?}"))
}

/// The deterministic state of one replica. See the [module](self) docs.
pub struct Replica<S> {
    state_machine: S,
    sessions: Sessions,
    version: StateMachineVersion,
    last_time: ConsensusTime,
    applied: Position,
}

impl<S: StateMachine> Replica<S> {
    /// Creates an empty replica around the product's state machine.
    pub fn new(state_machine: S, policy: SessionPolicy) -> Self {
        Self {
            state_machine,
            sessions: Sessions::new(policy),
            version: INITIAL_VERSION,
            last_time: ConsensusTime::default(),
            applied: Position::default(),
        }
    }

    /// Applies the entry at `position`, proposed with consensus time
    /// `proposed_time`, and returns what it decided.
    ///
    /// The effective consensus time is the later of `proposed_time` and the
    /// last consensus time applied, so it never decreases. Sessions idle for
    /// longer than the policy allows expire at that time before the entry
    /// takes effect.
    pub fn apply(
        &mut self,
        position: Position,
        proposed_time: ConsensusTime,
        kind: &EntryKind,
    ) -> Outcome {
        let time = self.last_time.max(proposed_time);
        self.last_time = time;
        self.sessions.expire(time);

        let outcome = match kind {
            EntryKind::OpenSession => {
                self.sessions.make_room();
                let session = SessionId::new(u128::from(position.get()));
                self.sessions.open(session, time);
                Outcome::SessionOpened(session)
            }
            EntryKind::Command {
                session,
                request,
                command,
            } => match self.sessions.check(*session, *request) {
                Check::New => {
                    let ctx = ApplyContext::new(position, time, self.version);
                    let response = self.state_machine.apply(&ctx, command);
                    let result = Committed::new(position, response);
                    self.sessions
                        .record(*session, *request, result.clone(), time);
                    Outcome::Applied(result)
                }
                Check::Duplicate(result) => Outcome::Duplicate(result),
                Check::Unknown => Outcome::UnknownSession,
                Check::OutOfOrder(expected) => Outcome::OutOfOrder { expected },
            },
            EntryKind::Upgrade(version) => {
                if *version > self.version {
                    self.version = *version;
                    Outcome::Upgraded(position)
                } else {
                    Outcome::UpgradeRefused {
                        current: self.version,
                    }
                }
            }
            _ => Outcome::Recorded,
        };
        self.applied = position;
        outcome
    }

    /// Decides a command before it is written to the log, at consensus time
    /// `now`, so that a single-member log can skip writing requests that
    /// would not be applied.
    ///
    /// Expires idle sessions at `now`. Returns `Ok(())` if the command would
    /// be applied, or the outcome that applying it would return.
    ///
    /// # Errors
    ///
    /// The [`Outcome`] of a duplicate, out-of-order or unknown-session
    /// request.
    pub fn precheck(
        &mut self,
        session: SessionId,
        request: RequestNumber,
        now: ConsensusTime,
    ) -> Result<(), Outcome> {
        self.sessions.expire(self.last_time.max(now));
        match self.sessions.check(session, request) {
            Check::New => Ok(()),
            Check::Duplicate(result) => Err(Outcome::Duplicate(result)),
            Check::Unknown => Err(Outcome::UnknownSession),
            Check::OutOfOrder(expected) => Err(Outcome::OutOfOrder { expected }),
        }
    }

    /// Answers a read-only query with the product's state machine.
    pub fn query(&self, query: &[u8]) -> Vec<u8> {
        self.state_machine.query(query)
    }

    /// Last applied position.
    pub fn applied(&self) -> Position {
        self.applied
    }

    /// State machine version in force.
    pub fn version(&self) -> StateMachineVersion {
        self.version
    }

    /// State machine versions the product's binary supports.
    pub fn supported_versions(&self) -> RangeInclusive<StateMachineVersion> {
        self.state_machine.supported_versions()
    }

    /// Checks that an upgrade to `version` may be proposed here: newer than
    /// the version in force and supported by this binary.
    ///
    /// # Errors
    ///
    /// [`ProposeError::Rejected`] saying why not.
    pub fn check_upgrade(&self, version: StateMachineVersion) -> Result<(), ProposeError> {
        if version <= self.version {
            return Outcome::UpgradeRefused {
                current: self.version,
            }
            .into_upgrade()
            .map(|_| ());
        }
        let supported = self.supported_versions();
        if !supported.contains(&version) {
            return Err(ProposeError::Rejected(format!(
                "this binary supports state machine versions {}..={}, not {version}",
                supported.start(),
                supported.end()
            )));
        }
        Ok(())
    }

    /// Whether applying `kind` would switch to a version this binary cannot
    /// apply. A replica must stop rather than apply such an entry.
    pub fn cannot_apply(&self, kind: &EntryKind) -> Option<StateMachineVersion> {
        match kind {
            EntryKind::Upgrade(version)
                if *version > self.version && !self.supported_versions().contains(version) =>
            {
                Some(*version)
            }
            _ => None,
        }
    }

    /// Last consensus time applied.
    pub fn last_time(&self) -> ConsensusTime {
        self.last_time
    }

    /// Takes a snapshot at the last applied position, which was written in
    /// `epoch`, with the given membership.
    pub fn snapshot(&self, epoch: Epoch, membership: MembershipState) -> SnapshotEnvelope {
        SnapshotEnvelope {
            position: self.applied,
            epoch,
            consensus_time: self.last_time,
            state_machine_version: self.version,
            membership,
            sessions: self.sessions.export(),
            state: self.state_machine.snapshot(),
        }
    }

    /// Replaces the whole state with the one in `envelope`.
    ///
    /// # Errors
    ///
    /// Returns [`RestoreError`] if the envelope is at a state machine version
    /// this binary does not support, holds a session twice, or the product's
    /// state machine cannot restore its state. The replica is left
    /// unchanged only if the session table is refused.
    pub fn restore(&mut self, envelope: &SnapshotEnvelope) -> Result<(), RestoreError> {
        let supported = self.supported_versions();
        if !supported.contains(&envelope.state_machine_version) {
            return Err(RestoreError::new(format!(
                "snapshot at state machine version {}, this binary supports {}..={}",
                envelope.state_machine_version,
                supported.start(),
                supported.end()
            )));
        }
        let sessions = Sessions::restore(self.sessions.policy, &envelope.sessions)?;
        self.state_machine.restore(&envelope.state)?;
        self.sessions = sessions;
        self.version = envelope.state_machine_version;
        self.last_time = envelope.consensus_time;
        self.applied = envelope.position;
        Ok(())
    }
}

/// What the session table says about a request.
enum Check {
    New,
    Duplicate(Committed),
    Unknown,
    OutOfOrder(RequestNumber),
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

    fn check(&self, session: SessionId, request: RequestNumber) -> Check {
        let Some(state) = self.table.get(&session) else {
            return Check::Unknown;
        };
        let last = state.last_request.get();
        if request.get() == last
            && let Some(result) = &state.last_result
        {
            return Check::Duplicate(result.clone());
        }
        if last.checked_add(1) == Some(request.get()) {
            Check::New
        } else {
            Check::OutOfOrder(RequestNumber::new(last.saturating_add(1)))
        }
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

    /// The sessions as stored in a snapshot, in ascending session order.
    fn export(&self) -> Vec<SessionRecord> {
        self.table
            .iter()
            .map(|(&session, state)| SessionRecord {
                session,
                last_request: state.last_request,
                last_activity: state.last_activity,
                last_result: state.last_result.clone(),
            })
            .collect()
    }

    /// Rebuilds a table from a snapshot.
    fn restore(policy: SessionPolicy, records: &[SessionRecord]) -> Result<Self, RestoreError> {
        let mut sessions = Self::new(policy);
        for record in records {
            if sessions.table.contains_key(&record.session) {
                return Err(RestoreError::new("duplicate session in snapshot"));
            }
            sessions
                .by_activity
                .insert((record.last_activity, record.session));
            sessions.table.insert(
                record.session,
                Session {
                    last_request: record.last_request,
                    last_result: record.last_result.clone(),
                    last_activity: record.last_activity,
                },
            );
        }
        Ok(sessions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::MembershipRecord;

    /// Counts applied commands; answers queries with the count.
    #[derive(Default)]
    struct Counter {
        applied: u64,
    }

    impl StateMachine for Counter {
        fn apply(&mut self, _ctx: &ApplyContext, _command: &[u8]) -> Vec<u8> {
            self.applied += 1;
            self.applied.to_be_bytes().to_vec()
        }

        fn query(&self, _query: &[u8]) -> Vec<u8> {
            self.applied.to_be_bytes().to_vec()
        }

        fn snapshot(&self) -> Vec<u8> {
            self.applied.to_be_bytes().to_vec()
        }

        fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError> {
            let bytes: [u8; 8] = snapshot
                .try_into()
                .map_err(|_| RestoreError::new("counter state must be 8 bytes"))?;
            self.applied = u64::from_be_bytes(bytes);
            Ok(())
        }

        fn supported_versions(&self) -> RangeInclusive<StateMachineVersion> {
            StateMachineVersion::new(1)..=StateMachineVersion::new(3)
        }
    }

    fn replica() -> Replica<Counter> {
        Replica::new(Counter::default(), SessionPolicy::default())
    }

    fn time(nanos: u64) -> ConsensusTime {
        ConsensusTime::from_unix_nanos(nanos)
    }

    fn command(session: SessionId, request: u64) -> EntryKind {
        EntryKind::Command {
            session,
            request: RequestNumber::new(request),
            command: Vec::new(),
        }
    }

    fn applied(replica: &Replica<Counter>) -> u64 {
        u64::from_be_bytes(replica.query(&[]).try_into().unwrap())
    }

    #[test]
    fn a_retry_written_twice_is_applied_once() {
        let mut replica = replica();
        let session = replica
            .apply(Position::new(1), time(10), &EntryKind::OpenSession)
            .into_session()
            .unwrap();
        let first = replica.apply(Position::new(2), time(10), &command(session, 1));
        let retry = replica.apply(Position::new(3), time(10), &command(session, 1));

        let Outcome::Applied(original) = first else {
            panic!("first write not applied: {first:?}");
        };
        assert_eq!(retry, Outcome::Duplicate(original));
        assert_eq!(applied(&replica), 1);
        assert_eq!(replica.applied(), Position::new(3));
    }

    #[test]
    fn consensus_time_is_the_later_of_proposed_and_last() {
        let mut replica = replica();
        replica.apply(Position::new(1), time(100), &EntryKind::Blank);
        replica.apply(Position::new(2), time(50), &EntryKind::Blank);
        assert_eq!(replica.last_time(), time(100));
        replica.apply(Position::new(3), time(150), &EntryKind::Blank);
        assert_eq!(replica.last_time(), time(150));
    }

    #[test]
    fn unknown_and_out_of_order_requests_are_not_applied() {
        let mut replica = replica();
        let unknown = replica.apply(Position::new(1), time(1), &command(SessionId::new(9), 1));
        assert_eq!(unknown, Outcome::UnknownSession);

        let session = replica
            .apply(Position::new(2), time(1), &EntryKind::OpenSession)
            .into_session()
            .unwrap();
        let gap = replica.apply(Position::new(3), time(1), &command(session, 2));
        assert_eq!(
            gap,
            Outcome::OutOfOrder {
                expected: RequestNumber::new(1)
            }
        );
        assert_eq!(applied(&replica), 0);
    }

    #[test]
    fn upgrades_must_be_newer() {
        let mut replica = replica();
        let same = replica.apply(
            Position::new(1),
            time(1),
            &EntryKind::Upgrade(INITIAL_VERSION),
        );
        assert_eq!(
            same,
            Outcome::UpgradeRefused {
                current: INITIAL_VERSION
            }
        );
        let next = StateMachineVersion::new(2);
        let upgraded = replica.apply(Position::new(2), time(1), &EntryKind::Upgrade(next));
        assert_eq!(upgraded, Outcome::Upgraded(Position::new(2)));
        assert_eq!(replica.version(), next);
    }

    #[test]
    fn blank_and_membership_entries_only_advance_the_position() {
        let mut replica = replica();
        assert_eq!(
            replica.apply(Position::new(1), time(5), &EntryKind::Blank),
            Outcome::Recorded
        );
        let membership = EntryKind::Membership(MembershipRecord::default());
        assert_eq!(
            replica.apply(Position::new(2), time(0), &membership),
            Outcome::Recorded
        );
        assert_eq!(replica.applied(), Position::new(2));
        assert_eq!(replica.last_time(), time(5));
        assert_eq!(applied(&replica), 0);
    }

    #[test]
    fn snapshot_and_restore_carry_the_whole_state() {
        let mut original = replica();
        let session = original
            .apply(Position::new(1), time(7), &EntryKind::OpenSession)
            .into_session()
            .unwrap();
        let first = original.apply(Position::new(2), time(8), &command(session, 1));
        original.apply(
            Position::new(3),
            time(9),
            &EntryKind::Upgrade(StateMachineVersion::new(3)),
        );
        let envelope = original.snapshot(Epoch::new(2), MembershipState::default());

        let mut restored = replica();
        restored.restore(&envelope).unwrap();
        assert_eq!(restored.applied(), Position::new(3));
        assert_eq!(restored.version(), StateMachineVersion::new(3));
        assert_eq!(restored.last_time(), time(9));
        assert_eq!(applied(&restored), 1);

        let Outcome::Applied(first) = first else {
            panic!("not applied");
        };
        let retry = restored.apply(Position::new(4), time(9), &command(session, 1));
        assert_eq!(retry, Outcome::Duplicate(first));
    }

    #[test]
    fn upgrades_are_checked_against_the_supported_versions() {
        let replica = replica();
        assert!(replica.check_upgrade(StateMachineVersion::new(2)).is_ok());
        assert!(replica.check_upgrade(StateMachineVersion::new(3)).is_ok());
        for version in [0, 1, 4] {
            assert!(matches!(
                replica.check_upgrade(StateMachineVersion::new(version)),
                Err(ProposeError::Rejected(_))
            ));
        }
        assert_eq!(
            replica.cannot_apply(&EntryKind::Upgrade(StateMachineVersion::new(4))),
            Some(StateMachineVersion::new(4))
        );
        // Upgrades to a version not newer are refused at apply time on
        // every replica alike: they can be applied.
        assert_eq!(
            replica.cannot_apply(&EntryKind::Upgrade(StateMachineVersion::new(1))),
            None
        );
        assert_eq!(
            replica.cannot_apply(&EntryKind::Upgrade(StateMachineVersion::new(3))),
            None
        );
    }

    #[test]
    fn a_snapshot_at_an_unsupported_version_is_refused() {
        let mut original = replica();
        original.apply(
            Position::new(1),
            time(1),
            &EntryKind::Upgrade(StateMachineVersion::new(3)),
        );
        let mut envelope = original.snapshot(Epoch::new(1), MembershipState::default());
        envelope.state_machine_version = StateMachineVersion::new(4);
        let mut restored = replica();
        assert!(restored.restore(&envelope).is_err());
        assert_eq!(restored.version(), INITIAL_VERSION);
    }
}
