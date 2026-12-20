//! The state machine of one replica: the shared [`Replica`] behind
//! openraft's `RaftStateMachine`.

use std::io;
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex, MutexGuard};

use czuk_log::format::{EntryKind, MembershipState, SnapshotEnvelope};
use czuk_log::replica::{Outcome, Replica};
use czuk_log::{ConsensusTime, Epoch, Position, StateMachine, StateMachineVersion};
use futures_util::{Stream, TryStreamExt};
use openraft::storage::{EntryResponder, RaftStateMachine, Snapshot};
use openraft::{OptionalSend, RaftSnapshotBuilder};

use crate::config::{
    LogId, Payload, StoredMembership, TypeConfig, epoch_of, invalid_data, to_membership_record,
};
use crate::disk::SnapshotSlot;

type SnapshotOf = crate::config::Snapshot;
type MetaOf = crate::config::SnapshotMeta;

/// The state machine of one replica. Clones share the same state.
pub(crate) struct Machine<S> {
    inner: Arc<Mutex<MachineInner<S>>>,
}

impl<S> Clone for Machine<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct MachineInner<S> {
    replica: Replica<S>,
    last_applied: Option<LogId>,
    membership: StoredMembership,
    /// The last snapshot, kept on the member's disk.
    snapshot: SnapshotSlot,
    /// Snapshots installed from another replica, for tests.
    #[cfg(test)]
    installed: u64,
}

impl<S: StateMachine> Machine<S> {
    /// Creates the state machine of a member whose last snapshot is in
    /// `snapshot`: an empty slot for a new member, or the slot left on disk
    /// by a member that crashed, whose state is then restored from it.
    ///
    /// # Errors
    ///
    /// Returns an error if the stored snapshot cannot be restored.
    pub(crate) fn recover(replica: Replica<S>, snapshot: SnapshotSlot) -> Result<Self, io::Error> {
        let stored = lock_slot(&snapshot).clone();
        let mut inner = MachineInner {
            replica,
            last_applied: None,
            membership: StoredMembership::default(),
            snapshot,
            #[cfg(test)]
            installed: 0,
        };
        if let Some((meta, data)) = stored {
            inner.restore(&meta, &data)?;
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
        })
    }

    fn lock(&self) -> MutexGuard<'_, MachineInner<S>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Answers a query with this replica's current state.
    pub(crate) fn query(&self, query: &[u8]) -> Vec<u8> {
        self.lock().replica.query(query)
    }

    pub(crate) fn applied(&self) -> Position {
        self.lock().replica.applied()
    }

    pub(crate) fn supported_versions(&self) -> RangeInclusive<StateMachineVersion> {
        self.lock().replica.supported_versions()
    }

    /// Checks, on this member alone, that an upgrade to `version` could be
    /// proposed.
    pub(crate) fn check_upgrade(
        &self,
        version: StateMachineVersion,
    ) -> Result<(), czuk_log::ProposeError> {
        self.lock().replica.check_upgrade(version)
    }

    pub(crate) fn version(&self) -> StateMachineVersion {
        self.lock().replica.version()
    }

    /// Number of snapshots installed from another replica.
    #[cfg(test)]
    pub(crate) fn installed_snapshots(&self) -> u64 {
        self.lock().installed
    }
}

fn lock_slot(slot: &SnapshotSlot) -> MutexGuard<'_, Option<(MetaOf, Vec<u8>)>> {
    slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl<S> MachineInner<S>
where
    S: StateMachine,
{
    fn apply(&mut self, entry: &crate::config::Entry) -> Result<Outcome, io::Error> {
        let position = Position::new(entry.log_id.index);
        let outcome = match &entry.payload {
            Payload::Normal(proposal) => {
                // Last defense (ADR-0014): this binary cannot apply the
                // rules of that version, so stop rather than diverge.
                if let Some(version) = self.replica.cannot_apply(&proposal.kind) {
                    let supported = self.replica.supported_versions();
                    return Err(io::Error::other(format!(
                        "refusing to switch to state machine version {version} at position \
                         {position}: this binary supports {}..={}",
                        supported.start(),
                        supported.end()
                    )));
                }
                self.replica
                    .apply(position, proposal.consensus_time, &proposal.kind)
            }
            Payload::Blank => {
                self.replica
                    .apply(position, ConsensusTime::default(), &EntryKind::Blank)
            }
            Payload::Membership(membership) => {
                self.membership = StoredMembership::new(Some(entry.log_id), membership.clone());
                let kind = EntryKind::Membership(to_membership_record(membership));
                self.replica
                    .apply(position, ConsensusTime::default(), &kind)
            }
        };
        self.last_applied = Some(entry.log_id);
        Ok(outcome)
    }

    fn membership_state(&self) -> MembershipState {
        MembershipState {
            log_id: self
                .membership
                .log_id()
                .map(|id| (epoch_of(&id), Position::new(id.index))),
            membership: to_membership_record(self.membership.membership()),
        }
    }

    fn build_snapshot(&mut self) -> Result<SnapshotOf, io::Error> {
        let epoch = self
            .last_applied
            .as_ref()
            .map_or(Epoch::default(), epoch_of);
        let envelope = self.replica.snapshot(epoch, self.membership_state());
        let data = envelope.encode().map_err(invalid_data)?;
        let meta = MetaOf {
            last_log_id: self.last_applied,
            last_membership: self.membership.clone(),
        };
        *lock_slot(&self.snapshot) = Some((meta.clone(), data.clone()));
        Ok(Snapshot {
            meta,
            snapshot: data,
        })
    }

    fn install(&mut self, meta: &MetaOf, data: Vec<u8>) -> Result<(), io::Error> {
        self.restore(meta, &data)?;
        *lock_slot(&self.snapshot) = Some((meta.clone(), data));
        #[cfg(test)]
        {
            self.installed += 1;
        }
        Ok(())
    }

    /// Replaces the state with the snapshot `data`, checked against `meta`.
    fn restore(&mut self, meta: &MetaOf, data: &[u8]) -> Result<(), io::Error> {
        let envelope = SnapshotEnvelope::decode(data).map_err(invalid_data)?;
        let (epoch, index) = meta
            .last_log_id
            .map_or((Epoch::default(), 0), |id| (epoch_of(&id), id.index));
        if envelope.position != Position::new(index) || envelope.epoch != epoch {
            return Err(invalid_data(
                "snapshot envelope does not match its metadata",
            ));
        }
        self.replica.restore(&envelope).map_err(invalid_data)?;
        self.last_applied = meta.last_log_id;
        self.membership = meta.last_membership.clone();
        Ok(())
    }
}

impl<S: StateMachine> RaftStateMachine<TypeConfig> for Machine<S> {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let inner = self.lock();
        Ok((inner.last_applied, inner.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let outcome = self.lock().apply(&entry)?;
            if let Some(responder) = responder {
                responder.send(outcome);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &MetaOf,
        snapshot: Vec<u8>,
    ) -> Result<(), io::Error> {
        self.lock().install(meta, snapshot)
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<SnapshotOf>, io::Error> {
        let inner = self.lock();
        let stored = lock_slot(&inner.snapshot).clone();
        Ok(stored.map(|(meta, snapshot)| Snapshot { meta, snapshot }))
    }
}

impl<S: StateMachine> RaftSnapshotBuilder<TypeConfig> for Machine<S> {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf, io::Error> {
        self.lock().build_snapshot()
    }
}
