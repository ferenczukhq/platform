//! The log of one replica, kept in memory as frames of the storage format.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::ops::RangeBounds;
use std::sync::{Arc, Mutex, MutexGuard};

use czuk_log::format::EntryRecord;
use openraft::storage::{IOFlushed, LogState, RaftLogStorage};
use openraft::{OptionalSend, RaftLogReader};

use crate::config::{Entry, LogId, TypeConfig, from_record, invalid_data, to_record};

type Vote = <TypeConfig as openraft::RaftTypeConfig>::Vote;

/// The log of one replica: entries as `CZLE` frames, plus the vote and the
/// committed position that openraft persists.
///
/// Everything is kept in memory. Clones share the same log.
#[derive(Clone, Default)]
pub(crate) struct LogStore {
    inner: Arc<Mutex<LogInner>>,
}

#[derive(Default)]
struct LogInner {
    /// Frames by position.
    frames: BTreeMap<u64, Vec<u8>>,
    vote: Option<Vote>,
    committed: Option<LogId>,
    last_purged: Option<LogId>,
}

impl LogStore {
    fn lock(&self) -> MutexGuard<'_, LogInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn decode(frame: &[u8]) -> Result<Entry, io::Error> {
    let record = EntryRecord::decode(frame).map_err(invalid_data)?;
    from_record(record).map_err(invalid_data)
}

impl LogStore {
    /// Flips one bit in the middle of the stored frame at `position`, to
    /// simulate disk corruption. Returns whether such a frame exists.
    pub(crate) fn corrupt(&self, position: u64) -> bool {
        let mut inner = self.lock();
        let Some(frame) = inner.frames.get_mut(&position) else {
            return false;
        };
        let middle = frame.len() / 2;
        frame[middle] ^= 0x01;
        true
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        let inner = self.lock();
        inner
            .frames
            .range(range)
            .map(|(_, frame)| decode(frame))
            .collect()
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.lock().vote)
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let inner = self.lock();
        let last_log_id = match inner.frames.last_key_value() {
            Some((_, frame)) => Some(decode(frame)?.log_id),
            None => inner.last_purged,
        };
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        self.lock().vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        self.lock().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        Ok(self.lock().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut inner = self.lock();
            for entry in entries {
                let frame = to_record(&entry).encode().map_err(invalid_data)?;
                inner.frames.insert(entry.log_id.index, frame);
            }
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        let mut inner = self.lock();
        let keep_until = last_log_id.map_or(0, |log_id| log_id.index + 1);
        let _removed = inner.frames.split_off(&keep_until);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let mut inner = self.lock();
        let kept = inner.frames.split_off(&(log_id.index + 1));
        inner.frames = kept;
        inner.last_purged = Some(log_id);
        Ok(())
    }
}
