//! What a member keeps across a simulated crash.

use std::sync::{Arc, Mutex};

use crate::config::SnapshotMeta;
use crate::log_store::LogStore;

/// The last snapshot of a member, with its metadata.
pub(crate) type SnapshotSlot = Arc<Mutex<Option<(SnapshotMeta, Vec<u8>)>>>;

/// The storage of one member that survives a crash: its log store (entries,
/// vote and committed position) and its last snapshot. Everything else a
/// member holds is lost when it crashes.
///
/// It is kept in memory and stands in for a disk in tests and simulations.
#[derive(Clone, Default)]
pub(crate) struct Disk {
    pub(crate) log: LogStore,
    pub(crate) snapshot: SnapshotSlot,
}
