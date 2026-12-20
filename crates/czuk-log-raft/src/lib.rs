//! Implementation of the `czuk-log` contract on
//! [openraft](https://github.com/databendlabs/openraft).
//!
//! [`RaftLog`] is a member of a replicated `czuk-log` cluster: it implements
//! [`czuk_log::Log`] with openraft as the consensus protocol, behind the
//! contract, so products never depend on openraft (ADR-0005). Every replica
//! applies the committed entries with the shared
//! [`czuk_log::replica::Replica`], so consensus time, client sessions and
//! upgrades are decided at the same position on every replica (ADR-0011).
//! Entries and snapshots are stored in the `czuk-log` storage format.
//!
//! # Status
//!
//! Early development. [`LocalCluster`] runs every replica in one process,
//! with an in-process network, storage kept in memory and majority quorums,
//! and injects faults for tests and simulations. Every member serves every
//! request: members forward writes to the primary and serve linearizable
//! reads themselves (ADR-0012). A network transport, durable storage and
//! membership changes are not implemented yet.
//!
//! openraft runs on tokio, with a watch channel that wakes waiting tasks in
//! a fixed order. With [`LocalClusterBuilder::deterministic`], on a
//! single-threaded runtime with paused time, the same seed then gives the
//! same run.

mod cluster;
mod config;
mod disk;
mod log_store;
mod machine;
mod primary;
mod raft_log;
mod rng;
mod router;
mod runtime;

pub use cluster::{ClusterError, LocalCluster, LocalClusterBuilder};
pub use config::{Proposal, TypeConfig};
pub use raft_log::RaftLog;
pub use router::NetworkFaults;
