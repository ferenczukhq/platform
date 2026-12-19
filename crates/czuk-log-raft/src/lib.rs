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
//! with an in-process network and in-memory storage, and majority quorums.
//! Only the primary serves requests; forwarding, a network transport,
//! durable storage and membership changes are not implemented yet.

mod config;
mod log_store;
mod machine;
mod raft_log;
mod router;

pub use config::{Proposal, TypeConfig};
pub use raft_log::{ClusterError, LocalCluster, LocalClusterBuilder, RaftLog};
