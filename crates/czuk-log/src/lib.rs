//! `czuk-log` is the replicated, consensus-based log of the platform.
//!
//! Each product embeds `czuk-log` in its binary and supplies a deterministic
//! [`StateMachine`]. `czuk-log` makes every replica of the product apply the
//! same commands, in the same order, exactly once, through crashes, network
//! partitions, membership changes and upgrades. Products depend on this
//! crate's contract, never on a consensus protocol.
//!
//! # Status
//!
//! Early development. This crate defines the contract: the [`StateMachine`]
//! that products implement and the [`Log`] that `czuk-log` provides. It also
//! holds the storage [`format`](mod@format), the deterministic [`replica`] core shared by
//! every implementation, and [`MemoryLog`], a single-process reference
//! implementation without replication, network or disk. The replicated
//! implementation on openraft is in the `czuk-log-raft` crate.
//!
//! # Guarantees
//!
//! Every implementation of [`Log`] must provide:
//!
//! - **G1, durability.** A committed command survives the loss of any set of
//!   replicas that the quorum configuration tolerates (any minority, with
//!   majority quorums).
//! - **G2, total order.** Every replica applies the same commands, in the same
//!   order, exactly once.
//! - **G3, honest acknowledgement.** If [`Log::propose`] succeeds, the command
//!   is committed and applied.
//! - **G4, linearizable reads.** A read never observes a state older than a
//!   command already acknowledged.
//! - **G5, storage integrity.** Corruption of a log entry or snapshot is
//!   detected; corrupted data is never applied or served.
//! - **G6, deterministic upgrades.** All replicas switch state machine versions
//!   at the same log position, and only to a version every member's binary
//!   supports ([`StateMachine::supported_versions`]).
//!
//! # Design
//!
//! - [czuk-log design](https://github.com/ferenczukhq/platform/blob/main/docs/design/czuk-log.md)
//! - [Architecture decision records](https://github.com/ferenczukhq/platform/tree/main/docs/adr)

mod error;
pub mod format;
mod log;
mod memory;
pub mod replica;
mod session;
mod state_machine;
mod status;
mod types;

pub use error::{MembershipError, ProposeError, ReadError, RestoreError};
pub use log::{Committed, Log};
pub use memory::{MemoryLog, MemoryLogBuilder};
pub use session::SessionPolicy;
pub use state_machine::{ApplyContext, StateMachine};
pub use status::{MemberRole, Role, Status};
pub use types::{
    ConsensusTime, Epoch, NodeId, Position, RequestNumber, SessionId, StateMachineVersion,
};
