//! `czuk-log` is the replicated, consensus-based log of the platform.
//!
//! Each product embeds `czuk-log` in its binary and supplies a deterministic
//! state machine. `czuk-log` makes every replica of the product apply the same
//! commands, in the same order, exactly once, through crashes, network
//! partitions, membership changes and upgrades. Products depend on this
//! crate's contract, never on a consensus protocol.
//!
//! # Status
//!
//! Early development. The contract is not implemented yet: this crate
//! currently contains no functionality.
//!
//! # Design
//!
//! - [czuk-log design](https://github.com/ferenczukhq/platform/blob/main/docs/design/czuk-log.md)
//! - [Architecture decision records](https://github.com/ferenczukhq/platform/tree/main/docs/adr)
