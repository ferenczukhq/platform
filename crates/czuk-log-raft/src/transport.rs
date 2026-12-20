//! How a member reaches the primary for a client request (ADR-0008): in
//! process for tests and simulations, or over gRPC.

use std::future::Future;
use std::pin::Pin;

use czuk_log::format::EntryKind;
use czuk_log::replica::Outcome;
use czuk_log::{ProposeError, ReadError};

use crate::primary::{Attempt, ReadIndex};

/// Why a message got no answer.
#[derive(Debug)]
pub(crate) enum Undelivered {
    /// The receiver could not be reached at all (isolated, down, or it
    /// refused the connection): the message definitely did not arrive.
    Refused(String),
    /// The message or its answer was lost on the way: the receiver may or
    /// may not have handled it.
    Lost(String),
}

impl std::fmt::Display for Undelivered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(reason) | Self::Lost(reason) => f.write_str(reason),
        }
    }
}

/// The answer to a message, or why none came.
pub(crate) type Reply<T> = Pin<Box<dyn Future<Output = Result<T, Undelivered>> + Send>>;

/// Carries client requests from one member to the primary. openraft's own
/// messages travel through the network factory of the same implementation.
pub(crate) trait Transport: Send + Sync + 'static {
    /// Asks `target` to write `kind` as primary.
    fn forward_write(
        &self,
        source: u64,
        target: u64,
        kind: EntryKind,
    ) -> Reply<Result<Outcome, Attempt<ProposeError>>>;

    /// Asks `target` for a read index as primary.
    fn read_index(&self, source: u64, target: u64) -> Reply<Result<ReadIndex, Attempt<ReadError>>>;
}
