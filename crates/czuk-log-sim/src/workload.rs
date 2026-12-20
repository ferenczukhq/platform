//! Clients of the simulated cluster and what they observed.

use czuk_log::{Position, RequestNumber, SessionId};

/// A command of a simulated client: the client's number and a sequence
/// number unique for that client, so every command is unique.
pub(crate) fn command(client: u32, sequence: u64) -> Vec<u8> {
    let mut bytes = client.to_be_bytes().to_vec();
    bytes.extend_from_slice(&sequence.to_be_bytes());
    bytes
}

/// Writes `command` for the trace.
pub(crate) fn describe(command: &[u8]) -> String {
    match (command.get(..4), command.get(4..12)) {
        (Some(client), Some(sequence)) => format!(
            "c{}#{}",
            u32::from_be_bytes(client.try_into().unwrap_or([0; 4])),
            u64::from_be_bytes(sequence.try_into().unwrap_or([0; 8]))
        ),
        _ => format!("{command:?}"),
    }
}

/// A request a client sent and has not seen acknowledged yet.
#[derive(Debug, Clone)]
pub(crate) struct Pending {
    pub(crate) session: SessionId,
    pub(crate) request: RequestNumber,
    pub(crate) command: Vec<u8>,
    /// Whether an earlier attempt ended with an unknown outcome, so the
    /// command may already be committed.
    pub(crate) uncertain: bool,
}

/// A simulated client: one session at a time, one request in flight.
#[derive(Debug)]
pub(crate) struct Client {
    pub(crate) id: u32,
    pub(crate) session: Option<SessionId>,
    pub(crate) next_request: u64,
    pub(crate) next_sequence: u64,
    pub(crate) pending: Option<Pending>,
}

impl Client {
    pub(crate) fn new(id: u32) -> Self {
        Self {
            id,
            session: None,
            next_request: 1,
            next_sequence: 1,
            pending: None,
        }
    }
}

/// A read that succeeded: the commands it returned, and how many
/// acknowledged commands existed when it started.
#[derive(Debug, Clone)]
pub(crate) struct ObservedRead {
    pub(crate) acknowledged_before: usize,
    pub(crate) commands: Vec<Vec<u8>>,
}

/// Everything the clients observed, for the checker.
#[derive(Debug, Default)]
pub(crate) struct Observations {
    /// Commands acknowledged, in order, with the position returned.
    pub(crate) acknowledged: Vec<(Vec<u8>, Position)>,
    /// Commands whose outcome stayed unknown because their session ended.
    pub(crate) abandoned: Vec<Vec<u8>>,
    /// Commands refused with a definite `Rejected`, never retried.
    pub(crate) rejected: Vec<Vec<u8>>,
    pub(crate) reads: Vec<ObservedRead>,
}
