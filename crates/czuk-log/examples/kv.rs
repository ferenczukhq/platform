//! A key-value store built on `czuk-log`.
//!
//! The store is a deterministic [`StateMachine`] over a [`BTreeMap`]. It runs
//! here on [`MemoryLog`], the single-process reference implementation of the
//! contract; the same state machine would run unchanged on a replicated log.
//!
//! Run it with `cargo run --example kv`.
//!
//! # Encoding
//!
//! Commands, queries, responses and snapshots are bytes. Each variable-length
//! field is a 4-byte big-endian length followed by the field's bytes.
//!
//! | Message | Encoding |
//! |---|---|
//! | `Put` command | `1`, key field, value field |
//! | `Delete` command | `2`, key field |
//! | `Get` query | key field |
//! | Response: no value | `0` |
//! | Response: value | `1`, value field |
//! | Response: invalid request | `2` |
//! | Snapshot | key field and value field for each entry, in key order |
//!
//! `Put` and `Delete` respond with the previous value of the key; `Get`
//! responds with the current value.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::ops::RangeInclusive;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use czuk_log::{
    ApplyContext, Log, MemoryLog, RequestNumber, RestoreError, SessionId, StateMachine,
    StateMachineVersion,
};

const PUT: u8 = 1;
const DELETE: u8 = 2;

/// A command of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Command {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl Command {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Put { key, value } => {
                out.push(PUT);
                put_field(&mut out, key);
                put_field(&mut out, value);
            }
            Self::Delete { key } => {
                out.push(DELETE);
                put_field(&mut out, key);
            }
        }
        out
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (&tag, rest) = bytes.split_first()?;
        let mut reader = Reader(rest);
        let command = match tag {
            PUT => Self::Put {
                key: reader.field()?.to_vec(),
                value: reader.field()?.to_vec(),
            },
            DELETE => Self::Delete {
                key: reader.field()?.to_vec(),
            },
            _ => return None,
        };
        reader.is_empty().then_some(command)
    }
}

/// A response of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Response {
    NoValue,
    Value(Vec<u8>),
    Invalid,
}

impl Response {
    fn from_option(value: Option<Vec<u8>>) -> Self {
        value.map_or(Self::NoValue, Self::Value)
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Self::NoValue => vec![0],
            Self::Value(value) => {
                let mut out = vec![1];
                put_field(&mut out, value);
                out
            }
            Self::Invalid => vec![2],
        }
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (&tag, rest) = bytes.split_first()?;
        let mut reader = Reader(rest);
        let response = match tag {
            0 => Self::NoValue,
            1 => Self::Value(reader.field()?.to_vec()),
            2 => Self::Invalid,
            _ => return None,
        };
        reader.is_empty().then_some(response)
    }
}

impl fmt::Display for Response {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoValue => f.write_str("no value"),
            Self::Value(value) => write!(f, "{:?}", String::from_utf8_lossy(value)),
            Self::Invalid => f.write_str("invalid request"),
        }
    }
}

/// The key-value state machine.
#[derive(Debug, Default, PartialEq, Eq)]
struct Kv {
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl StateMachine for Kv {
    fn apply(&mut self, _ctx: &ApplyContext, command: &[u8]) -> Vec<u8> {
        let response = match Command::decode(command) {
            Some(Command::Put { key, value }) => {
                Response::from_option(self.entries.insert(key, value))
            }
            Some(Command::Delete { key }) => Response::from_option(self.entries.remove(&key)),
            // A request the store cannot understand is refused in the
            // response; applying never fails.
            None => Response::Invalid,
        };
        response.encode()
    }

    fn query(&self, query: &[u8]) -> Vec<u8> {
        let mut reader = Reader(query);
        let response = match reader.field() {
            Some(key) if reader.is_empty() => Response::from_option(self.entries.get(key).cloned()),
            _ => Response::Invalid,
        };
        response.encode()
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (key, value) in &self.entries {
            put_field(&mut out, key);
            put_field(&mut out, value);
        }
        out
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), RestoreError> {
        let mut entries = BTreeMap::new();
        let mut reader = Reader(snapshot);
        while !reader.is_empty() {
            let key = reader
                .field()
                .ok_or_else(|| RestoreError::new("truncated key"))?;
            let value = reader
                .field()
                .ok_or_else(|| RestoreError::new("truncated value"))?;
            entries.insert(key.to_vec(), value.to_vec());
        }
        self.entries = entries;
        Ok(())
    }

    /// This binary knows only the rules of version 1. A release that changes
    /// the rules extends the range, and the cluster switches with
    /// `propose_upgrade` once every member runs that release.
    fn supported_versions(&self) -> RangeInclusive<StateMachineVersion> {
        StateMachineVersion::new(1)..=StateMachineVersion::new(1)
    }
}

/// Appends a length-prefixed field.
fn put_field(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).expect("fields are shorter than 4 GiB");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Reads length-prefixed fields from a byte slice.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn field(&mut self) -> Option<&'a [u8]> {
        let (len, rest) = self.0.split_first_chunk::<4>()?;
        let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
        if rest.len() < len {
            return None;
        }
        let (field, rest) = rest.split_at(len);
        self.0 = rest;
        Some(field)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Encodes a `Get` query.
fn get(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    put_field(&mut out, key);
    out
}

/// Polls a future once. `MemoryLog` futures are always ready, so no async
/// runtime is needed.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("MemoryLog futures are always ready"),
    }
}

/// A client that numbers its requests within one session.
struct Client<'a, L> {
    log: &'a L,
    session: SessionId,
    last_request: u64,
}

impl<'a, L: Log> Client<'a, L> {
    fn open(log: &'a L) -> Result<Self, Box<dyn Error>> {
        let session = block_on(log.open_session())?;
        Ok(Self {
            log,
            session,
            last_request: 0,
        })
    }

    /// Sends a new request and returns its request number with the response.
    fn send(&mut self, command: &Command) -> Result<(RequestNumber, Response), Box<dyn Error>> {
        self.last_request += 1;
        let request = RequestNumber::new(self.last_request);
        Ok((request, self.retry(request, command)?))
    }

    /// Sends a request again, as after an unknown outcome.
    fn retry(&self, request: RequestNumber, command: &Command) -> Result<Response, Box<dyn Error>> {
        let committed = block_on(self.log.propose(self.session, request, command.encode()))?;
        Ok(Response::decode(&committed.response).ok_or("malformed response")?)
    }

    fn get(&self, key: &[u8]) -> Result<Response, Box<dyn Error>> {
        let answer = block_on(self.log.read(get(key)))?;
        Ok(Response::decode(&answer).ok_or("malformed response")?)
    }
}

/// Runs the demonstration and returns the lines it prints.
fn run() -> Result<Vec<String>, Box<dyn Error>> {
    let log = MemoryLog::new(Kv::default());
    let mut client = Client::open(&log)?;
    let mut lines = Vec::new();

    let put = Command::Put {
        key: b"EUR".to_vec(),
        value: b"1.0412".to_vec(),
    };
    let (request, response) = client.send(&put)?;
    lines.push(format!("put EUR=1.0412 -> {response}"));

    let retried = client.retry(request, &put)?;
    lines.push(format!(
        "retry of request {request} -> {retried} (applied once)"
    ));

    let (_, response) = client.send(&Command::Put {
        key: b"EUR".to_vec(),
        value: b"1.0398".to_vec(),
    })?;
    lines.push(format!("put EUR=1.0398 -> {response}"));

    lines.push(format!("get EUR -> {}", client.get(b"EUR")?));

    let (_, response) = client.send(&Command::Delete {
        key: b"EUR".to_vec(),
    })?;
    lines.push(format!("delete EUR -> {response}"));

    lines.push(format!("get EUR -> {}", client.get(b"EUR")?));

    let status = log.status();
    lines.push(format!(
        "committed {}, applied {}, role {:?}",
        status.committed, status.applied, status.role
    ));
    Ok(lines)
}

fn main() -> Result<(), Box<dyn Error>> {
    for line in run()? {
        println!("{line}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use czuk_log::{ConsensusTime, Position, StateMachineVersion};

    use super::*;

    fn ctx() -> ApplyContext {
        ApplyContext::new(
            Position::new(1),
            ConsensusTime::from_unix_nanos(0),
            StateMachineVersion::new(1),
        )
    }

    #[test]
    fn commands_and_responses_round_trip() {
        let commands = [
            Command::Put {
                key: b"k".to_vec(),
                value: Vec::new(),
            },
            Command::Delete { key: Vec::new() },
        ];
        for command in commands {
            assert_eq!(Command::decode(&command.encode()), Some(command));
        }
        let responses = [
            Response::NoValue,
            Response::Value(b"v".to_vec()),
            Response::Invalid,
        ];
        for response in responses {
            assert_eq!(Response::decode(&response.encode()), Some(response));
        }
    }

    #[test]
    fn invalid_requests_are_refused_in_the_response() {
        let mut kv = Kv::default();
        let mut trailing = Command::Delete { key: b"k".to_vec() }.encode();
        trailing.push(0);
        for command in [&[][..], &[9], &[PUT, 0, 0], &trailing] {
            assert_eq!(kv.apply(&ctx(), command), Response::Invalid.encode());
        }
        assert_eq!(kv.query(&[0, 0, 0, 5, 1]), Response::Invalid.encode());
        assert_eq!(kv, Kv::default());
    }

    #[test]
    fn snapshot_restores_the_same_state() {
        let mut kv = Kv::default();
        for key in [&b"b"[..], b"a", b"c"] {
            let put = Command::Put {
                key: key.to_vec(),
                value: key.repeat(3),
            };
            kv.apply(&ctx(), &put.encode());
        }
        let mut restored = Kv::default();
        restored.restore(&kv.snapshot()).unwrap();
        assert_eq!(restored, kv);
    }

    #[test]
    fn corrupted_snapshot_is_rejected() {
        let mut kv = Kv::default();
        kv.apply(
            &ctx(),
            &Command::Put {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }
            .encode(),
        );
        let snapshot = kv.snapshot();
        let mut restored = Kv::default();
        assert!(restored.restore(&snapshot[..snapshot.len() - 1]).is_err());
        assert_eq!(restored, Kv::default());
    }

    #[test]
    fn demonstration_runs() {
        let lines = run().unwrap();
        assert_eq!(
            lines,
            [
                "put EUR=1.0412 -> no value",
                "retry of request 1 -> no value (applied once)",
                "put EUR=1.0398 -> \"1.0412\"",
                "get EUR -> \"1.0398\"",
                "delete EUR -> \"1.0398\"",
                "get EUR -> no value",
                "committed 4, applied 4, role Primary",
            ]
        );
    }
}
