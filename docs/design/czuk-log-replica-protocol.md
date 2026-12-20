# czuk-log replica protocol, version 1

- **Status:** Implemented in `czuk-log-raft` (`czuk_log_raft::grpc`)
- **Definition:** [`crates/czuk-log-raft/proto/czuk_log/v1/replica.proto`](../../crates/czuk-log-raft/proto/czuk_log/v1/replica.proto)
- **Decisions:** ADR-0008 (gRPC with mutual TLS), ADR-0012 (forwarding and reads on any member), ADR-0013 (membership changes)

The members of a `czuk-log` cluster talk to each other through one gRPC service, `czuk_log.v1.Replica`, over HTTP/2 with mutual TLS. It carries openraft's messages (replication, elections, snapshots) and the client requests that members forward to the primary. Clients of the product never use it.

The protocol is versioned independently of openraft (ADR-0007): its messages name every field, and openraft types are converted to and from them, never serialized as they are. Log entries and snapshots travel in the storage format v1 ([czuk-log-storage-format.md](czuk-log-storage-format.md)), with its checksums.

## Identity and TLS

- Every member of a cluster trusts one certificate authority, and presents a certificate signed by it.
- A member's certificate names it with a DNS subject alternative name `node-<id>.<cluster>`, for example `node-2.ledger-eu`.
- The client of a connection to member `n` accepts only a server certificate that names `node-n.<cluster>`.
- The server requires a client certificate signed by the authority, and accepts a call only if that certificate names the node given in the call's `czuk-node` metadata. A member cannot speak for another.
- TLS is provided by rustls with the `ring` cryptography provider.

## Metadata

Every call carries three metadata entries:

| Key | Value |
|---|---|
| `czuk-protocol` | protocol version, `1` |
| `czuk-cluster` | cluster name |
| `czuk-node` | id of the calling member |

The server refuses a call whose protocol version or cluster differs from its own with `FAILED_PRECONDITION`, and a call whose certificate does not name `czuk-node` with `PERMISSION_DENIED`.

## Handshake

When a member opens a connection to another, before any other call, it sends `Handshake` with a `Hello`:

| Field | Meaning |
|---|---|
| `protocol_version` | `1` |
| `format_version` | storage format version, `1` |
| `cluster` | cluster name |
| `node` | id of the calling member |
| `min_state_machine_version`, `max_state_machine_version` | state machine versions the member's binary supports, inclusive (ADR-0014) |

The server checks every field against its own (and `node` against the metadata), except the state machine versions, which only need `min` ≤ `max`, and answers with its own `Hello`, or `FAILED_PRECONDITION`. The client checks the answer too, including that it comes from the member it meant to reach. If either side finds a difference, the connection is not used: the peer is treated as unreachable, and no consensus message is exchanged with it. When in doubt, stopping is safer than diverging.

A connection is dropped after any failed call; the next call opens a new one and shakes hands again.

## Calls

| Call | Request | Response | Used by |
|---|---|---|---|
| `Handshake` | `Hello` | `Hello` | every new connection |
| `AppendEntries` | vote, previous log id, entries as CZLE frames, leader commit | accepted (last log id), conflict (log id and optional hint) or higher vote | openraft replication |
| `Vote` | vote, last log id, optional leadership transfer | vote, granted, last log id | openraft elections |
| `InstallSnapshot` | stream: metadata first (vote, last log id, membership), then the CZLS envelope in chunks of up to 1 MiB | vote | openraft snapshot transfer |
| `ForwardWrite` | one CZLE frame with zero position, epoch and consensus time | outcome, `not_primary`, `unknown_outcome` or `rejected` | writes sent to a member that is not the primary |
| `ReadIndex` | empty | read index (primary, its first entry of the epoch, its committed entry), `not_primary` or `rejected` | linearizable reads on any member |
| `TransferLeader` | the primary's vote, the target, the primary's last log id | accepted, vote changed or log not flushed | openraft leadership transfer |
| `ForwardMembership` | one change: add follower (node, address), promote, remove or transfer primary | `done`, `not_primary`, `rejected`, `unknown_outcome` or `incompatible_version` | membership changes sent to a member that is not the primary (ADR-0013) |

A log id is an epoch (openraft's term) and a position (openraft's index). A vote is a term, the node voted for and whether a quorum granted it. A membership is a list of voter sets (one, or two during a joint change) and the address of every member.

`ForwardWrite` accepts only the entries a client can request: open a session, a command, an upgrade. The primary proposes the consensus time from its own clock (ADR-0011, ADR-0012).

## Errors

| Status | Meaning for the sender |
|---|---|
| `FAILED_PRECONDITION`, `PERMISSION_DENIED`, `UNAUTHENTICATED`, `INVALID_ARGUMENT` | The receiver refused the call before handling it: nothing happened. |
| Any other status, or no answer | The receiver may have handled the call. A forwarded write returns `UnknownOutcome` to the client; a client retry with the same session and request number is applied at most once. |

A member that cannot connect at all (refused connection, TLS failure, failed handshake) treats the call as not delivered.

Before a new member joins, the member asked to add it opens a connection to it and completes the handshake; a failed handshake, or a member whose binary does not support the state machine version in force, refuses the change with `IncompatibleVersion` (ADR-0013, ADR-0014).

Before an upgrade is written, the member asked opens a new connection to every other member and completes the handshake, to learn which state machine versions the binary each one runs now supports (ADR-0014).

## Timeouts

- openraft's calls use the time limit openraft gives each of them.
- Forwarded writes and read index requests may take up to 10 seconds, longer than the primary's own 5-second limit for reaching a quorum, so that the primary answers first.
- Opening a connection may take up to 1 second.

## Compatibility

Any change to the messages that a member of version 1 cannot read raises the protocol version. Members with different protocol versions refuse each other; mixed-version clusters during upgrades are the subject of ADR-0007 and are not supported yet.
