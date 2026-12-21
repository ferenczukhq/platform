# czuk-log: design

| | |
|---|---|
| **Status** | Accepted design. Implementation has not started. |
| **Date** | 2026-12-15 |
| **Decisions** | [ADR-0004](../adr/0004-products-as-replicated-state-machines.md) to [ADR-0009](../adr/0009-conformance-test-suite.md) |

## 1. Summary

`czuk-log` is the first function of the platform: a replicated, consensus-based log delivered as a library and embedded in the binary of each product. A product supplies a deterministic state machine; `czuk-log` makes sure every replica of that product applies the same commands, in the same order, exactly once, and keeps doing so through crashes, network partitions, membership changes and upgrades.

The products never depend on a consensus protocol. They depend on the `czuk-log` contract. The first implementation of that contract is a facade over [openraft](https://github.com/databendlabs/openraft).

## 2. Context

Every product planned on top of the platform (a double-entry ledger, a reconciliation engine, and others) is, at its core, a **replicated state machine**: what makes it a ledger or a reconciler is its state machine; what keeps it correct and available is an ordered, durable, agreed-upon log of commands underneath.

Building that log once, as a platform function, gives every product the same guarantees and lets each product focus on its own state machine. The approach follows systems such as TigerBeetle, which pairs a consensus log with a ledger state machine inside a single process.

## 3. Goals and non-goals

**Goals**

- A protocol-neutral contract: products are coupled to `czuk-log`, never to Raft or any other protocol.
- Strong guarantees suited to financial workloads: durability by quorum, total order, exactly-once application, linearizable reads.
- Fault isolation between products: each product runs its own cluster.
- Upgrades without downtime and without replica divergence.
- A contract that can be verified independently of the implementation.

**Non-goals (for now)**

- Transport between products, or between clients and products.
- Sharding a product across several logs.
- Transactions spanning more than one product.
- Byzantine fault tolerance (replicas of a cluster run inside a single trust domain).

## 4. Terminology

The contract uses neutral terms. Each consensus protocol maps them to its own vocabulary.

| `czuk-log` | Meaning | Raft (openraft) | VSR | Multi-Paxos |
|---|---|---|---|---|
| **Command** | An opaque instruction proposed by a product | entry payload | request | value |
| **Position** | Monotonic position of a command in the log | log index | op number | slot |
| **Epoch** | The current term of the replica that orders the log | term | view | ballot |
| **Primary** | The replica that orders commands in the current epoch | leader | primary | distinguished proposer |
| **Member** | A replica of the cluster, voter or follower | voter / learner | replica | acceptor / learner |
| **Snapshot** | The complete state at a given position | snapshot | checkpoint | snapshot |
| **ConsensusTime** | A timestamp assigned by the primary before a command is written to the log | (provided by `czuk-log`) | timestamp (in TigerBeetle) | (provided by the application) |

## 5. Architecture

```mermaid
flowchart LR
    C[Client] --> LB[Load balancer]
    LB --> N1
    LB --> N2
    LB --> N3

    subgraph N1[Node 1: product binary]
        SM1[Product state machine] --- F1[czuk-log facade]
        F1 --- OR1[openraft]
        F1 --- ST1[(Versioned storage)]
    end
    subgraph N2[Node 2: product binary]
        SM2[Product state machine] --- F2[czuk-log facade]
        F2 --- OR2[openraft]
        F2 --- ST2[(Versioned storage)]
    end
    subgraph N3[Node 3: product binary]
        SM3[Product state machine] --- F3[czuk-log facade]
        F3 --- OR3[openraft]
        F3 --- ST3[(Versioned storage)]
    end

    F1 <-- "gRPC + mTLS" --> F2
    F2 <-- "gRPC + mTLS" --> F3
    F1 <-- "gRPC + mTLS" --> F3
```

Inside each product binary:

- **Product state machine.** Implemented by the product. Deterministic.
- **czuk-log facade.** The public contract. Owns client sessions, request forwarding, read consistency, `ConsensusTime`, the storage format and the upgrade protocol.
- **openraft.** Consensus: primary election, replication, commit by quorum, membership changes, snapshot transfer.
- **Versioned storage.** Log entries and snapshots, serialized by `czuk-log` with a format version and a checksum on every record.
- **Transport.** gRPC with mutual TLS between replicas, behind an internal trait.

Each product runs its own cluster. A failure, a bad deploy or a compromised credential in one product's cluster does not reach another product's cluster.

## 6. The contract

### 6.1 What the product implements

```rust
// Illustrative only. Names and signatures will be refined during implementation.
trait StateMachine {
    /// Applies a committed command. Must be deterministic: no clock, no randomness,
    /// no I/O. The same inputs in the same order must produce the same state on
    /// every replica.
    fn apply(&mut self, ctx: ApplyContext, command: &[u8]) -> Vec<u8>;

    /// Serializes the full state.
    fn snapshot(&self) -> Vec<u8>;

    /// Rebuilds the state from a snapshot.
    fn restore(&mut self, snapshot: &[u8]);

    /// State machine versions whose rules this binary can apply.
    /// Defaults to version 1 only.
    fn supported_versions(&self) -> RangeInclusive<StateMachineVersion>;
}

struct ApplyContext {
    position: Position,
    consensus_time: ConsensusTime,
    state_machine_version: u32,
}
```

### 6.2 What `czuk-log` provides

| Operation | Behaviour |
|---|---|
| `propose(session, request_number, command)` | Returns only after the command is committed by quorum **and** applied, with the state machine's response. Can be called on any member. |
| `read(query)` | Linearizable read, served by any member. |
| `add_follower(node, address)` | Adds a member that receives the log but does not vote, after checking that it can be reached and speaks the cluster's protocol. |
| `promote(node)` | Turns a follower into a voter, once it has caught up with the log. |
| `remove(node)` | Removes a member; a primary removing itself hands its role over first. |
| `transfer_primary(node)` | Moves the primary role, for maintenance and rolling upgrades. |
| `propose_upgrade(version)` | Records in the log the position at which every replica switches to a new state machine version, once every member's binary supports it. |
| `status()` | Role, epoch, committed position, applied position, members and health, for monitoring. |

Membership changes can be sent to any member, and a change already in force succeeds again without change, so a retry after *unknown outcome* is safe (ADR-0013).

### 6.3 Commands are opaque bytes

`czuk-log` does not know the types of any product. Each product serializes its own commands. Coupling the platform to product types would defeat the purpose of a platform (ADR-0006).

### 6.4 Exactly-once application: client sessions

A network failure can leave a client without knowing whether a command was committed. Retrying could apply it twice; not retrying could lose it. `czuk-log` removes the ambiguity for every product:

- each client registers a **session** and numbers its requests;
- the session table is part of the replicated state, so every replica knows the last request number and the last response of each session;
- a duplicate request is not applied again; the original response is returned.

The session table cannot grow forever. A **session policy** (ADR-0010) removes sessions deterministically, using only the log:

- a session **expires** once more than the idle timeout (default one hour) has passed, in `ConsensusTime`, since its last activity; activity is opening the session or applying a new request in it, while a retry answered with the stored result is not;
- when the table holds the maximum number of sessions (default 10 000), opening a new session **evicts** the least recently active one.

Because both decisions depend only on positions and `ConsensusTime`, every replica removes the same sessions at the same position; all replicas of a cluster must use the same policy. A request in an expired or evicted session fails with *unknown session*. Exactly-once application holds while the session lives: if a session expires between an *unknown outcome* and its retry, whether the command was applied can only be learned from the product's state.

All of these decisions (duplicates, expiry, eviction and ordering) are taken when an entry is applied, from the log alone (ADR-0011). A retry may be written to the log more than once, for example after a failover; it is applied once, and every later copy returns the stored result.

### 6.5 Reads are linearizable only

A read served by any member reflects every command committed before the read started. The member asks the primary for a read index, which the primary confirms with a quorum, waits until it has applied that position, and then serves the read (ADR-0012). Lease-based reads and stale follower reads are deliberately left out of the contract: in a financial system a stale balance is an error, not an optimisation.

### 6.6 Any member accepts requests

Clients can reach any member, usually through a load balancer. When a request needs consensus and the member is not the primary, the member forwards it to the primary over the private network and returns the response; the primary proposes the consensus time and never forwards the request again (ADR-0012). There is no redirect error in the public contract. Forwarding is one more place where an outcome can become unknown; client sessions cover it.

### 6.7 ConsensusTime

The primary proposes a timestamp, read from its clock, with each entry it writes to the log. When the entry is applied, its effective `ConsensusTime` is the later of the proposed time and the last time applied (ADR-0011). The state machine receives it in `ApplyContext` and never reads a clock. Every replica therefore sees the same time for the same command, and `ConsensusTime` is monotonic across epochs even if a new primary's clock is behind.

## 7. Guarantees

| # | Guarantee |
|---|---|
| G1 | **Durability.** A committed command survives the loss of any set of replicas that the quorum configuration tolerates (any minority, with majority quorums). |
| G2 | **Total order.** Every replica applies the same commands, in the same order, exactly once. |
| G3 | **Honest acknowledgement.** If `propose` succeeds, the command is committed and applied. |
| G4 | **Linearizable reads.** A read never observes a state older than a command already acknowledged. |
| G5 | **Storage integrity.** Corruption of a log entry or snapshot is detected; corrupted data is never applied or served. |
| G6 | **Deterministic upgrades.** All replicas switch state machine versions at the same log position. |

G5 is delivered today at the level of detection and fail-stop: a replica that detects corruption stops serving and is rebuilt from healthy replicas. Recovering a corrupted entry while the replica keeps participating in the protocol (protocol-aware recovery, as described by Alagappan et al., USENIX FAST '18) requires changes inside the consensus implementation and is expected to come from upstream improvements to openraft.

## 8. Errors

| Error | Meaning | Client action |
|---|---|---|
| **Rejected** | The command was definitely not committed (for example, the member is shutting down). | Retry. |
| **Unknown outcome** | Timeout or connection loss after the command may have been proposed. | Retry with the same session and request number; exactly-once is preserved while the session lives (section 6.4). |
| **Incompatible version** | A replica or client speaks an unsupported protocol or format version. | Upgrade; never ignore. |

## 9. Storage

- `czuk-log` serializes everything openraft asks it to persist. The on-disk format belongs to `czuk-log`, not to the consensus library.
- Every log entry and every snapshot carries a **format version** and a **checksum**.
- A snapshot is an **envelope** containing: position, membership, last `ConsensusTime`, state machine version, client session table, and the product's opaque state. The envelope is the portable unit across versions and protocols.
- The bytes of entries and snapshots are specified in [czuk-log storage format](czuk-log-storage-format.md) (version 1).

## 10. Transport

- Members talk to each other through one gRPC service (tonic) over HTTP/2 with mutual TLS (rustls), for consensus messages (replication, votes, snapshots) and for requests forwarded to the primary (ADR-0008). The protocol is specified in [czuk-log-replica-protocol.md](czuk-log-replica-protocol.md).
- Standard X.509 certificates, signed by one authority per cluster and compatible with automated rotation and workload identity. A member's certificate names it (`node-<id>.<cluster>`), and both sides of every connection check that name, so that one member cannot speak for another.
- On connection, members exchange protocol and format versions and the cluster name, and refuse incompatible peers. When in doubt, stopping is safer than diverging.
- Log entries and snapshots travel in the storage format, with its checksums; openraft's types are converted to explicit protocol messages, never serialized as they are, so the protocol is versioned independently of openraft.
- The transport is an internal trait and is not part of the public contract. Tests and simulations use an in-process implementation with injected faults; it can be replaced (for example by QUIC or a custom binary protocol) if measurements show a bottleneck.

## 11. Upgrades and migration

**Upgrading a product (frequent).** During a rolling upgrade, replicas running the old and the new binary coexist. If the new binary applied a command differently, replicas would silently diverge. To prevent that:

1. the new binary can apply both the old and the new rules;
2. after all replicas run the new binary, an operator calls `propose_upgrade(N)`. The member asked checks that N is newer than the version in force, that its own binary supports N, and asks every other member which versions its binary supports; if one does not support N, or cannot be asked, the upgrade is rejected with `Rejected`, naming the member (ADR-0014);
3. the upgrade command is committed at position P; every replica applies version N−1 before P and version N from P onwards.

Each binary declares the versions it supports with `StateMachine::supported_versions`. Members check them at three more points: a member that does not support the version in force cannot join (`IncompatibleVersion`); a replica asked to apply an upgrade to a version its binary does not support stops rather than apply later entries with the wrong rules; and a replica refuses a snapshot written under a version it does not support.

**Upgrading openraft (occasional).** The `czuk-log` storage format and transport messages are versioned independently of openraft, so library upgrades that change internal formats are absorbed by the facade.

**Replacing the consensus protocol (rare).** Replicas running different protocols cannot form a quorum, so a replica-by-replica swap is impossible. The planned path is **live migration by replay**: start the new cluster from a snapshot at position P, replay the commands committed after P in the old cluster (commands are opaque bytes with their `ConsensusTime` and session data, applied deterministically), then pause the old primary for a few seconds, let the new cluster catch up, and switch routing. A controlled stop is the fallback.

## 12. Testing

- **Conformance suite.** Tests written against the contract, not against openraft. Any implementation of `czuk-log` must pass them (ADR-0009). They check G1 to G6 under injected faults: network partitions and delays, crashes and restarts, disk corruption, membership changes, mixed-version clusters and migration by replay.
- **Deterministic simulation.** The `czuk-log-sim` crate runs a `czuk-log-raft` cluster on a single-threaded tokio runtime with paused time. Simulated clients send each request to any running member; they open sessions, propose commands, retry them after an unknown outcome and read, while the simulation crashes and restarts members, isolates them, loses and delays messages, lets time pass and gives each member a clock that is off by up to a second. Every choice follows from one `u64` seed. At the end the simulation heals the cluster and checks that every member applied the same history (G2), that no command was applied twice (G3), that no command refused with a definite `Rejected` was applied, that every acknowledged command was applied at the position acknowledged (G1, G3), that every read returned a prefix of the log holding every command acknowledged before it (G4), and that consensus time never decreases. The same seed gives the same run, event for event: elections follow from per-member election timeouts drawn from the seed, network faults from the seed, and openraft runs on tokio with a watch channel that wakes waiting tasks in a fixed order (tokio's own channel wakes them in a random order). Disk corruption stops the member that reads it, by design, so it is covered by targeted tests instead.

## 13. Failure modes

| Failure | Expected behaviour |
|---|---|
| Primary crashes | A new primary is chosen; committed commands are preserved; in-flight requests may return *unknown outcome* and are retried safely. |
| Minority of replicas lost | The cluster keeps committing. |
| Majority of replicas lost | The cluster stops accepting commands (it never accepts commands it cannot make durable). About one election timeout later, the remaining members report `Unavailable` with no primary, and requests are rejected with the reason (no primary known, or a primary that cannot reach a quorum). |
| Network partition | Only the side with a quorum makes progress. |
| Primary cut off from the others | Writes it has not committed return *unknown outcome* and reads are rejected after five seconds; the side with a quorum elects a new primary. |
| Corrupted entry on one replica | The replica detects it, stops serving and is rebuilt from healthy replicas. |
| Incompatible peer | The connection is refused; a member that would be incompatible is refused before it joins. |
| Change of members during failures | A change either takes effect or not; its outcome may be unknown, and repeating it is safe. A follower that cannot catch up is not promoted. |
| Product bug in a new version | Not activated until `propose_upgrade`; until then the old rules apply on every replica. |
| A member runs a binary that does not support the new version | `propose_upgrade` is rejected, naming the member; if the member comes back later on an older binary, it stops rather than diverge. |

## 14. Open questions

1. Resolved: client session expiry and the maximum size of the session table (section 6.4, ADR-0010).
2. Resolved: linearizable reads served by followers use openraft's read index, obtained from the primary (section 6.5, ADR-0012).
3. Resolved: forwarding to the primary, one hop, inside the facade (section 6.6, ADR-0012).
4. openraft's `raft-kv-memstore-dedup` example: study it for the client sessions design.
5. Default quorum configuration (majority or one of openraft's flexible quorum memberships) and the minimum cluster size. The first openraft implementation uses majority quorums with three voters; the default for production clusters remains open.
6. Snapshot frequency and log compaction policy.
7. Metrics and traces exposed by `status()` and by the facade.
8. Request numbers out of sequence (neither the next request of the session nor the last one): the in-memory reference implementation rejects them with `Rejected`. Decide whether the contract requires that, and whether results of earlier requests must be kept.
9. Resolved: `propose_upgrade` with a version that is not newer than the one in force, or that some member's binary does not support, is rejected with `Rejected` (section 11, ADR-0014).

## 15. References

- openraft: <https://github.com/databendlabs/openraft>
- TigerBeetle architecture and safety: <https://docs.tigerbeetle.com/>
- D. Ongaro and J. Ousterhout, *In Search of an Understandable Consensus Algorithm (Raft)*, USENIX ATC 2014.
- B. Liskov and J. Cowling, *Viewstamped Replication Revisited*, MIT, 2012.
- H. Howard, D. Malkhi and A. Spiegelman, *Flexible Paxos: Quorum intersection revisited*, 2016.
- R. Alagappan et al., *Protocol-Aware Recovery for Consensus-Based Storage*, USENIX FAST 2018.
- M. Kleppmann, *Turning the database inside-out*, Strange Loop 2014.
