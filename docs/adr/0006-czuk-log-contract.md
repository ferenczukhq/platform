# ADR-0006: The czuk-log contract

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

The contract is the only part of `czuk-log` that products see. It must be protocol-neutral and give financial workloads the guarantees they need. The full contract is described in [`docs/design/czuk-log.md`](../design/czuk-log.md).

## Decision

1. **Neutral vocabulary.** Command, Position, Epoch, Primary, Member, Snapshot and ConsensusTime. No protocol-specific terms in the public interface.
2. **Commands are opaque bytes.** Coupling the platform to product types would remove the generality that makes it a platform.
3. **Exactly-once application inside `czuk-log`,** through client sessions: each client numbers its requests, the session table is replicated, and duplicates return the original response instead of being applied again.
4. **Linearizable reads only.** A read served by any member reflects every command acknowledged before it. Lease-based and stale reads are not offered.
5. **Any member accepts requests.** A member that is not the primary forwards requests needing consensus to the primary over the private network and returns the response. There is no redirect error in the public contract.
6. **ConsensusTime is part of the contract.** The primary timestamps each command before it is written to the log; state machines never read a clock.
7. **Declared guarantees:** durability by quorum, total order with exactly-once application, honest acknowledgement, linearizable reads, storage integrity (detection and fail-stop) and deterministic upgrades.
8. **Errors:** *rejected* (safe to retry), *unknown outcome* (retry with the same session and request number) and *incompatible version*.

## Consequences

- Every product gets exactly-once semantics without implementing its own deduplication.
- Request forwarding and follower reads must be built in the facade on top of what openraft provides.
- The session table needs an expiry policy and a size limit (open question).

## Alternatives considered

- **Typed commands (generics).** More compile-time safety, but couples the platform to product types.
- **Deduplication in each product.** Duplicated effort and inconsistent guarantees across products.
- **Exposing lease or stale reads.** Faster, but can return outdated data; unacceptable for balances.
- **Client-side redirect to the primary.** Simpler facade, but pushes protocol knowledge to every client.
