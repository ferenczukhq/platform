# ADR-0010: Client sessions expire by idle timeout and are evicted when the table is full

- **Status:** Accepted
- **Date:** 2026-12-16

## Context

`czuk-log` gives exactly-once application through client sessions (ADR-0006): the replicated session table keeps, for each session, the last request number and its result, so that a retry after an unknown outcome is answered without applying the command again. Clients come and go, so the table cannot keep every session forever.

Removing a session must be deterministic. If one replica removed a session and another did not, a new request in that session would be applied on one replica and refused on the other, and the replicas would diverge. A decision based on each replica's local clock would allow exactly that.

## Decision

A **session policy** with two parameters governs the session table:

- **Idle timeout** (default one hour). A session expires once more than the idle timeout has passed since its last activity. Time is measured in `ConsensusTime`, the timestamp that the primary assigns to each entry, never with a local clock. Activity is opening the session or applying a new request in it; a retry answered with the stored result is not activity.
- **Maximum number of sessions** (default 10 000). When the table is full, opening a new session evicts the least recently active session; ties go to the oldest session.

Both decisions depend only on the contents of the log, so every replica removes the same sessions at the same position. Every replica of a cluster must use the same policy; recording the policy in the log when the cluster is created is left to the durable implementation.

A request in an expired or evicted session fails with *unknown session*, and the client opens a new session. There is no keep-alive operation: a client that stays idle longer than the timeout, with no retry pending, simply opens a new session.

## Consequences

- The session table has a bound, and its memory use is predictable.
- Exactly-once application holds while the session lives. If a session expires or is evicted between an unknown outcome and its retry, `czuk-log` cannot tell whether the command was applied; the client must learn it from the product's state. Clients should retry promptly, well within the idle timeout.
- Implementations must take consensus time from an injectable clock, so that the conformance suite can test expiry deterministically.

## Alternatives considered

- **Sessions that never expire.** Simple, but the table grows without bound.
- **Only a size limit, without a timeout,** as TigerBeetle does with a small number of clients. Idle sessions would hold slots until evicted, and the right limit depends on the number of clients, which varies by product.
- **A keep-alive operation in the contract.** Lets idle clients keep their sessions, at the cost of a new operation and periodic traffic. It can be added later if a product needs it.
- **Expiry by local clock on each replica.** Replicas would remove sessions at different points and diverge.

The approach follows the client session design in Diego Ongaro's Raft dissertation (section 6.3).
