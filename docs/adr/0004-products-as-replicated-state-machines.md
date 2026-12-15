# ADR-0004: Products are replicated state machines; czuk-log is the first platform function

- **Status:** Accepted
- **Date:** 2026-12-13

## Context

A ledger and a reconciliation engine differ in what they compute, but both need the same foundation: every replica must apply the same commands in the same order, durably, despite failures. TigerBeetle, for example, combines a consensus log (Viewstamped Replication) with a ledger state machine. What defines each product is its state machine; what they share is a replicated, consensus-based log.

Two ways of providing that log were considered:

1. **Embedded consensus:** a consensus library inside each product binary, each product forming its own cluster.
2. **Shared external log:** a log server (such as Apache Iggy, NATS JetStream or Kafka) consumed by the products.

## Decision

- Each product is a **replicated state machine**.
- The platform provides **`czuk-log`**, a replicated, consensus-based log delivered as a **library embedded in the product binary** (option 1).
- Each product runs **its own cluster**: a failure in one product's cluster does not affect another product.
- Products depend on the `czuk-log` contract, **never on a consensus protocol**. Replacing the protocol must be transparent to products.
- State machines must be **deterministic**: no clock, randomness or I/O while applying a command. Time is provided by the log (see ADR-0006).

The design is described in [`docs/design/czuk-log.md`](../design/czuk-log.md).

## Consequences

- No network hop between the log and the state machine on the critical path.
- Fault isolation between products by construction.
- Every product must follow the determinism discipline, which the `czuk-log` interface enforces as far as possible.

## Alternatives considered

- **Shared external log.** Puts the log on the critical path over the network and makes products share a failure domain unless each has its own log cluster. An external broker remains an option at the edge of a product (command intake, event output), not as its consensus log.
- **Embedding Apache Iggy.** Not possible as a library: only its client SDK and shared types are published as crates; its server and consensus are not.
