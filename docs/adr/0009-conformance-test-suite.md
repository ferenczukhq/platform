# ADR-0009: A conformance test suite for the czuk-log contract

- **Status:** Accepted
- **Date:** 2026-12-14

## Context

`czuk-log` promises that its implementation can change (a new openraft version, or a different consensus protocol) without affecting products. That promise is only credible if the guarantees can be verified independently of the implementation.

## Decision

`czuk-log` has a **conformance test suite written against the contract**, not against openraft. Every implementation must pass it before release. The suite checks the declared guarantees (durability, total order with exactly-once application, honest acknowledgement, linearizable reads, storage integrity and deterministic upgrades) under injected faults:

- network partitions, delays and message loss;
- crashes and restarts at arbitrary points;
- disk corruption of log entries and snapshots;
- membership changes and primary transfers;
- mixed-version clusters and migration by replay.

Scenarios run under deterministic simulation where possible, so that failures are reproducible.

## Consequences

- Upgrading openraft or replacing the implementation becomes a matter of passing the same suite.
- The suite is a significant part of the work and is built together with the first implementation, not after it.

## Alternatives considered

- **Relying on the consensus library's own tests.** They verify the library, not the guarantees `czuk-log` promises on top of it. This mirrors the conformance tests that Kubernetes requires from container runtime implementations.
