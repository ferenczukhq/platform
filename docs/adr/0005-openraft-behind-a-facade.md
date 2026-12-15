# ADR-0005: openraft as the consensus implementation, behind a facade

- **Status:** Accepted
- **Date:** 2026-12-14

## Context

`czuk-log` needs a mature consensus implementation in Rust. Three libraries were evaluated in December 2026:

| | openraft | raft-rs (TiKV) | OmniPaxos |
|---|---|---|---|
| Latest release | 0.10.2 (2026-11-30) | 0.7.0 (2023-03) | 0.2.4 (2026-10) |
| Activity, last 12 months | very high, many contributors | low | low, one active maintainer |
| Abstraction | asynchronous framework (storage, network and state machine traits) | algorithm core only, synchronous | replicated log as a library |
| Membership changes, leader transfer | yes | yes | yes |
| Linearizable reads | yes | yes | to be verified |
| Flexible quorums | yes, since 0.10.0 (`openraft-membership`: threshold, weighted, hierarchical, grid, explicit) | no | yes |
| Deterministic simulation | yes | no | Maelstrom tests |
| License | MIT or Apache 2.0 | Apache 2.0 | Apache 2.0 |

None of them implements protocol-aware recovery from storage corruption.

## Decision

- **openraft** is the consensus implementation of `czuk-log`.
- `czuk-log` is a **facade**: products never see openraft types.
- `czuk-log` starts with openraft as it is today. Stronger storage-fault recovery is expected to come from upstream improvements to openraft, adopted by upgrading.

## Consequences

- openraft's API is still 0.x and changes between versions; the facade absorbs those changes.
- openraft's flexible quorums are recent; their use will be validated by the conformance suite (ADR-0009) before being enabled.

## Alternatives considered

- **raft-rs.** Proven in production in TiKV, but no release since March 2023 and much more to build around it.
- **OmniPaxos.** Closest in design (a replicated log as a library, flexible quorums), but a gap of nearly three years between releases 0.2.2 and 0.2.3 and a single active maintainer over the last year.
