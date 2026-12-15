# ADR-0001: Record architecture decisions

- **Status:** Accepted
- **Date:** 2026-12-12

## Context

The platform is designed through deliberate study of reference systems and explicit trade-offs. Those decisions need to be visible to anyone reading the code, and they need to survive beyond the conversations in which they were made.

## Decision

Architecture decisions are recorded as Architecture Decision Records (ADRs) in `docs/adr/`, one file per decision, numbered sequentially. Each ADR states its context, the decision, its consequences and the alternatives considered. Larger designs are described in `docs/design/` and reference the ADRs they depend on.

An accepted ADR is not edited to change its decision. A new ADR supersedes it, and the old one is marked as superseded.

## Consequences

- The reasoning behind the code is reviewable and versioned with it.
- Changing a decision requires writing down why, which slows down casual reversals on purpose.
