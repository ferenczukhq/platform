# ADR-0002: A single monorepo for the platform

- **Status:** Accepted
- **Date:** 2026-12-12

## Context

The platform is the foundation shared by every product (Volhynia, Galicia and Dnipro). It is made of several functions that are versioned and released together, and whose compatibility must be guaranteed as a whole.

## Decision

All platform code lives in a single repository, `ferenczukhq/platform`, organised as a Cargo workspace. The product specification repositories (`volhynia`, `galicia`, `dnipro`) stay separate.

Binaries and crates use the `czuk` / `czuk-` prefix, in the same way Kubernetes uses `kube` / `kube-`. The command-line tool is `czukctl`.

## Consequences

- One pipeline, one version history and one place to check cross-function compatibility.
- Products depend on released platform crates rather than on the platform source tree.

## Alternatives considered

- **One repository per function.** Rejected for now: it multiplies pipelines and makes compatibility between functions harder to guarantee.
- **Platform code inside a product repository.** Rejected: it would suggest the platform belongs to one product.
