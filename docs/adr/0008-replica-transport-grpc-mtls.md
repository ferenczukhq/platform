# ADR-0008: gRPC with mutual TLS between replicas

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

openraft leaves the network to the application. The transport between replicas carries log replication, votes, snapshots and, by ADR-0006, requests forwarded to the primary. It must be secure by industry standards, surface failures promptly (consensus depends on timeouts) and be mature in Rust.

## Decision

- Replicas communicate over **gRPC (tonic) on HTTP/2 with mutual TLS (rustls)**, using standard X.509 certificates compatible with automated rotation and workload identity.
- The transport is an **internal trait of `czuk-log`**, outside the public contract, and can be replaced if measurements require it.

## Consequences

- Deadlines, status codes, streaming (for snapshots), tracing and metrics come from a widely used ecosystem.
- HTTP/2 framing adds some overhead compared to a custom binary protocol.

## Alternatives considered

- **ZeroMQ.** Security relies on CurveZMQ rather than TLS and X.509, which does not fit standard certificate management and audit requirements; its abstraction hides connection failures (silent reconnection and queueing), which works against consensus timeouts; the Rust bindings to libzmq bring C++ into the binary and have had no release since November 2022, and the native Rust implementation is still 0.x. Large organisations that started on ZeroMQ for service communication have since migrated to gRPC.
- **QUIC (quinn).** Strong candidate for a later optimisation (TLS 1.3 built in, no head-of-line blocking); less tooling today.
- **Custom binary protocol over TCP with TLS.** Maximum performance, as in TigerBeetle, at the cost of building framing, tooling and observability ourselves.
