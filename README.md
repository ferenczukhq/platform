# Ferenczuk Platform

[![CI](https://github.com/ferenczukhq/platform/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/ferenczukhq/platform/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)

The foundation layer intended to be shared by
[Volhynia](https://github.com/ferenczukhq/volhynia),
[Galicia](https://github.com/ferenczukhq/galicia) and
[Dnipro](https://github.com/ferenczukhq/dnipro).

## Status

Early development. The repository holds the design of the first platform
function, the contract that products use to embed it, an in-memory reference
implementation of that contract, a replicated implementation on openraft
whose members talk over gRPC with mutual TLS or, for tests, inside one
process, with storage kept in memory, and a deterministic simulation that
checks the guarantees of that implementation under injected faults.

| Crate | Description | Status |
|---|---|---|
| [`czuk-log`](crates/czuk-log) | Replicated, consensus-based log embedded in each product: the contract, the storage format and the in-memory reference implementation | Contract defined; in-memory reference implementation |
| [`czuk-log-raft`](crates/czuk-log-raft) | Implementation of the `czuk-log` contract on openraft | Replication between members over gRPC with mutual TLS, or in one process for tests; every member serves requests; membership changes and primary transfer; coordinated state machine upgrades; no durable storage yet |
| [`czuk-log-conformance`](crates/czuk-log-conformance) | Conformance test suite for implementations of the `czuk-log` contract | Version 0: behaviour without faults, through one member |
| [`czuk-log-sim`](crates/czuk-log-sim) | Deterministic simulation of `czuk-log-raft` clusters under injected faults | Crashes, partitions, lost and delayed messages and clock skew in one process; reproducible from a seed |

## Documentation

- [czuk-log design](docs/design/czuk-log.md)
- [czuk-log replica protocol](docs/design/czuk-log-replica-protocol.md)
- [Architecture decision records](docs/adr/)

## Building

Requires Rust 1.88 or later.

```sh
cargo build
cargo test
cargo run --example kv
cargo run --release -p czuk-log-sim -- --seed 42 --steps 1000
```

The simulation prints a summary and exits with an error if a guarantee is
broken; `--trace` prints every event, and the same seed gives the same run.

Continuous integration checks formatting, Clippy lints, tests, documentation,
the minimum supported Rust version and, with
[cargo-deny](https://github.com/EmbarkStudios/cargo-deny), dependency licenses,
security advisories and sources. See [`deny.toml`](deny.toml) and
[`.github/workflows/ci.yml`](.github/workflows/ci.yml).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
