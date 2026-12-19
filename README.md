# Ferenczuk Platform

The foundation layer intended to be shared by
[Volhynia](https://github.com/ferenczukhq/volhynia),
[Galicia](https://github.com/ferenczukhq/galicia) and
[Dnipro](https://github.com/ferenczukhq/dnipro).

## Status

Early development. The repository holds the design of the first platform
function, the contract that products use to embed it, an in-memory reference
implementation of that contract, and a replicated implementation on openraft
whose replicas run in a single process, with in-memory storage and an
in-process network.

| Crate | Description | Status |
|---|---|---|
| [`czuk-log`](crates/czuk-log) | Replicated, consensus-based log embedded in each product: the contract, the storage format and the in-memory reference implementation | Contract defined; in-memory reference implementation |
| [`czuk-log-raft`](crates/czuk-log-raft) | Implementation of the `czuk-log` contract on openraft | Replication between members of one process; no network transport or durable storage yet |
| [`czuk-log-conformance`](crates/czuk-log-conformance) | Conformance test suite for implementations of the `czuk-log` contract | Version 0: behaviour without faults, through one member |

## Documentation

- [czuk-log design](docs/design/czuk-log.md)
- [Architecture decision records](docs/adr/)

## Building

Requires Rust 1.88 or later.

```sh
cargo build
cargo test
cargo run --example kv
```

Continuous integration checks formatting, Clippy lints, tests, documentation,
the minimum supported Rust version and, with
[cargo-deny](https://github.com/EmbarkStudios/cargo-deny), dependency licenses,
security advisories and sources. See [`deny.toml`](deny.toml) and
[`.github/workflows/ci.yml`](.github/workflows/ci.yml).

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
