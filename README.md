# Ferenczuk Platform

The foundation layer intended to be shared by
[Volhynia](https://github.com/ferenczukhq/volhynia),
[Galicia](https://github.com/ferenczukhq/galicia) and
[Dnipro](https://github.com/ferenczukhq/dnipro).

## Status

Early development. The repository holds the design of the first platform
function, the contract that products use to embed it, and an in-memory
reference implementation of that contract that runs in a single process.
There is no replication yet.

| Crate | Description | Status |
|---|---|---|
| [`czuk-log`](crates/czuk-log) | Replicated, consensus-based log embedded in each product | Contract defined; in-memory reference implementation, no replication yet |
| [`czuk-log-conformance`](crates/czuk-log-conformance) | Conformance test suite for implementations of the `czuk-log` contract | Version 0: behaviour without faults, on a single member |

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
