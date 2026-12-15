# Ferenczuk Platform

The foundation layer intended to be shared by
[Volhynia](https://github.com/ferenczukhq/volhynia),
[Galicia](https://github.com/ferenczukhq/galicia) and
[Dnipro](https://github.com/ferenczukhq/dnipro).

## Status

Early development. The repository holds the design of the first platform
function and the Rust workspace where it will be implemented. There is no
functionality yet.

| Crate | Description | Status |
|---|---|---|
| [`czuk-log`](crates/czuk-log) | Replicated, consensus-based log embedded in each product | Design accepted; implementation not started |

## Documentation

- [czuk-log design](docs/design/czuk-log.md)
- [Architecture decision records](docs/adr/)

## Building

Requires Rust 1.88 or later.

```sh
cargo build
cargo test
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
