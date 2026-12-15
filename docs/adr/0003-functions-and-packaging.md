# ADR-0003: The platform is organised as functions; packaging is a build decision

- **Status:** Accepted
- **Date:** 2026-12-13

## Context

Kubernetes splits its control plane into specialised components (API server, scheduler, controllers, node agent), each a separate binary. Distributions such as k3s and k0s compile the same components into a single binary when that suits the deployment. Separate processes isolate failures; a single binary simplifies small deployments. Both are valuable, and they are different concerns:

- **module boundaries:** which responsibilities exist and how they are separated in code;
- **packaging:** how many executables and libraries the build produces from those modules.

## Decision

1. The platform is divided into **functions**: the fundamental capabilities that products use to run on top of it.
2. Each function is implemented as an isolated library crate, so that it can be either compiled into a product's binary or packaged as a dedicated `czuk-*` binary.
3. The build definition (the Cargo workspace and its features) composes functions into one, two or N binaries or libraries. Cargo features select which functions are included, in the spirit of the Linux kernel configuration.
4. For a general-purpose platform, running functions in separate processes is the default when fault isolation matters. A single combined binary is a packaging option, not the architecture.
5. A product is a composition of functions plus its own logic. A product engine with a latency-critical path may be monolithic internally.

## Consequences

- Functions need stable, versioned interfaces between them, and the platform needs a compatibility policy between artefacts released together.
- Cargo features are additive and unify when several binaries are built together; each artefact is built with its own build invocation.

## Alternatives considered

- **Single binary with roles selected by configuration.** Simpler, but couples the failure domain of every function.
- **Adopting Dapr as the platform.** Considered and not adopted: the platform needs control over in-process delivery, Rust-native interfaces (the Dapr Rust SDK is in alpha) and finance-specific guarantees. Dapr remains a reference for provider-neutral building blocks.
