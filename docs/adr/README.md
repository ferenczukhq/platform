# Architecture Decision Records

| ADR | Title | Status |
|---|---|---|
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions | Accepted |
| [0002](0002-single-platform-monorepo.md) | A single monorepo for the platform | Accepted |
| [0003](0003-functions-and-packaging.md) | The platform is organised as functions; packaging is a build decision | Accepted |
| [0004](0004-products-as-replicated-state-machines.md) | Products are replicated state machines; czuk-log is the first platform function | Accepted |
| [0005](0005-openraft-behind-a-facade.md) | openraft as the consensus implementation, behind a facade | Accepted |
| [0006](0006-czuk-log-contract.md) | The czuk-log contract | Accepted |
| [0007](0007-versioning-upgrades-and-migration.md) | Versioned storage, coordinated upgrades and migration by replay | Accepted |
| [0008](0008-replica-transport-grpc-mtls.md) | gRPC with mutual TLS between replicas | Accepted |
| [0009](0009-conformance-test-suite.md) | A conformance test suite for the czuk-log contract | Accepted |
| [0010](0010-client-session-expiry.md) | Client sessions expire by idle timeout and are evicted when the table is full | Accepted |
| [0011](0011-replicated-decisions-at-apply-time.md) | Replicated decisions are made at apply time | Accepted |
| [0012](0012-forwarding-and-follower-reads.md) | Forwarding to the primary and reads on any member | Accepted |
| [0013](0013-membership-changes.md) | Membership changes | Accepted |
| [0014](0014-coordinated-state-machine-upgrades.md) | Coordinated state machine upgrades | Accepted |

Designs: [czuk-log](../design/czuk-log.md).
