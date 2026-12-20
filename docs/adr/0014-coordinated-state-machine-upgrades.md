# ADR-0014: Coordinated state machine upgrades

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

ADR-0007 decided that state machine upgrades are coordinated through the log: an operator calls `propose_upgrade(N)` once every replica runs a binary that knows the rules of version N, and every replica switches at the position P of the upgrade. It left open how the log knows that every replica can apply version N. If the operator is wrong, a replica on an old binary would apply the entries after P with the old rules and diverge silently. The design also left open whether an upgrade to a version that is not newer than the one in force must be rejected (design, section 14, question 9).

## Decision

**Each binary declares what it supports.** `StateMachine` gains `supported_versions()`, the versions whose rules the binary can apply. The default is version 1 only, so a product that never upgrades has nothing to declare, and a product that does must say so explicitly.

**The member asked checks before writing.** `propose_upgrade(N)` is rejected with `Rejected` unless:

- N is newer than the version in force;
- the binary of the member asked supports N;
- every other member answers, now, that its binary supports N. Over gRPC the member opens a new connection and shakes hands, and the handshake carries the versions the binary supports; in process it asks the member directly. A member that does not answer counts as one that does not support N, and the reason names it.

Nothing is written when the check fails, so a retry is safe. The check is done by the member that receives the request, as for the probe before a member joins (ADR-0013), and not by the primary after forwarding.

**Joining members must support the version in force.** `add_follower` and `promote` refuse, with `IncompatibleVersion`, a member whose binary does not support the version in force.

**Replicas stop rather than diverge.** The checks above run before the upgrade is written; between the check and the commit, or later, a member can still come back on an older binary, as after a careless rollback. A replica asked to apply an upgrade to a version its binary does not support stops with a storage error instead of applying the entries that follow, and a replica refuses a snapshot written under a version it does not support. The primary still refuses, when it applies the entry, an upgrade that is not newer than the version in force.

**The in-memory reference implementation follows the same rules** for the single member it has.

## Consequences

- An operator can call `propose_upgrade` as soon as the deployment is believed complete: if one member still runs the old binary, the upgrade is refused and names it.
- Upgrading needs every member to be reachable, which an upgrade should wait for anyway.
- Products that use `propose_upgrade` must override `supported_versions`, and must keep the rules of the previous version for at least one release (ADR-0007).
- The handshake of the replica protocol gains two fields, added to `Hello` without changing the protocol version. A peer that does not send them reports `0..=0`, which supports no version: it cannot join, and it blocks upgrades, which is the safe side.

## Alternatives considered

- **Trust the operator.** Simplest, but a single missed replica diverges silently, which the log exists to prevent.
- **Record supported versions in the replicated membership.** Gives the primary a view without asking, but goes stale as soon as a member restarts with another binary; asking at the moment of the upgrade is what matters.
- **Check on the primary after forwarding.** Equivalent in effect, but would make the primary's endpoint call other members during a forwarded request; the member asked already holds the transport.
- **Let replicas that cannot apply the upgrade skip it.** They would apply later entries with the old rules: exactly the divergence to avoid.
