# ADR-0007: Versioned storage, coordinated upgrades and migration by replay

- **Status:** Accepted
- **Date:** 2026-12-15

## Context

Three kinds of change will happen over the life of a product, from most to least frequent:

1. a new version of the product's state machine;
2. a new version of openraft, possibly with different internal formats;
3. a different consensus protocol.

Replicas running different protocols cannot form a quorum, and replicas applying the same command with different rules silently diverge.

## Decision

1. **`czuk-log` owns its on-disk format.** It serializes everything the consensus library persists, with a format version and a checksum on every log entry and snapshot.
2. **Snapshots are envelopes** containing position, membership, last ConsensusTime, state machine version, client session table and the product's opaque state. The envelope is the portable unit across versions and protocols.
3. **State machine upgrades are coordinated through the log.** New binaries can apply both the old and the new rules. An operator calls `propose_upgrade(N)`; the upgrade command is committed at position P, and every replica switches to version N exactly at P.
4. **Protocol replacement by live migration through replay.** The new cluster starts from a snapshot at P and replays the commands committed after P in the old cluster; cut-over requires a pause of seconds. A controlled stop is the fallback.
5. **Version handshake between replicas.** Replicas exchange protocol and format versions when connecting and refuse incompatible peers.
6. **Upgrade tests** are part of the conformance suite: mixed-version clusters and migration by replay.

## Consequences

- Products can be upgraded at any time, with rolling deployments, without replica divergence and without downtime.
- Product binaries must keep the previous state machine rules for at least one version.
- Replacing the consensus protocol is possible without changing product code, because the command history (opaque bytes with ConsensusTime and session data, applied deterministically) is portable.

## Alternatives considered

- **Relying on the consensus library's own storage format.** Simpler, but couples upgrades and protocol replacement to library internals.
- **Rolling replica-by-replica protocol swap.** Impossible: replicas with different protocols cannot form a quorum.
