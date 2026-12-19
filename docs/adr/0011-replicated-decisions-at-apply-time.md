# ADR-0011: Replicated decisions are made at apply time

- **Status:** Accepted
- **Date:** 2026-12-19

## Context

`czuk-log` promises that every replica applies the same commands in the same order, exactly once (G2), with a consensus time that never decreases, client sessions that expire deterministically (ADR-0010) and upgrades that take effect at one position (G6).

With a single member, these decisions can be taken before an entry is written: the in-memory log answers a retry from its session table, assigns consensus time from its own clock and refuses an upgrade that is not newer, all before appending anything. With replicas, that no longer works:

- a client that retries after an unknown outcome can get the same request written to the log twice, by the same primary or by a new one after a failover;
- a new primary's clock can be behind the time of entries its predecessor wrote;
- whether a session has expired depends on when the entry that uses it is applied, not on when it was proposed.

A decision taken by the primary before writing would be taken by whichever node happened to be primary, with its own clock and its own view of the session table, and replicas could disagree.

## Decision

Every replicated decision is taken **when a committed entry is applied**, from the contents of the log alone, by code shared by every implementation (`czuk_log::replica`):

- The primary only **proposes** a consensus time, read from its clock, and writes it in the entry. The **effective consensus time** of an entry is the later of the proposed time and the last effective time applied. It never decreases, whatever the clocks of successive primaries.
- **Session expiry and eviction** happen at the effective time of the entry being applied.
- A request whose session and request number were **already applied** is not applied again: applying its entry returns the stored result. A retry therefore takes a new position in the log but has no effect on the product.
- **Unknown sessions**, **out-of-order requests** and **upgrades that are not newer** are refused when their entry is applied.
- Blank entries (written by a new primary) and membership entries only advance the applied position.

Implementations may still answer early, without writing, when they can prove the outcome locally, as the single-member in-memory log does; the outcome must be the one that applying the entry would have produced.

The openraft implementation identifies entries with openraft's standard leader id (one leader per term), so an entry's log id is exactly its epoch and position in the `czuk-log` storage format.

## Consequences

- Replicas cannot diverge on time, sessions or upgrades: they compute them from the same entries in the same order.
- A retry after an unknown outcome is safe on any primary, before or after a failover.
- Retried and refused requests occupy positions in the log. Positions remain strictly increasing, but they are not contiguous from the product's point of view.
- The primary's clock only bounds consensus time from below; a primary with a clock far ahead pushes consensus time forward for everyone.

## Alternatives considered

- **Decide at the primary before writing.** Simpler and saves log positions, but decisions would depend on which node is primary and on its clock; a retry after a failover could be applied twice.
- **Let the primary assign the final consensus time.** Correct only if a new primary's clock is never behind its predecessor's, which no deployment can guarantee.
