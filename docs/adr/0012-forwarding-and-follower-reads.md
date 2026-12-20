# ADR-0012: Forwarding to the primary and reads on any member

- **Status:** Accepted
- **Date:** 2026-12-19

## Context

The contract lets clients send every request to any member (design, section 6.6) and promises linearizable reads on any member (section 6.5). openraft accepts writes only on the leader and reports the leader it knows of; it confirms reads only on the leader, which can hand the result of that confirmation to another member. Forwarding and reads on other members are therefore ours to design inside the facade.

## Decision

**Writes.** A member that is not the primary forwards `open_session`, `propose` and `propose_upgrade` to the primary it knows of, over the replicas' private network, and returns the primary's answer.

- The forwarded request carries the entry to write, without a time. The primary proposes the consensus time from its own clock, as for a request sent to it directly (ADR-0011).
- Forwarding takes one hop. The primary handles the request itself and never forwards it again, so a request cannot loop between members that disagree on who the primary is.
- When no primary is known, when the primary refuses because it is no longer the primary or its leadership is not yet confirmed, or when it cannot be reached at all, nothing was written: the member tries again, with the primary it knows of at that moment, for up to two seconds, and then returns `Rejected`.
- When the forwarded request or its answer is lost on the way, the member cannot know whether the primary wrote the entry, and returns `UnknownOutcome`. A retry with the same session and request number is applied at most once (ADR-0011).

**Reads.** A read on any member follows openraft's read index protocol:

1. the member asks the primary for a read index; the primary confirms with a quorum that it is still the primary and answers with the log ids of its first entry in its epoch and of its committed entry;
2. the member waits until its own state machine has applied both, for up to five seconds;
3. the member answers the query from its own state.

A read that gets no read index (no primary reachable within two seconds, or no quorum confirming the primary within five), or that the member cannot catch up with in time, returns `Rejected`; nothing changed, so it can be repeated. A primary serves its own reads the same way, without the network hop.

Reads use the read index policy, not leader leases: a lease is only safe if the members' clocks drift less than an assumed bound, and the read index needs no assumption about clocks.

## Consequences

- Clients and load balancers need not know which member is the primary; there is no redirect error in the contract.
- Read load is spread over every member; each read still costs the primary one quorum round trip to confirm its leadership.
- A member that falls behind serves reads later, never staler.
- Forwarding adds one place where a write's outcome becomes unknown; client sessions make the retry safe.
- Forwarded requests and read indexes travel in the replica protocol (ADR-0008), as `ForwardWrite` and `ReadIndex` calls ([czuk-log-replica-protocol.md](../design/czuk-log-replica-protocol.md)), or inside one process in tests.

## Alternatives considered

- **Return a redirect to the client.** Simpler for the facade, but every client would need to know the members and follow redirects, and the contract would expose the primary.
- **Forward reads to the primary and return its answer.** No catching up on the member, but every read would load the primary.
- **Leader lease reads.** No quorum round trip per read, but correct only while clocks stay within a bound that the cluster cannot check.
