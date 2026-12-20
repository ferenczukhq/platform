# ADR-0013: Membership changes

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

The contract offers `add_follower`, `promote`, `remove` and `transfer_primary` (design, section 6.2), each of which can fail with `Rejected`, `UnknownOutcome` or `IncompatibleVersion`. openraft provides the mechanisms: learners, joint consensus for voter changes, and leadership transfer. How the facade uses them decides whether operators can retry safely, whether a change can leave the cluster weaker than before, and whether a member that cannot work with the others can join.

## Decision

**Mapping.** `add_follower` adds an openraft learner, with its address in the replicated membership. `promote` adds a learner to the voters, `remove` removes a voter (or a follower) entirely, and `transfer_primary` triggers openraft's leadership transfer. Each operation returns once the new membership is committed, or once the target is the primary.

**Retries are safe.** A change already in force succeeds without writing anything: adding a follower that is already a follower at the same address, promoting a voter, removing a node that is not a member, transferring the primary role to the primary. After `UnknownOutcome`, a client repeats the same operation; it can also check `Status::members`.

**Changes never leave the cluster weaker.**

- `promote` waits, for up to five seconds, until the follower holds every entry the primary holds, and is rejected otherwise: a voter that is far behind would count towards the quorum without being able to help form it.
- A change that would leave no voter is rejected.
- A change is rejected while another one is in progress.
- To remove itself, the primary first hands its role to the voter that holds the most of the log; the new primary then makes the change. The cluster does not wait for an election.

**Members check each other before joining.** Before `add_follower` writes anything, the member that receives the request connects to the new member and completes the handshake of the replica protocol. A member with another protocol or format version, or of another cluster, is refused with `IncompatibleVersion`; a member that cannot be reached is refused with `Rejected`. No member that cannot take part is left in the membership.

**Any member accepts a change.** Like writes (ADR-0012), changes sent to a member that is not the primary are forwarded to the primary, one hop, and retried for up to two seconds while no primary can take them; a forwarded change whose answer is lost returns `UnknownOutcome`.

**Membership is visible.** `Status` gains `members`: every member of the cluster, voter or follower, as the member asked sees it.

## Consequences

- Operators and automation can grow, shrink and rebalance a cluster with plain retries, without inspecting openraft state.
- Promotion may be refused under heavy write load if a follower cannot catch up in five seconds; the operator retries once it has.
- Version compatibility is checked when a member joins, in addition to every connection.
- `Status` has a new field; it is `#[non_exhaustive]`, so readers of its other fields are unaffected, and implementations of the contract set it with `Status::with_members`.

## Alternatives considered

- **Return errors for changes already in force.** Simpler to describe, but a retry after `UnknownOutcome` could not tell success from failure.
- **Promote immediately and let the new voter catch up.** openraft allows it, but it lowers the cluster's tolerance to failures until the voter catches up.
- **Let a removed primary step down by election.** Works, but leaves the cluster without a primary for an election timeout; handing over first avoids the gap.
