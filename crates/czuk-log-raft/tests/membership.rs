//! Membership changes and primary transfers (ADR-0013). They run on a
//! single-threaded runtime with paused time, so timeouts cost no real time.

use std::future::Future;
use std::time::Duration;

use czuk_log::{
    Log, MemberRole, MembershipError, NodeId, Position, ProposeError, RequestNumber, Role,
    SessionId,
};
use czuk_log_conformance::Probe;
use czuk_log_raft::{LocalCluster, NetworkFaults, RaftLog, local_address};

const WAIT: Duration = Duration::from_secs(30);

fn simulate<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("tokio runtime")
        .block_on(future)
}

fn id(node: u64) -> NodeId {
    NodeId::new(node)
}

async fn cluster(size: u64, seed: u64) -> LocalCluster<Probe> {
    LocalCluster::<Probe>::builder()
        .size(size)
        .deterministic(seed)
        .start(|_| Probe::new())
        .await
        .unwrap()
}

async fn primary(cluster: &LocalCluster<Probe>) -> RaftLog<Probe> {
    cluster.wait_for_primary(None, WAIT).await.unwrap().clone()
}

/// A running member of the cluster that votes and is not the primary,
/// once it knows the membership and the primary.
async fn voter(cluster: &LocalCluster<Probe>) -> RaftLog<Probe> {
    let primary = primary(cluster).await;
    let members = primary.status().members;
    let voter = cluster
        .members()
        .find(|member| {
            member.node() != primary.node() && members.contains(&(member.node(), MemberRole::Voter))
        })
        .unwrap()
        .clone();
    let deadline = tokio::time::Instant::now() + WAIT;
    while voter.status().role != Role::Voter || voter.status().primary != Some(primary.node()) {
        assert!(tokio::time::Instant::now() < deadline, "voter ready");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    voter
}

fn members(log: &RaftLog<Probe>) -> Vec<(NodeId, MemberRole)> {
    log.status().members
}

fn voters(nodes: impl IntoIterator<Item = u64>) -> Vec<(NodeId, MemberRole)> {
    nodes
        .into_iter()
        .map(|node| (id(node), MemberRole::Voter))
        .collect()
}

/// Proposes commands `from..=to` through `log`, retrying unknown outcomes,
/// and returns the last position.
async fn write(log: &RaftLog<Probe>, session: SessionId, from: u64, to: u64) -> Position {
    let mut last = Position::default();
    for n in from..=to {
        last = loop {
            match log
                .propose(session, RequestNumber::new(n), n.to_be_bytes().to_vec())
                .await
            {
                Ok(committed) => break committed.position,
                Err(ProposeError::UnknownOutcome | ProposeError::Rejected(_)) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("request {n}: {error}"),
            }
        };
    }
    last
}

fn commands(log: &RaftLog<Probe>) -> Vec<Vec<u8>> {
    Probe::decode_history(&log.read_local(&[]))
        .unwrap()
        .into_iter()
        .map(|applied| applied.command)
        .collect()
}

fn expected(to: u64) -> Vec<Vec<u8>> {
    (1..=to).map(|n| n.to_be_bytes().to_vec()).collect()
}

#[test]
fn the_cluster_grows_from_three_to_five_voters() {
    simulate(async {
        let mut cluster = cluster(3, 20).await;
        let leader = primary(&cluster).await;
        let session = leader.open_session().await.unwrap();
        write(&leader, session, 1, 10).await;

        for node in [4, 5] {
            cluster.add_member(id(node), Probe::new()).await.unwrap();
            leader
                .add_follower(id(node), local_address(id(node)))
                .await
                .unwrap();
            assert!(members(&leader).contains(&(id(node), MemberRole::Follower)));
            leader.promote(id(node)).await.unwrap();
        }
        assert_eq!(members(&leader), voters(1..=5));

        // Five voters keep a quorum with two of the first three cut off.
        let mut cut = 0;
        for node in 1..=3 {
            if id(node) != leader.node() && cut < 2 {
                cluster.isolate(id(node));
                cut += 1;
            }
        }
        let last = write(&leader, session, 11, 20).await;
        for node in [4, 5] {
            let member = cluster.member(id(node)).unwrap();
            assert!(member.wait_applied(last, WAIT).await);
            assert_eq!(commands(member), expected(20));
            assert_eq!(member.status().role, Role::Voter);
        }
    });
}

#[test]
fn a_voter_and_then_the_primary_are_removed() {
    simulate(async {
        let cluster = cluster(5, 21).await;
        let leader = primary(&cluster).await;
        let session = leader.open_session().await.unwrap();
        write(&leader, session, 1, 5).await;

        let other = voter(&cluster).await;
        leader.remove(other.node()).await.unwrap();
        assert!(
            !members(&leader)
                .iter()
                .any(|(node, _)| *node == other.node())
        );

        // The primary removes itself; the others elect a new one.
        let old = leader.node();
        let survivor = voter(&cluster).await;
        survivor.remove(old).await.unwrap();
        let deadline = tokio::time::Instant::now() + WAIT;
        let new = loop {
            if let Some(primary) = survivor.status().primary.filter(|node| *node != old) {
                break primary;
            }
            assert!(tokio::time::Instant::now() < deadline, "no new primary");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let last = write(&survivor, session, 6, 10).await;
        let new = cluster.member(new).unwrap();
        assert!(new.wait_applied(last, WAIT).await);
        assert_eq!(commands(new), expected(10));
        assert_eq!(members(new).len(), 3);
        assert!(!members(new).iter().any(|(node, _)| *node == old));
    });
}

#[test]
fn the_primary_moves_to_each_voter_in_turn() {
    simulate(async {
        let cluster = cluster(3, 22).await;
        let first = primary(&cluster).await;
        let session = first.open_session().await.unwrap();
        let mut n = 0;
        for node in [1, 2, 3, 1] {
            let current = primary(&cluster).await;
            current.transfer_primary(id(node)).await.unwrap();
            let target = cluster.member(id(node)).unwrap();
            assert_eq!(target.status().role, Role::Primary);
            n += 1;
            write(target, session, n, n).await;
        }
        assert_eq!(commands(cluster.member(id(1)).unwrap()), expected(4));
    });
}

#[test]
fn changes_sent_to_a_follower_are_forwarded_to_the_primary() {
    simulate(async {
        let mut cluster = cluster(3, 23).await;
        let follower = voter(&cluster).await;
        cluster.add_member(id(4), Probe::new()).await.unwrap();

        follower
            .add_follower(id(4), local_address(id(4)))
            .await
            .unwrap();
        follower.promote(id(4)).await.unwrap();
        follower.transfer_primary(id(4)).await.unwrap();
        assert_eq!(cluster.member(id(4)).unwrap().status().role, Role::Primary);
        follower.remove(id(4)).await.unwrap();
        let leader = primary(&cluster).await;
        assert_eq!(members(&leader), voters(1..=3));
    });
}

#[test]
fn retried_changes_apply_once_despite_lost_messages() {
    simulate(async {
        let mut cluster = cluster(3, 24).await;
        let follower = voter(&cluster).await;
        cluster.add_member(id(4), Probe::new()).await.unwrap();
        cluster.set_network_faults(NetworkFaults {
            loss_permille: 500,
            max_delay: Duration::from_millis(20),
        });

        // Retry each change until its outcome is known, as a client does.
        let mut unknown = 0;
        for step in 0..3 {
            for _ in 0..100 {
                let result = match step {
                    0 => follower.add_follower(id(4), local_address(id(4))).await,
                    1 => follower.promote(id(4)).await,
                    _ => follower.remove(id(2)).await,
                };
                match result {
                    Ok(()) => break,
                    Err(MembershipError::UnknownOutcome) => unknown += 1,
                    Err(MembershipError::Rejected(_)) => {}
                    Err(error) => panic!("{error}"),
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        cluster.set_network_faults(NetworkFaults::default());
        assert!(
            unknown > 0,
            "no outcome was unknown; the test proves nothing"
        );

        let leader = cluster.wait_for_primary(Some(id(2)), WAIT).await.unwrap();
        assert_eq!(members(leader), voters([1, 3, 4]));
    });
}

#[test]
fn changes_that_cannot_be_made_are_rejected() {
    simulate(async {
        let mut cluster = cluster(3, 25).await;
        let leader = primary(&cluster).await;
        let rejected = |result: Result<(), MembershipError>| {
            assert!(
                matches!(result, Err(MembershipError::Rejected(_))),
                "{result:?}"
            );
        };

        // A voter cannot be added again, nor an unknown member promoted.
        rejected(leader.add_follower(id(2), local_address(id(2))).await);
        rejected(leader.promote(id(9)).await);
        // Nobody runs at node 9: it cannot be reached.
        rejected(leader.add_follower(id(9), local_address(id(9))).await);

        cluster.add_member(id(4), Probe::new()).await.unwrap();
        leader
            .add_follower(id(4), local_address(id(4)))
            .await
            .unwrap();
        // The same id at another address, and a transfer to a follower.
        rejected(leader.add_follower(id(4), "elsewhere".into()).await);
        rejected(leader.transfer_primary(id(4)).await);

        // A follower that falls behind is not promoted.
        cluster.isolate(id(4));
        let session = leader.open_session().await.unwrap();
        write(&leader, session, 1, 20).await;
        rejected(leader.promote(id(4)).await);
        assert!(members(&leader).contains(&(id(4), MemberRole::Follower)));

        // Changes already in force succeed again without change.
        leader
            .add_follower(id(4), local_address(id(4)))
            .await
            .unwrap();
        leader.promote(leader.node()).await.unwrap();
        leader.remove(id(9)).await.unwrap();
        leader.transfer_primary(leader.node()).await.unwrap();
        assert_eq!(members(&leader).len(), 4);
    });
}

#[test]
fn the_last_voter_cannot_be_removed() {
    simulate(async {
        let cluster = cluster(1, 26).await;
        let only = primary(&cluster).await;
        let result = only.remove(only.node()).await;
        assert!(
            matches!(result, Err(MembershipError::Rejected(_))),
            "{result:?}"
        );
        assert_eq!(members(&only), voters([1]));
    });
}
