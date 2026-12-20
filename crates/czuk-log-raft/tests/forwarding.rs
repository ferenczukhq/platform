//! Requests sent to members that are not the primary: forwarded writes and
//! reads served by followers. They run on a single-threaded runtime with
//! paused time, so timeouts cost no real time.

use std::future::Future;
use std::time::Duration;

use czuk_log::{
    ConsensusTime, Log, NodeId, Position, ProposeError, ReadError, RequestNumber, Role, SessionId,
};
use czuk_log_conformance::{Applied, Probe};
use czuk_log_raft::{LocalCluster, NetworkFaults, RaftLog};

const WAIT: Duration = Duration::from_secs(30);
const HOUR: u64 = 3_600_000_000_000;

fn simulate<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("tokio runtime")
        .block_on(future)
}

fn records(member: &RaftLog<Probe>) -> Vec<Applied> {
    Probe::decode_history(&member.read_local(&[])).expect("probe history")
}

/// A member other than `primary` that knows `primary` and votes.
async fn follower_of(cluster: &LocalCluster<Probe>, primary: NodeId) -> RaftLog<Probe> {
    let follower = cluster
        .members()
        .find(|member| member.node() != primary)
        .expect("a second member")
        .clone();
    let deadline = tokio::time::Instant::now() + WAIT;
    while follower.status().primary != Some(primary) || follower.status().role != Role::Voter {
        assert!(tokio::time::Instant::now() < deadline, "follower ready");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    follower
}

/// Proposes `n` through `member` until the outcome is known, as a client
/// does after `UnknownOutcome`, and returns the acknowledged position.
async fn propose_until_known(member: &RaftLog<Probe>, session: SessionId, n: u64) -> Position {
    for _ in 0..100 {
        match member
            .propose(session, RequestNumber::new(n), n.to_be_bytes().to_vec())
            .await
        {
            Ok(committed) => return committed.position,
            Err(ProposeError::UnknownOutcome | ProposeError::Rejected(_)) => {}
            Err(error) => panic!("request {n}: {error}"),
        }
    }
    panic!("request {n} never acknowledged");
}

#[test]
fn a_write_on_a_follower_is_stamped_by_the_primary_and_reaches_every_member() {
    simulate(async {
        // Each member's clock is `node` hours ahead, so the hour of a
        // consensus time tells which member proposed it.
        let cluster = LocalCluster::<Probe>::builder()
            .deterministic(10)
            .node_clock(|node| ConsensusTime::from_unix_nanos(node.get() * HOUR))
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().node();
        let follower = follower_of(&cluster, primary).await;

        let session = follower.open_session().await.unwrap();
        let mut last = Position::default();
        for n in 1..=5 {
            let committed = follower
                .propose(session, RequestNumber::new(n), vec![n as u8])
                .await
                .unwrap();
            last = committed.position;
        }
        for member in cluster.members() {
            assert!(member.wait_applied(last, WAIT).await);
            let history = records(member);
            assert_eq!(history.len(), 5);
            for applied in history {
                assert_eq!(
                    applied.consensus_time.as_unix_nanos() / HOUR,
                    primary.get(),
                    "stamped by the primary's clock"
                );
            }
        }
    });
}

#[test]
fn a_read_on_a_lagging_follower_waits_for_what_was_acknowledged() {
    simulate(async {
        let cluster = LocalCluster::<Probe>::builder()
            .deterministic(11)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let follower = follower_of(&cluster, primary.node()).await;
        let session = primary.open_session().await.unwrap();

        // Slow messages leave the follower behind the primary.
        cluster.set_network_faults(NetworkFaults {
            loss_permille: 0,
            max_delay: Duration::from_millis(80),
        });
        let mut lagged = false;
        for n in 1..=10 {
            let committed = primary
                .propose(session, RequestNumber::new(n), vec![n as u8])
                .await
                .unwrap();
            lagged |= follower.status().applied < committed.position;
            let answer = follower.read(Vec::new()).await.unwrap();
            let seen = Probe::decode_history(&answer).unwrap();
            assert!(
                seen.iter().any(|applied| applied.command == vec![n as u8]),
                "read after request {n} misses it"
            );
        }
        assert!(lagged, "the follower never lagged; the test proves nothing");
    });
}

#[test]
fn a_forwarded_write_retried_after_a_primary_change_applies_once() {
    simulate(async {
        let cluster = LocalCluster::<Probe>::builder()
            .deterministic(12)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let old = cluster.wait_for_primary(None, WAIT).await.unwrap().node();
        let follower = follower_of(&cluster, old).await;
        let session = follower.open_session().await.unwrap();
        propose_until_known(&follower, session, 1).await;

        // The follower still forwards to the old primary until it learns
        // of the election; its client retries the same request.
        cluster.isolate(old);
        let mut positions = Vec::new();
        for n in 2..=6 {
            positions.push(propose_until_known(&follower, session, n).await);
        }
        let new = cluster.wait_for_primary(Some(old), WAIT).await.unwrap();
        assert_ne!(new.node(), old);

        let last = *positions.last().unwrap();
        assert!(follower.wait_applied(last, WAIT).await);
        let commands: Vec<Vec<u8>> = records(&follower)
            .into_iter()
            .map(|applied| applied.command)
            .collect();
        let expected: Vec<Vec<u8>> = (1..=6_u64).map(|n| n.to_be_bytes().to_vec()).collect();
        assert_eq!(commands, expected, "each request applied exactly once");
    });
}

#[test]
fn lost_messages_never_apply_a_forwarded_command_twice() {
    simulate(async {
        let cluster = LocalCluster::<Probe>::builder()
            .deterministic(13)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().node();
        let follower = follower_of(&cluster, primary).await;
        let session = follower.open_session().await.unwrap();

        cluster.set_network_faults(NetworkFaults {
            loss_permille: 300,
            max_delay: Duration::from_millis(20),
        });
        let mut acknowledged = Vec::new();
        for n in 1..=20 {
            acknowledged.push((n, propose_until_known(&follower, session, n).await));
        }
        cluster.set_network_faults(NetworkFaults::default());

        let last = acknowledged.last().unwrap().1;
        for member in cluster.members() {
            assert!(member.wait_applied(last, WAIT).await);
            let history = records(member);
            assert_eq!(history.len(), 20, "member {}", member.node());
            for (n, position) in &acknowledged {
                let applied = history
                    .iter()
                    .find(|applied| applied.command == n.to_be_bytes())
                    .unwrap();
                assert_eq!(applied.position, *position);
            }
        }
    });
}

#[test]
fn an_isolated_follower_answers_instead_of_waiting_forever() {
    simulate(async {
        let cluster = LocalCluster::<Probe>::builder()
            .deterministic(14)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let follower = follower_of(&cluster, primary.node()).await;
        let session = primary.open_session().await.unwrap();

        cluster.isolate(follower.node());
        let proposed = follower
            .propose(session, RequestNumber::new(1), vec![1])
            .await;
        assert!(
            matches!(
                proposed,
                Err(ProposeError::UnknownOutcome | ProposeError::Rejected(_))
            ),
            "{proposed:?}"
        );
        let read = follower.read(Vec::new()).await;
        assert!(matches!(read, Err(ReadError::Rejected(_))), "{read:?}");
    });
}
