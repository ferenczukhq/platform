//! Targeted fault tests: crashes and restarts, disk corruption and clocks
//! that disagree. They run on a single-threaded runtime with paused time,
//! so timeouts cost no real time.

use std::future::Future;
use std::time::Duration;

use czuk_log::{ConsensusTime, Log, NodeId, Position, ProposeError, RequestNumber, SessionId};
use czuk_log_conformance::{Applied, Probe};
use czuk_log_raft::{LocalCluster, RaftLog};

const WAIT: Duration = Duration::from_secs(30);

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

fn commands(member: &RaftLog<Probe>) -> Vec<Vec<u8>> {
    records(member).into_iter().map(|a| a.command).collect()
}

async fn write(
    primary: &RaftLog<Probe>,
    session: SessionId,
    requests: std::ops::RangeInclusive<u64>,
) -> Position {
    let mut last = Position::default();
    for n in requests {
        last = primary
            .propose(session, RequestNumber::new(n), n.to_be_bytes().to_vec())
            .await
            .expect("propose")
            .position;
    }
    last
}

#[test]
fn a_crashed_primary_restarts_from_its_disk() {
    simulate(async {
        let mut cluster = LocalCluster::<Probe>::builder()
            .deterministic(1)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let old = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let session = old.open_session().await.unwrap();
        write(&old, session, 1..=10).await;

        cluster.crash(old.node()).await.unwrap();
        assert!(cluster.member(old.node()).is_none());
        let new = cluster
            .wait_for_primary(Some(old.node()), WAIT)
            .await
            .unwrap()
            .clone();
        let last = write(&new, session, 11..=20).await;

        cluster.restart(old.node(), Probe::new()).await.unwrap();
        let restarted = cluster.member(old.node()).unwrap().clone();
        assert!(restarted.wait_applied(last, WAIT).await);
        let expected: Vec<Vec<u8>> = (1..=20_u64).map(|n| n.to_be_bytes().to_vec()).collect();
        assert_eq!(commands(&restarted), expected);
        assert_eq!(commands(&new), expected);
    });
}

#[test]
fn a_restarted_member_recovers_from_its_own_snapshot() {
    simulate(async {
        let mut cluster = LocalCluster::<Probe>::builder()
            .deterministic(2)
            .snapshot_after(5)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let follower = cluster
            .members()
            .find(|member| member.node() != primary.node())
            .unwrap()
            .clone();
        let session = primary.open_session().await.unwrap();
        let first = write(&primary, session, 1..=20).await;
        assert!(follower.wait_applied(first, WAIT).await);
        tokio::time::sleep(Duration::from_millis(500)).await;

        cluster.crash(follower.node()).await.unwrap();
        let last = write(&primary, session, 21..=30).await;
        cluster
            .restart(follower.node(), Probe::new())
            .await
            .unwrap();
        let restarted = cluster.member(follower.node()).unwrap().clone();
        assert!(restarted.wait_applied(last, WAIT).await);
        assert_eq!(commands(&restarted), commands(&primary));
    });
}

#[test]
fn a_corrupted_entry_stops_the_member_that_reads_it() {
    simulate(async {
        let mut cluster = LocalCluster::<Probe>::builder()
            .deterministic(3)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let victim = cluster
            .members()
            .find(|member| member.node() != primary.node())
            .unwrap()
            .clone();
        let session = primary.open_session().await.unwrap();
        let mut positions = Vec::new();
        for n in 1..=10_u64 {
            positions.push(
                primary
                    .propose(session, RequestNumber::new(n), n.to_be_bytes().to_vec())
                    .await
                    .unwrap()
                    .position,
            );
        }
        assert!(victim.wait_applied(positions[9], WAIT).await);

        cluster.crash(victim.node()).await.unwrap();
        assert!(cluster.corrupt_entry(victim.node(), positions[4]));
        // The member reads its log when it starts, finds the checksum
        // mismatch and refuses to start rather than apply the entry.
        let error = cluster
            .restart(victim.node(), Probe::new())
            .await
            .expect_err("a member with a corrupted log must not start");
        assert!(error.to_string().contains("checksum mismatch"), "{error}");
        assert!(cluster.member(victim.node()).is_none());

        // The other two members still form a quorum.
        let next = primary
            .propose(
                session,
                RequestNumber::new(11),
                11_u64.to_be_bytes().to_vec(),
            )
            .await
            .unwrap();
        assert!(next.position > positions[9]);
    });
}

#[test]
fn consensus_time_stays_monotonic_when_clocks_disagree() {
    simulate(async {
        let start = tokio::time::Instant::now();
        let hour = 3_600_000_000_000_i128;
        let cluster = LocalCluster::<Probe>::builder()
            .deterministic(4)
            .node_clock(move |node: NodeId| {
                let now = i128::from(u64::try_from(start.elapsed().as_nanos()).unwrap());
                let skew = match node.get() {
                    1 => hour,
                    2 => 0,
                    _ => -hour,
                };
                let nanos = u64::try_from(2 * hour + now + skew).unwrap();
                ConsensusTime::from_unix_nanos(nanos)
            })
            .start(|_| Probe::new())
            .await
            .unwrap();

        let mut primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let session = primary.open_session().await.unwrap();
        let mut n = 0;
        let mut leaders = Vec::new();
        for _ in 0..4 {
            for _ in 0..5 {
                n += 1;
                // A member that comes back from isolation with a later
                // epoch can depose the primary: find it again and retry.
                loop {
                    let result = primary
                        .propose(session, RequestNumber::new(n), n.to_be_bytes().to_vec())
                        .await;
                    if result.is_ok() {
                        leaders.push(primary.node());
                        break;
                    }
                    primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
                }
            }
            let old = primary.node();
            cluster.isolate(old);
            primary = cluster
                .wait_for_primary(Some(old), WAIT)
                .await
                .unwrap()
                .clone();
            cluster.reconnect(old);
        }
        leaders.sort_unstable();
        leaders.dedup();
        assert!(
            leaders.len() >= 2,
            "several primaries proposed: {leaders:?}"
        );

        let history = loop {
            if let Ok(answer) = primary.read(Vec::new()).await {
                break Probe::decode_history(&answer).expect("probe history");
            }
            primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        };
        let times: Vec<ConsensusTime> = history
            .into_iter()
            .map(|applied| applied.consensus_time)
            .collect();
        assert_eq!(times.len(), 20);
        assert!(times.is_sorted(), "consensus time went back: {times:?}");
    });
}

#[test]
fn an_isolated_primary_answers_instead_of_waiting_forever() {
    simulate(async {
        let cluster = LocalCluster::<Probe>::builder()
            .deterministic(4)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let session = primary.open_session().await.unwrap();
        write(&primary, session, 1..=3).await;

        cluster.isolate(primary.node());
        let proposed = primary
            .propose(session, RequestNumber::new(4), 4_u64.to_be_bytes().to_vec())
            .await;
        assert!(
            matches!(
                proposed,
                Err(ProposeError::UnknownOutcome | ProposeError::Rejected(_))
            ),
            "{proposed:?}"
        );
        assert!(primary.read(Vec::new()).await.is_err());

        // The others elect a primary that holds the first three commands;
        // the fourth is either committed once or not at all.
        let other = cluster
            .wait_for_primary(Some(primary.node()), WAIT)
            .await
            .unwrap();
        let history = Probe::decode_history(&other.read(Vec::new()).await.unwrap()).unwrap();
        assert!((3..=4).contains(&history.len()), "{history:?}");
    });
}
