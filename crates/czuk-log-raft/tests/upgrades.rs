//! Coordinated state machine upgrades (ADR-0014). They run on a
//! single-threaded runtime with paused time, so timeouts cost no real time.

use std::future::Future;
use std::ops::RangeInclusive;
use std::time::Duration;

use czuk_log::{
    Log, MembershipError, NodeId, Position, ProposeError, RequestNumber, SessionId,
    StateMachineVersion,
};
use czuk_log_conformance::{Applied, Probe};
use czuk_log_raft::{LocalCluster, RaftLog, local_address};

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

fn v(version: u32) -> StateMachineVersion {
    StateMachineVersion::new(version)
}

fn up_to(last: u32) -> RangeInclusive<StateMachineVersion> {
    v(1)..=v(last)
}

/// A cluster of three where `old` still runs a binary that supports only
/// version 1 and the others support versions 1 and 2.
async fn cluster(seed: u64, old: &[u64]) -> LocalCluster<Probe> {
    let old = old.to_vec();
    LocalCluster::<Probe>::builder()
        .deterministic(seed)
        .start(move |node| {
            Probe::with_versions(up_to(if old.contains(&node.get()) { 1 } else { 2 }))
        })
        .await
        .unwrap()
}

async fn primary(cluster: &LocalCluster<Probe>) -> RaftLog<Probe> {
    cluster.wait_for_primary(None, WAIT).await.unwrap().clone()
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
                Err(ProposeError::UnknownOutcome) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("request {n}: {error}"),
            }
        };
    }
    last
}

fn records(log: &RaftLog<Probe>) -> Vec<Applied> {
    Probe::decode_history(&log.read_local(&[])).unwrap()
}

fn rejection(result: Result<Position, ProposeError>) -> String {
    match result {
        Err(ProposeError::Rejected(reason)) => reason,
        other => panic!("expected a rejection, got {other:?}"),
    }
}

#[test]
fn a_rolling_upgrade_switches_every_member_at_one_position() {
    simulate(async {
        let mut cluster = cluster(30, &[3]).await;
        let leader = primary(&cluster).await;
        let session = leader.open_session().await.unwrap();
        write(&leader, session, 1, 5).await;

        // Node 3 still runs the old binary: the upgrade is refused, by name.
        let reason = rejection(leader.propose_upgrade(v(2)).await);
        assert!(reason.contains("node 3"), "{reason}");
        assert!(reason.contains("1..=1"), "{reason}");
        assert_eq!(leader.status().state_machine_version, v(1));

        // Node 3 restarts on the new binary; now every member supports 2.
        cluster.crash(id(3)).await.unwrap();
        let reason = rejection(leader.propose_upgrade(v(2)).await);
        assert!(reason.contains("cannot confirm"), "{reason}");
        cluster
            .restart(id(3), Probe::with_versions(up_to(2)))
            .await
            .unwrap();
        let switch = leader.propose_upgrade(v(2)).await.unwrap();
        let last = write(&leader, session, 6, 10).await;

        for member in cluster.members() {
            assert!(member.wait_applied(last, WAIT).await);
            assert_eq!(member.status().state_machine_version, v(2));
            let records = records(member);
            assert_eq!(records.len(), 10);
            for record in records {
                let expected = if record.position < switch { v(1) } else { v(2) };
                assert_eq!(record.state_machine_version, expected, "{record:?}");
            }
        }
    });
}

#[test]
fn an_unreachable_member_blocks_the_upgrade() {
    simulate(async {
        let cluster = cluster(31, &[]).await;
        let leader = primary(&cluster).await;
        let other = cluster
            .members()
            .find(|member| member.node() != leader.node())
            .unwrap()
            .node();
        cluster.isolate(other);
        let reason = rejection(leader.propose_upgrade(v(2)).await);
        assert!(reason.contains(&format!("node {other}")), "{reason}");
        assert!(reason.contains("cannot confirm"), "{reason}");

        cluster.reconnect(other);
        leader.propose_upgrade(v(2)).await.unwrap();
    });
}

#[test]
fn a_member_on_an_old_binary_cannot_join_after_the_upgrade() {
    simulate(async {
        let mut cluster = cluster(32, &[]).await;
        let leader = primary(&cluster).await;
        leader.propose_upgrade(v(2)).await.unwrap();

        cluster
            .add_member(id(4), Probe::with_versions(up_to(1)))
            .await
            .unwrap();
        let error = leader
            .add_follower(id(4), local_address(id(4)))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, MembershipError::IncompatibleVersion(detail) if detail.contains("node 4")),
            "{error}"
        );
        assert_eq!(leader.status().members.len(), 3);

        cluster
            .add_member(id(5), Probe::with_versions(up_to(2)))
            .await
            .unwrap();
        leader
            .add_follower(id(5), local_address(id(5)))
            .await
            .unwrap();
    });
}

#[test]
fn a_member_that_cannot_apply_the_upgrade_stops() {
    simulate(async {
        let mut cluster = cluster(33, &[]).await;
        let leader = primary(&cluster).await;
        let session = leader.open_session().await.unwrap();
        write(&leader, session, 1, 3).await;
        let victim = cluster
            .members()
            .find(|member| member.node() != leader.node())
            .unwrap()
            .clone();
        leader.propose_upgrade(v(2)).await.unwrap();
        let last = write(&leader, session, 4, 6).await;
        assert!(victim.wait_applied(last, WAIT).await);

        // The member comes back on a binary that knows only version 1, as a
        // careless rollback would. It must stop rather than apply the
        // entries written under version 2 with the rules of version 1.
        cluster.crash(victim.node()).await.unwrap();
        let error = cluster
            .restart(victim.node(), Probe::with_versions(up_to(1)))
            .await
            .expect_err("a member that cannot apply version 2 must not start");
        let error = error.to_string();
        assert!(
            error.contains("refusing to switch to state machine version 2"),
            "{error}"
        );

        // The others go on.
        write(&leader, session, 7, 9).await;
    });
}
