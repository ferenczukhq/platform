//! Behaviour of a three-member cluster beyond the conformance suite:
//! identical replicas, the primary serving requests, and failover.

use std::time::Duration;

use czuk_log::{Log, Position, ProposeError, RequestNumber, Role};
use czuk_log_conformance::Probe;
use czuk_log_raft::{LocalCluster, RaftLog};

const WAIT: Duration = Duration::from_secs(10);

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn request(n: u64) -> RequestNumber {
    RequestNumber::new(n)
}

/// The commands a replica applied, read from its own state.
fn history(member: &RaftLog<Probe>) -> Vec<Vec<u8>> {
    Probe::decode_history(&member.read_local(&[]))
        .expect("probe history")
        .into_iter()
        .map(|applied| applied.command)
        .collect()
}

#[test]
fn every_replica_applies_the_same_commands() {
    runtime().block_on(async {
        let cluster = LocalCluster::<Probe>::builder()
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap();
        let session = primary.open_session().await.unwrap();
        let mut last = Position::default();
        for n in 1..=20_u64 {
            last = primary
                .propose(session, request(n), n.to_be_bytes().to_vec())
                .await
                .unwrap()
                .position;
        }

        let expected: Vec<Vec<u8>> = (1..=20_u64).map(|n| n.to_be_bytes().to_vec()).collect();
        for member in cluster.members() {
            assert!(
                member.wait_applied(last, WAIT).await,
                "{} lags",
                member.node()
            );
            assert_eq!(history(member), expected, "replica {}", member.node());
        }
    });
}

#[test]
fn only_the_primary_serves_requests() {
    runtime().block_on(async {
        let cluster = LocalCluster::<Probe>::builder()
            .start(|_| Probe::new())
            .await
            .unwrap();
        let primary = cluster.wait_for_primary(None, WAIT).await.unwrap();
        assert_eq!(primary.status().role, Role::Primary);

        let follower = cluster
            .members()
            .find(|member| member.node() != primary.node())
            .unwrap();
        let deadline = tokio::time::Instant::now() + WAIT;
        while follower.status().primary != Some(primary.node())
            || follower.status().role != Role::Voter
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "follower joins as a voter and learns the primary"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(follower.status().role, Role::Voter);
        assert_eq!(follower.status().primary, Some(primary.node()));
        assert!(matches!(
            follower.open_session().await,
            Err(ProposeError::Rejected(_))
        ));
        assert!(follower.read(Vec::new()).await.is_err());
    });
}

#[test]
fn committed_commands_and_sessions_survive_a_failover() {
    runtime().block_on(async {
        let cluster = LocalCluster::<Probe>::builder()
            .start(|_| Probe::new())
            .await
            .unwrap();
        let old = cluster.wait_for_primary(None, WAIT).await.unwrap().clone();
        let session = old.open_session().await.unwrap();
        let first = old
            .propose(session, request(1), b"before".to_vec())
            .await
            .unwrap();
        for member in cluster.members() {
            assert!(member.wait_applied(first.position, WAIT).await);
        }

        let old_epoch = old.status().epoch;
        cluster.isolate(old.node());
        let new = cluster
            .wait_for_primary(Some(old.node()), WAIT)
            .await
            .expect("a new primary is elected")
            .clone();
        assert_ne!(new.node(), old.node());

        let retry = new
            .propose(session, request(1), b"before".to_vec())
            .await
            .unwrap();
        assert_eq!(retry, first, "the retry returns the original result");
        let next = new
            .propose(session, request(2), b"after".to_vec())
            .await
            .unwrap();
        assert!(next.position > first.position);
        assert!(
            new.status().epoch > old_epoch,
            "the new primary has a later epoch"
        );

        let applied = history(&new);
        assert_eq!(applied, [b"before".to_vec(), b"after".to_vec()]);

        cluster.reconnect(old.node());
        assert!(
            old.wait_applied(next.position, WAIT).await,
            "old primary catches up"
        );
        assert_eq!(history(&old), applied);
    });
}
