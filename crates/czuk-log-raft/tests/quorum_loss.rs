//! What a member reports and answers when its cluster loses its quorum.
//! They run on a single-threaded runtime with paused time, so timeouts cost
//! no real time.

use std::future::Future;
use std::time::Duration;

use czuk_log::{Log, NodeId, ProposeError, ReadError, RequestNumber, Role};
use czuk_log_conformance::Probe;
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

async fn cluster(seed: u64) -> LocalCluster<Probe> {
    LocalCluster::<Probe>::builder()
        .deterministic(seed)
        .start(|_| Probe::new())
        .await
        .unwrap()
}

async fn primary(cluster: &LocalCluster<Probe>) -> RaftLog<Probe> {
    cluster.wait_for_primary(None, WAIT).await.unwrap().clone()
}

/// A running member other than `except`.
fn other(cluster: &LocalCluster<Probe>, except: NodeId) -> NodeId {
    cluster
        .members()
        .map(RaftLog::node)
        .find(|node| *node != except)
        .unwrap()
}

fn rejection(result: Result<impl std::fmt::Debug, ProposeError>) -> String {
    match result {
        Err(ProposeError::Rejected(reason)) => reason,
        other => panic!("expected a rejection, got {other:?}"),
    }
}

#[test]
fn a_primary_that_loses_its_quorum_reports_it() {
    simulate(async {
        let mut cluster = cluster(40).await;
        let first = primary(&cluster).await;
        cluster.crash(first.node()).await.unwrap();
        let survivor = primary(&cluster).await;
        let session = survivor.open_session().await.unwrap();
        survivor
            .propose(session, RequestNumber::new(1), vec![1])
            .await
            .unwrap();
        let epoch = survivor.status().epoch;

        // The last other member goes down: the survivor is still the
        // leader of its epoch for openraft, but it cannot order commands.
        let lost = other(&cluster, survivor.node());
        cluster.crash(lost).await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let status = survivor.status();
        assert_eq!(status.role, Role::Unavailable, "{status:?}");
        assert_eq!(status.primary, None, "{status:?}");
        assert_eq!(status.epoch, epoch, "{status:?}");

        let reason = rejection(
            survivor
                .propose(session, RequestNumber::new(2), vec![2])
                .await,
        );
        assert_eq!(
            reason,
            format!("member {} cannot reach a quorum", survivor.node())
        );
        match survivor.read(Vec::new()).await {
            Err(ReadError::Rejected(reason)) => {
                assert!(!reason.contains("forward"), "{reason}");
            }
            other => panic!("expected a rejection, got {other:?}"),
        }

        // A member comes back: the cluster has a primary and orders
        // commands again.
        cluster.restart(lost, Probe::new()).await.unwrap();
        let deadline = tokio::time::Instant::now() + WAIT;
        let primary = loop {
            let ready = cluster
                .members()
                .find(|member| member.status().role == Role::Primary);
            if let Some(primary) = ready {
                break primary.clone();
            }
            assert!(tokio::time::Instant::now() < deadline, "no primary again");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert_eq!(primary.status().primary, Some(primary.node()));
        primary
            .propose(session, RequestNumber::new(2), vec![2])
            .await
            .unwrap();
    });
}

#[test]
fn a_member_without_a_primary_reports_it() {
    simulate(async {
        let mut cluster = cluster(41).await;
        let first = primary(&cluster).await;
        let session = first.open_session().await.unwrap();
        let lost = other(&cluster, first.node());
        let survivor = cluster
            .members()
            .find(|member| member.node() != first.node() && member.node() != lost)
            .unwrap()
            .clone();
        cluster.crash(first.node()).await.unwrap();
        cluster.crash(lost).await.unwrap();

        // The survivor stands for election again and again and never wins.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let status = survivor.status();
        assert_eq!(status.role, Role::Unavailable, "{status:?}");
        assert_eq!(status.primary, None, "{status:?}");
        let reason = rejection(
            survivor
                .propose(session, RequestNumber::new(1), vec![1])
                .await,
        );
        assert_eq!(reason, "no primary is known");
    });
}

#[test]
fn a_member_that_is_its_own_quorum_stays_primary() {
    simulate(async {
        let cluster = LocalCluster::<Probe>::builder()
            .size(1)
            .deterministic(42)
            .start(|_| Probe::new())
            .await
            .unwrap();
        let only = primary(&cluster).await;
        let session = only.open_session().await.unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        let status = only.status();
        assert_eq!(status.role, Role::Primary, "{status:?}");
        assert_eq!(status.primary, Some(only.node()), "{status:?}");
        only.propose(session, RequestNumber::new(1), vec![1])
            .await
            .unwrap();
    });
}
