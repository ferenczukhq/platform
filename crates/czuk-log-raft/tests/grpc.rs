//! Members on local ports talking over gRPC with mutual TLS: forwarding,
//! reads on followers, and a member that catches up from a snapshot sent
//! over the network.

mod grpc_support;

use std::time::Duration;

use czuk_log::{
    Log, MembershipError, NodeId, Position, ProposeError, RequestNumber, SessionPolicy,
    StateMachineVersion,
};
use czuk_log_conformance::Probe;
use czuk_log_raft::RaftLog;
use czuk_log_raft::grpc::GrpcNode;
use grpc_support::{Authority, CLUSTER, WAIT, primary, start_cluster};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn commands(log: &RaftLog<Probe>) -> Vec<Vec<u8>> {
    Probe::decode_history(&log.read_local(&[]))
        .expect("probe history")
        .into_iter()
        .map(|applied| applied.command)
        .collect()
}

#[test]
fn followers_forward_writes_and_serve_reads_over_the_network() {
    runtime().block_on(async {
        let nodes = start_cluster(
            3,
            Probe::new(),
            SessionPolicy::default(),
            czuk_log::replica::system_clock,
            None,
        )
        .await;
        let primary = primary(&nodes).await;
        let followers: Vec<RaftLog<Probe>> = nodes
            .iter()
            .map(|node| node.log().clone())
            .filter(|log| log.node() != primary.node())
            .collect();

        let session = followers[0].open_session().await.unwrap();
        let mut last = Position::default();
        for n in 1..=10_u64 {
            let writer = &followers[usize::from(n % 2 == 0)];
            last = writer
                .propose(session, RequestNumber::new(n), n.to_be_bytes().to_vec())
                .await
                .unwrap()
                .position;
            let seen =
                Probe::decode_history(&followers[1].read(Vec::new()).await.unwrap()).unwrap();
            assert!(
                seen.iter()
                    .any(|applied| applied.command == n.to_be_bytes())
            );
        }
        let expected: Vec<Vec<u8>> = (1..=10_u64).map(|n| n.to_be_bytes().to_vec()).collect();
        for node in &nodes {
            assert!(node.log().wait_applied(last, WAIT).await);
            assert_eq!(commands(node.log()), expected);
        }
        for node in nodes {
            node.shutdown().await.unwrap();
        }
    });
}

#[test]
fn a_member_with_an_empty_log_catches_up_from_a_snapshot() {
    runtime().block_on(async {
        let authority = Authority::new();
        let mut nodes = Vec::new();
        for node in 1..=3 {
            nodes.push(
                GrpcNode::builder(NodeId::new(node), Probe::new())
                    .cluster(CLUSTER)
                    .listener(grpc_support::listener())
                    .tls(authority.member(CLUSTER, node))
                    .snapshot_after(5)
                    .start()
                    .await
                    .unwrap(),
            );
        }
        let members: Vec<(NodeId, String)> = nodes
            .iter()
            .map(|node| (node.log().node(), node.local_addr().to_string()))
            .collect();
        nodes[0].initialize(members).await.unwrap();
        let leader = primary(&nodes).await;

        // Stop a follower, write enough for the others to snapshot and
        // drop the log, then start it again with nothing.
        let index = nodes
            .iter()
            .position(|node| node.log().node() != leader.node())
            .unwrap();
        let stopped = nodes.remove(index);
        let (id, address) = (stopped.log().node(), stopped.local_addr());
        stopped.shutdown().await.unwrap();

        let session = leader.open_session().await.unwrap();
        let mut last = Position::default();
        for n in 1..=40_u64 {
            last = leader
                .propose(session, RequestNumber::new(n), n.to_be_bytes().to_vec())
                .await
                .unwrap()
                .position;
        }
        let restarted = GrpcNode::builder(id, Probe::new())
            .cluster(CLUSTER)
            .listen(address)
            .tls(authority.member(CLUSTER, id.get()))
            .snapshot_after(5)
            .start()
            .await
            .unwrap();
        assert!(restarted.log().wait_applied(last, WAIT).await);
        let expected: Vec<Vec<u8>> = (1..=40_u64).map(|n| n.to_be_bytes().to_vec()).collect();
        assert_eq!(commands(restarted.log()), expected);
        assert!(
            leader.status().applied >= last,
            "the primary applied what it acknowledged"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        restarted.shutdown().await.unwrap();
        for node in nodes {
            node.shutdown().await.unwrap();
        }
    });
}

#[test]
fn members_join_take_over_and_leave_over_the_network() {
    runtime().block_on(async {
        let authority = Authority::new();
        let start = |node: u64, cluster: &'static str| {
            GrpcNode::builder(NodeId::new(node), Probe::new())
                .cluster(cluster)
                .listener(grpc_support::listener())
                // Certificates always name the test cluster: a member that
                // is configured for another cluster fails the handshake.
                .tls(authority.member(CLUSTER, node))
                .start()
        };
        let mut nodes = Vec::new();
        for node in 1..=3 {
            nodes.push(start(node, CLUSTER).await.unwrap());
        }
        let members: Vec<(NodeId, String)> = nodes
            .iter()
            .map(|node| (node.log().node(), node.local_addr().to_string()))
            .collect();
        nodes[0].initialize(members).await.unwrap();
        let old = primary(&nodes).await;
        let follower = nodes
            .iter()
            .map(|node| node.log().clone())
            .find(|log| log.node() != old.node())
            .unwrap();
        let session = follower.open_session().await.unwrap();
        follower
            .propose(session, RequestNumber::new(1), vec![1])
            .await
            .unwrap();

        // A fourth member joins through a follower, takes over as
        // primary, and the old primary leaves.
        let fourth = start(4, CLUSTER).await.unwrap();
        let address = fourth.local_addr().to_string();
        follower
            .add_follower(NodeId::new(4), address)
            .await
            .unwrap();
        follower.promote(NodeId::new(4)).await.unwrap();
        follower.transfer_primary(NodeId::new(4)).await.unwrap();
        // The new primary reports itself as such once a quorum has
        // acknowledged it, a heartbeat later.
        let deadline = tokio::time::Instant::now() + WAIT;
        while fourth.log().status().role != czuk_log::Role::Primary {
            assert!(tokio::time::Instant::now() < deadline, "not primary");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        fourth.log().remove(old.node()).await.unwrap();
        let last = fourth
            .log()
            .propose(session, RequestNumber::new(2), vec![2])
            .await
            .unwrap()
            .position;
        assert!(follower.wait_applied(last, WAIT).await);
        assert_eq!(commands(&follower), vec![vec![1], vec![2]]);
        let members: Vec<NodeId> = fourth
            .log()
            .status()
            .members
            .into_iter()
            .map(|(node, _)| node)
            .collect();
        assert_eq!(members.len(), 3);
        assert!(!members.contains(&old.node()));

        // A member of another cluster is refused before it joins.
        let stranger = start(5, "other").await.unwrap();
        let joined = fourth
            .log()
            .add_follower(NodeId::new(5), stranger.local_addr().to_string())
            .await;
        assert!(
            matches!(
                joined,
                Err(czuk_log::MembershipError::IncompatibleVersion(_))
            ),
            "{joined:?}"
        );
        assert_eq!(fourth.log().status().members.len(), 3);

        stranger.shutdown().await.unwrap();
        fourth.shutdown().await.unwrap();
        for node in nodes {
            node.shutdown().await.unwrap();
        }
    });
}

#[test]
fn an_upgrade_waits_until_every_member_runs_a_binary_that_supports_it() {
    runtime().block_on(async {
        let authority = Authority::new();
        let up_to = |last: u32| {
            Probe::with_versions(StateMachineVersion::new(1)..=StateMachineVersion::new(last))
        };
        let start = |node: u64, probe: Probe| {
            GrpcNode::builder(NodeId::new(node), probe)
                .cluster(CLUSTER)
                .listener(grpc_support::listener())
                .tls(authority.member(CLUSTER, node))
                .start()
        };
        // Node 3 runs the old binary, which supports only version 1.
        let mut nodes = Vec::new();
        for node in 1..=3 {
            let last = if node == 3 { 1 } else { 2 };
            nodes.push(start(node, up_to(last)).await.unwrap());
        }
        let members: Vec<(NodeId, String)> = nodes
            .iter()
            .map(|node| (node.log().node(), node.local_addr().to_string()))
            .collect();
        nodes[0].initialize(members).await.unwrap();
        let leader = primary(&nodes).await;
        let version = StateMachineVersion::new(2);
        match leader.propose_upgrade(version).await {
            Err(ProposeError::Rejected(reason)) => {
                assert!(reason.contains("node 3"), "{reason}");
            }
            other => panic!("expected a rejection, got {other:?}"),
        }

        // Node 3 is replaced by node 5 on the new binary; then the upgrade
        // goes through and every member switches at the same position.
        let new = start(5, up_to(2)).await.unwrap();
        leader
            .add_follower(NodeId::new(5), new.local_addr().to_string())
            .await
            .unwrap();
        leader.promote(NodeId::new(5)).await.unwrap();
        leader.remove(NodeId::new(3)).await.unwrap();
        let switch = leader.propose_upgrade(version).await.unwrap();
        for log in [nodes[0].log(), nodes[1].log(), new.log()] {
            assert!(log.wait_applied(switch, WAIT).await);
            assert_eq!(log.status().state_machine_version, version);
        }

        // A member on the old binary can no longer join.
        let old = start(4, up_to(1)).await.unwrap();
        let error = leader
            .add_follower(NodeId::new(4), old.local_addr().to_string())
            .await
            .unwrap_err();
        assert!(
            matches!(error, MembershipError::IncompatibleVersion(_)),
            "{error}"
        );
    });
}

#[test]
fn a_primary_left_alone_reports_that_it_cannot_reach_a_quorum() {
    runtime().block_on(async {
        let mut nodes = start_cluster(
            3,
            Probe::new(),
            SessionPolicy::default(),
            czuk_log::replica::system_clock,
            None,
        )
        .await;
        let first = primary(&nodes).await.node();
        let index = nodes.iter().position(|node| node.log().node() == first);
        nodes.remove(index.unwrap()).shutdown().await.unwrap();
        let survivor = primary(&nodes).await;
        let session = survivor.open_session().await.unwrap();

        let index = nodes
            .iter()
            .position(|node| node.log().node() != survivor.node());
        nodes.remove(index.unwrap()).shutdown().await.unwrap();
        let deadline = tokio::time::Instant::now() + WAIT;
        while survivor.status().role != czuk_log::Role::Unavailable {
            assert!(tokio::time::Instant::now() < deadline, "still primary");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(survivor.status().primary, None);
        match survivor
            .propose(session, RequestNumber::new(1), vec![1])
            .await
        {
            Err(ProposeError::Rejected(reason)) => assert_eq!(
                reason,
                format!("member {} cannot reach a quorum", survivor.node())
            ),
            other => panic!("expected a rejection, got {other:?}"),
        }
    });
}
