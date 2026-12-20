//! Members on local ports talking over gRPC with mutual TLS: forwarding,
//! reads on followers, and a member that catches up from a snapshot sent
//! over the network.

mod grpc_support;

use std::time::Duration;

use czuk_log::{Log, NodeId, Position, RequestNumber, SessionPolicy};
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
        assert_eq!(fourth.log().status().role, czuk_log::Role::Primary);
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
