//! Runs the conformance suite against three members on local ports that
//! talk over gRPC with mutual TLS: once through the primary, once through a
//! member that forwards every request to it.

mod grpc_support;

use std::future::Future;

use czuk_log::SessionPolicy;
use czuk_log_conformance::{Probe, TestClock, conformance_suite};
use czuk_log_raft::RaftLog;

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(future)
}

async fn member(
    probe: Probe,
    policy: SessionPolicy,
    clock: TestClock,
    through_primary: bool,
) -> RaftLog<Probe> {
    let nodes = grpc_support::start_cluster(3, probe, policy, clock.reader(), None).await;
    let primary = grpc_support::primary(&nodes).await;
    if through_primary {
        return primary;
    }
    nodes
        .iter()
        .map(|node| node.log().clone())
        .find(|log| log.node() != primary.node())
        .expect("a second member")
}

mod through_the_primary {
    use super::*;

    conformance_suite!(
        new_log = async |probe: Probe, policy: SessionPolicy, clock: TestClock| {
            member(probe, policy, clock, true).await
        },
        block_on = block_on,
    );
}

mod through_a_follower {
    use super::*;

    conformance_suite!(
        new_log = async |probe: Probe, policy: SessionPolicy, clock: TestClock| {
            member(probe, policy, clock, false).await
        },
        block_on = block_on,
    );
}
