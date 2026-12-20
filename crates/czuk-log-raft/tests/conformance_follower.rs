//! Runs the conformance suite against a three-member cluster, through a
//! member that is not the primary: every request is forwarded to the
//! primary, and every read waits for the primary's read index.

use std::future::Future;
use std::time::Duration;

use czuk_log::{Log, Role, SessionPolicy};
use czuk_log_conformance::{Probe, TestClock, conformance_suite};
use czuk_log_raft::{LocalCluster, RaftLog};

const WAIT: Duration = Duration::from_secs(10);

/// Runs a scenario on its own multi-threaded runtime.
fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(future)
}

/// Starts a three-member cluster whose first member applies to `probe` and
/// returns a member that is not the primary, once it knows the primary.
async fn follower(probe: Probe, policy: SessionPolicy, clock: TestClock) -> RaftLog<Probe> {
    let mut probe = Some(probe);
    let cluster = LocalCluster::<Probe>::builder()
        .session_policy(policy)
        .clock(clock.reader())
        .start(|_| probe.take().unwrap_or_default())
        .await
        .expect("cluster starts");
    let primary = cluster
        .wait_for_primary(None, WAIT)
        .await
        .expect("a primary is elected")
        .node();
    let follower = cluster
        .members()
        .find(|member| member.node() != primary)
        .expect("a second member")
        .clone();
    let deadline = tokio::time::Instant::now() + WAIT;
    while follower.status().primary != Some(primary) || follower.status().role != Role::Voter {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower learns the primary"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    follower
}

conformance_suite!(
    new_log = async |probe: Probe, policy: SessionPolicy, clock: TestClock| {
        follower(probe, policy, clock).await
    },
    block_on = block_on,
);
