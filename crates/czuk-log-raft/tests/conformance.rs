//! Runs the conformance suite against a three-member cluster, through its
//! primary.

use std::future::Future;

use czuk_log::SessionPolicy;
use czuk_log_conformance::{Probe, TestClock, conformance_suite};
use czuk_log_raft::{LocalCluster, RaftLog};

/// Runs a scenario on its own multi-threaded runtime.
fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(future)
}

/// Starts a three-member cluster whose first member applies to `probe` and
/// returns its primary.
async fn primary(probe: Probe, policy: SessionPolicy, clock: TestClock) -> RaftLog<Probe> {
    let mut probe = Some(probe);
    let cluster = LocalCluster::<Probe>::builder()
        .session_policy(policy)
        .clock(clock.reader())
        .start(|_| probe.take().unwrap_or_default())
        .await
        .expect("cluster starts");
    cluster
        .wait_for_primary(None, std::time::Duration::from_secs(10))
        .await
        .expect("a primary is elected")
        .clone()
}

conformance_suite!(
    new_log = async |probe: Probe, policy: SessionPolicy, clock: TestClock| {
        primary(probe, policy, clock).await
    },
    block_on = block_on,
);
