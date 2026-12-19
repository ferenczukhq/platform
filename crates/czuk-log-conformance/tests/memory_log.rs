//! Runs the conformance suite against `MemoryLog`, the in-memory reference
//! implementation.

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use czuk_log::{MemoryLog, SessionPolicy};
use czuk_log_conformance::{Probe, TestClock, conformance_suite};

/// Polls a future once. `MemoryLog` futures are always ready.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    match future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("MemoryLog futures are always ready"),
    }
}

conformance_suite!(
    new_log = async |probe: Probe, policy: SessionPolicy, clock: TestClock| {
        MemoryLog::builder(probe)
            .clock(clock.reader())
            .session_policy(policy)
            .build()
    },
    block_on = block_on,
);
