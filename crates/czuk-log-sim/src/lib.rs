//! Deterministic simulation of `czuk-log` clusters under injected faults.
//!
//! [`run`] starts a [`LocalCluster`] of [`Probe`] state machines on a
//! single-threaded tokio runtime with paused time, then lets simulated
//! clients propose and read through any running member, which forwards to
//! the primary when it is not the primary, while it crashes and restarts
//! members, cuts
//! them off, loses and delays messages and lets time pass. Every choice
//! follows from one `u64` seed, so a seed that breaks a guarantee breaks it
//! again on every run.
//!
//! At the end it heals the cluster, waits until every member has applied
//! the whole log and checks that:
//!
//! - every member applied the same commands at the same positions, with the
//!   same consensus time (G2), which never decreases;
//! - every command was applied at most once (G3);
//! - no command refused with a definite `Rejected` was applied;
//! - every acknowledged command was applied, at the position acknowledged
//!   (G1, G3);
//! - every read returned a prefix of the log holding every command
//!   acknowledged before the read started (G4).
//!
//! Disk corruption is not part of the simulation: a corrupted member stops,
//! by design, and that is covered by the tests of `czuk-log-raft`.

mod checker;
mod faults;
mod rng;
mod workload;

use std::fmt;
use std::num::NonZeroUsize;
use std::time::Duration;

use czuk_log::{ConsensusTime, Log, NodeId, Position, ProposeError, RequestNumber, SessionPolicy};
use czuk_log_conformance::Probe;
use czuk_log_raft::{LocalCluster, NetworkFaults, RaftLog};
use tokio::time::Instant;

pub use rng::SimRng;

use faults::{Fault, FaultPlan};
use workload::{Client, Observations, ObservedRead, Pending, command, describe};

/// How long the simulation waits for a primary or for a member to catch up.
const WAIT: Duration = Duration::from_secs(30);

/// Consensus time when the simulation starts: 2026-01-01T00:00:00Z.
const START_NANOS: u64 = 1_767_225_600_000_000_000;

/// What to simulate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// Every choice of the run follows from this seed.
    pub seed: u64,
    /// Number of client actions and faults.
    pub steps: u64,
    /// Number of voting members.
    pub nodes: u64,
    /// Number of clients.
    pub clients: u32,
}

impl Config {
    /// A run of `steps` steps from `seed`, with three members and three
    /// clients.
    pub const fn new(seed: u64, steps: u64) -> Self {
        Self {
            seed,
            steps,
            nodes: 3,
            clients: 3,
        }
    }
}

/// A run that kept every guarantee.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// The seed of the run.
    pub seed: u64,
    /// Commands acknowledged to clients.
    pub acknowledged: usize,
    /// Reads that succeeded.
    pub reads: usize,
    /// Faults injected.
    pub faults: usize,
    /// Commands in the final log.
    pub applied: usize,
    /// FNV-1a hash of the trace: equal for two runs of the same seed.
    pub trace_hash: u64,
    /// One line per event, in order.
    pub trace: Vec<String>,
}

/// A run that broke a guarantee, or could not finish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    /// The seed that reproduces it.
    pub seed: u64,
    /// What went wrong.
    pub message: String,
    /// One line per event, up to the failure.
    pub trace: Vec<String>,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "seed {}: {}", self.seed, self.message)
    }
}

impl std::error::Error for Violation {}

/// Runs one simulation on its own single-threaded runtime with paused time.
///
/// # Errors
///
/// Returns [`Violation`] if a guarantee is broken or the cluster does not
/// recover once the faults end.
///
/// # Panics
///
/// Panics if the tokio runtime cannot be built.
pub fn run(config: Config) -> Result<Report, Violation> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("tokio runtime")
        .block_on(Simulation::new(config).run())
}

struct Simulation {
    config: Config,
    rng: SimRng,
    plan: FaultPlan,
    clients: Vec<Client>,
    observations: Observations,
    faults: usize,
    trace: Vec<String>,
}

impl Simulation {
    fn new(config: Config) -> Self {
        Self {
            config,
            rng: SimRng::new(config.seed),
            plan: FaultPlan::new(config.nodes),
            clients: (0..config.clients).map(Client::new).collect(),
            observations: Observations::default(),
            faults: 0,
            trace: Vec::new(),
        }
    }

    async fn run(mut self) -> Result<Report, Violation> {
        let mut cluster = match self.start().await {
            Ok(cluster) => cluster,
            Err(message) => return Err(self.violation(message)),
        };
        for step in 0..self.config.steps {
            let result = if self.rng.percent(15) {
                self.fault(&mut cluster, step).await
            } else {
                self.client(&cluster, step).await;
                Ok(())
            };
            if let Err(message) = result {
                return Err(self.violation(message));
            }
        }
        let histories = match self.settle(&mut cluster).await {
            Ok(histories) => histories,
            Err(message) => return Err(self.violation(message)),
        };
        if let Err(message) = checker::check(&histories, &self.observations) {
            return Err(self.violation(message));
        }
        let applied = histories.first().map_or(0, |(_, history)| history.len());
        self.trace.push(format!("end: {applied} commands applied"));
        Ok(Report {
            seed: self.config.seed,
            acknowledged: self.observations.acknowledged.len(),
            reads: self.observations.reads.len(),
            faults: self.faults,
            applied,
            trace_hash: fnv1a(&self.trace),
            trace: self.trace,
        })
    }

    async fn start(&mut self) -> Result<LocalCluster<Probe>, String> {
        // Each member's clock is off by up to a second either way.
        let offsets: Vec<i64> = (0..self.config.nodes)
            .map(|_| i64::try_from(self.rng.below(2_001)).unwrap_or(0) - 1_000)
            .collect();
        let origin = Instant::now();
        let clock = move |node: NodeId| {
            let index = usize::try_from(node.get().saturating_sub(1)).unwrap_or(0);
            let offset = offsets.get(index).copied().unwrap_or(0) * 1_000_000;
            let elapsed = u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
            ConsensusTime::from_unix_nanos(
                START_NANOS
                    .saturating_add(elapsed)
                    .saturating_add_signed(offset),
            )
        };
        let policy = SessionPolicy::new(
            Duration::from_secs(60),
            NonZeroUsize::new(64).unwrap_or(NonZeroUsize::MIN),
        );
        let cluster = LocalCluster::<Probe>::builder()
            .size(self.config.nodes)
            .deterministic(self.rng.next_u64())
            .session_policy(policy)
            .snapshot_after(20)
            .node_clock(clock)
            .start(|_| Probe::new())
            .await
            .map_err(|error| error.to_string())?;
        self.trace
            .push(format!("start: {} members", self.config.nodes));
        Ok(cluster)
    }

    async fn fault(&mut self, cluster: &mut LocalCluster<Probe>, step: u64) -> Result<(), String> {
        let fault = self.plan.next(&mut self.rng);
        self.faults += 1;
        self.apply(cluster, fault).await?;
        self.trace.push(format!("{step}: fault {fault:?}"));
        Ok(())
    }

    async fn apply(&self, cluster: &mut LocalCluster<Probe>, fault: Fault) -> Result<(), String> {
        match fault {
            Fault::Isolate(node) => cluster.isolate(NodeId::new(node)),
            Fault::Heal => {
                for node in 1..=self.config.nodes {
                    cluster.reconnect(NodeId::new(node));
                }
            }
            Fault::Unreliable {
                loss_permille,
                max_delay,
            } => cluster.set_network_faults(NetworkFaults {
                loss_permille,
                max_delay,
            }),
            Fault::Reliable => cluster.set_network_faults(NetworkFaults::default()),
            Fault::Crash(node) => cluster
                .crash(NodeId::new(node))
                .await
                .map_err(|error| format!("crash of member {node} failed: {error}"))?,
            Fault::Restart(node) => cluster
                .restart(NodeId::new(node), Probe::new())
                .await
                .map_err(|error| format!("member {node} did not restart: {error}"))?,
            Fault::Advance(duration) => tokio::time::sleep(duration).await,
        }
        Ok(())
    }

    /// Where a client sends its next request: any running member, which
    /// forwards it to the primary when it is not the primary.
    fn target(&mut self, cluster: &LocalCluster<Probe>) -> Option<RaftLog<Probe>> {
        let members: Vec<&RaftLog<Probe>> = cluster.members().collect();
        if members.is_empty() {
            return None;
        }
        let index = self.rng.index(members.len());
        Some(members[index].clone())
    }

    async fn client(&mut self, cluster: &LocalCluster<Probe>, step: u64) {
        let index = self.rng.index(self.clients.len());
        let read = self.rng.percent(15);
        let Some(member) = self.target(cluster) else {
            self.trace.push(format!("{step}: c{index} finds no member"));
            return;
        };
        let to = member.node().get();
        if read {
            self.read(&member, index, step, to).await;
        } else {
            self.propose(&member, index, step, to).await;
        }
    }

    async fn read(&mut self, member: &RaftLog<Probe>, index: usize, step: u64, to: u64) {
        let acknowledged_before = self.observations.acknowledged.len();
        let line = match member.read(Vec::new()).await {
            Ok(answer) => match Probe::decode_history(&answer) {
                Some(history) => {
                    let commands: Vec<Vec<u8>> = history.into_iter().map(|a| a.command).collect();
                    let line = format!("read -> {} commands", commands.len());
                    self.observations.reads.push(ObservedRead {
                        acknowledged_before,
                        commands,
                    });
                    line
                }
                None => "read -> malformed answer".into(),
            },
            Err(error) => format!("read -> {error}"),
        };
        self.trace.push(format!("{step}: c{index} @{to} {line}"));
    }

    async fn propose(&mut self, member: &RaftLog<Probe>, index: usize, step: u64, to: u64) {
        let client = &mut self.clients[index];
        let Some(session) = client.session else {
            let line = match member.open_session().await {
                Ok(session) => {
                    client.session = Some(session);
                    client.next_request = 1;
                    format!("open -> s{}", session.get())
                }
                Err(error) => format!("open -> {error}"),
            };
            self.trace.push(format!("{step}: c{index} @{to} {line}"));
            return;
        };
        let pending = client.pending.get_or_insert_with(|| {
            let pending = Pending {
                session,
                request: RequestNumber::new(client.next_request),
                command: command(client.id, client.next_sequence),
                uncertain: false,
            };
            client.next_request += 1;
            client.next_sequence += 1;
            pending
        });
        let pending = pending.clone();
        let result = member
            .propose(pending.session, pending.request, pending.command.clone())
            .await;
        let what = format!(
            "propose {} s{}#{}",
            describe(&pending.command),
            pending.session.get(),
            pending.request.get()
        );
        let line = match result {
            Ok(committed) => {
                client.pending = None;
                self.observations
                    .acknowledged
                    .push((pending.command, committed.position));
                format!("{what} -> at {}", committed.position.get())
            }
            Err(ProposeError::UnknownSession) => {
                // The session expired: whether the command was applied is
                // not known, so it may appear at most once.
                client.pending = None;
                client.session = None;
                self.observations.abandoned.push(pending.command);
                format!("{what} -> unknown session")
            }
            Err(ProposeError::Rejected(reason)) if !pending.uncertain => {
                // A definite refusal: the command must never be applied.
                // The client gives it up and sends its next command with
                // the same request number.
                client.pending = None;
                client.next_request = pending.request.get();
                self.observations.rejected.push(pending.command);
                format!("{what} -> rejected: {reason}")
            }
            Err(error) => {
                // Either the outcome is unknown, or an earlier attempt's
                // was: retry the same request later.
                if let Some(pending) = client.pending.as_mut() {
                    pending.uncertain |= matches!(error, ProposeError::UnknownOutcome);
                }
                format!("{what} -> {error}")
            }
        };
        self.trace.push(format!("{step}: c{index} @{to} {line}"));
    }

    /// Ends every fault, writes one last command through the primary and
    /// waits until every member has applied it. Returns the history of each
    /// member.
    async fn settle(
        &mut self,
        cluster: &mut LocalCluster<Probe>,
    ) -> Result<Vec<(u64, Vec<czuk_log_conformance::Applied>)>, String> {
        let mut ending = vec![Fault::Heal, Fault::Reliable];
        if let Some(node) = self.plan.crashed() {
            ending.push(Fault::Restart(node));
        }
        for fault in ending {
            self.plan.record(fault);
            self.apply(cluster, fault).await?;
            self.trace.push(format!("settle: {fault:?}"));
        }

        let last = self.last_command(cluster).await?;
        self.trace
            .push(format!("settle: last command at {}", last.get()));
        let mut histories = Vec::new();
        for member in cluster.members() {
            let node = member.node().get();
            if !member.wait_applied(last, WAIT).await {
                return Err(format!("member {node} did not catch up to {}", last.get()));
            }
            let history = Probe::decode_history(&member.read_local(&[]))
                .ok_or_else(|| format!("member {node} returned a malformed history"))?;
            histories.push((node, history));
        }
        if histories.len() as u64 != self.config.nodes {
            return Err(format!(
                "{} of {} members are running",
                histories.len(),
                self.config.nodes
            ));
        }
        Ok(histories)
    }

    async fn last_command(&mut self, cluster: &LocalCluster<Probe>) -> Result<Position, String> {
        let command = command(u32::MAX, 0);
        let request = RequestNumber::new(1);
        let mut session = None;
        for _ in 0..20 {
            let primary = cluster
                .wait_for_primary(None, WAIT)
                .await
                .ok_or("no primary after the faults ended")?;
            let open = match session {
                Some(open) => open,
                None => match primary.open_session().await {
                    Ok(open) => *session.insert(open),
                    Err(_) => continue,
                },
            };
            match primary.propose(open, request, command.clone()).await {
                Ok(committed) => {
                    self.observations
                        .acknowledged
                        .push((command, committed.position));
                    return Ok(committed.position);
                }
                Err(ProposeError::UnknownSession) => {
                    return Err("the last session expired".into());
                }
                Err(_) => {}
            }
        }
        Err("the last command was not committed after the faults ended".into())
    }

    fn violation(&self, message: String) -> Violation {
        Violation {
            seed: self.config.seed,
            message,
            trace: self.trace.clone(),
        }
    }
}

/// FNV-1a over the trace lines, each followed by a newline.
fn fnv1a(lines: &[String]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for line in lines {
        for byte in line.bytes().chain(std::iter::once(b'\n')) {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv1a_matches_the_reference() {
        // FNV-1a 64 of "a\n".
        assert_eq!(fnv1a(&["a".to_string()]), 0x089b_dc07_b544_e7b2);
    }
}
