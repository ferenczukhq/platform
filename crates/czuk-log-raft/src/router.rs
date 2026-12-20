//! An in-process network: replicas call each other's openraft handles
//! directly, and members forward client requests to the primary. For tests
//! and simulations, members can be isolated, and messages can be lost or
//! delayed.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use czuk_log::StateMachine;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Raft, RaftNetworkV2};

use crate::config::{Snapshot, TypeConfig};
use crate::machine::Machine;
use czuk_log::format::EntryKind;
use czuk_log::replica::Outcome;
use czuk_log::{MembershipError, ProposeError, ReadError};

use crate::primary::{Attempt, Endpoint, MembershipChange, ReadIndex};
use crate::rng::SplitMix64;
use crate::transport::{Reply, Transport, Undelivered, Versions};

type Vote = <TypeConfig as openraft::RaftTypeConfig>::Vote;
type RaftOf<S> = Raft<TypeConfig, Machine<S>>;

/// Faults the in-process network injects into messages between members.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NetworkFaults {
    /// Chance, in thousandths, that a message is lost. Half of the losses
    /// drop the request before it is delivered; the other half drop the
    /// reply after the receiver handled the request.
    pub loss_permille: u16,
    /// Each delivered message is delayed by a random time up to this one.
    pub max_delay: Duration,
}

/// Routes messages between the replicas of one process.
pub(crate) struct Router<S: StateMachine> {
    inner: Arc<Mutex<RouterInner<S>>>,
}

impl<S: StateMachine> Clone for Router<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct RouterInner<S: StateMachine> {
    nodes: BTreeMap<u64, Endpoint<S>>,
    isolated: BTreeSet<u64>,
    faults: NetworkFaults,
    rng: SplitMix64,
}

/// Where and how one message is delivered.
struct Route<S: StateMachine> {
    endpoint: Endpoint<S>,
    delay: Duration,
    lose_reply: bool,
}

impl<S: StateMachine> Router<S> {
    /// A router whose random faults follow from `seed`.
    pub(crate) fn new(seed: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(RouterInner {
                nodes: BTreeMap::new(),
                isolated: BTreeSet::new(),
                faults: NetworkFaults::default(),
                rng: SplitMix64::new(seed),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, RouterInner<S>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn add(&self, node: u64, endpoint: Endpoint<S>) {
        self.lock().nodes.insert(node, endpoint);
    }

    pub(crate) fn remove(&self, node: u64) {
        self.lock().nodes.remove(&node);
    }

    pub(crate) fn set_faults(&self, faults: NetworkFaults) {
        self.lock().faults = faults;
    }

    pub(crate) fn isolate(&self, node: u64) {
        self.lock().isolated.insert(node);
    }

    pub(crate) fn reconnect(&self, node: u64) {
        self.lock().isolated.remove(&node);
    }

    /// A network factory for the replica `source`.
    pub(crate) fn network(&self, source: u64) -> Network<S> {
        Network {
            router: self.clone(),
            source,
        }
    }

    /// How a message from `source` reaches `target`, if it does.
    fn route(&self, source: u64, target: u64) -> Result<Route<S>, Undelivered> {
        let mut inner = self.lock();
        if inner.isolated.contains(&source) || inner.isolated.contains(&target) {
            return Err(Undelivered::Refused(format!(
                "node {source} cannot reach node {target}"
            )));
        }
        let endpoint = inner
            .nodes
            .get(&target)
            .cloned()
            .ok_or_else(|| Undelivered::Refused(format!("node {target} is down")))?;
        let faults = inner.faults;
        let lost = faults.loss_permille > 0 && inner.rng.chance(faults.loss_permille);
        let lose_reply = lost && inner.rng.below(2) == 0;
        if lost && !lose_reply {
            return Err(Undelivered::Lost(format!(
                "message from node {source} to node {target} lost"
            )));
        }
        let delay = match u64::try_from(faults.max_delay.as_millis()) {
            Ok(max) if max > 0 => Duration::from_millis(inner.rng.below(max + 1)),
            _ => Duration::ZERO,
        };
        Ok(Route {
            endpoint,
            delay,
            lose_reply,
        })
    }

    /// Delivers one message from `source` to `target`: waits for the
    /// simulated delay, lets `handle` run on the receiver, and may still
    /// lose the reply.
    async fn deliver<T, F>(
        &self,
        source: u64,
        target: u64,
        handle: impl FnOnce(Endpoint<S>) -> F,
    ) -> Result<T, Undelivered>
    where
        F: Future<Output = T>,
    {
        let route = self.route(source, target)?;
        if !route.delay.is_zero() {
            tokio::time::sleep(route.delay).await;
        }
        let reply = handle(route.endpoint).await;
        if route.lose_reply {
            return Err(Undelivered::Lost(format!(
                "reply from node {target} to node {source} lost"
            )));
        }
        Ok(reply)
    }
}

impl<S: StateMachine> Transport for Router<S> {
    fn forward_write(
        &self,
        source: u64,
        target: u64,
        kind: EntryKind,
    ) -> Reply<Result<Outcome, Attempt<ProposeError>>> {
        let router = self.clone();
        Box::pin(async move {
            router
                .deliver(source, target, |primary| async move {
                    primary.write(kind).await
                })
                .await
        })
    }

    fn read_index(&self, source: u64, target: u64) -> Reply<Result<ReadIndex, Attempt<ReadError>>> {
        let router = self.clone();
        Box::pin(async move {
            router
                .deliver(source, target, |primary| async move {
                    primary.read_index().await
                })
                .await
        })
    }

    fn forward_membership(
        &self,
        source: u64,
        target: u64,
        change: MembershipChange,
    ) -> Reply<Result<(), Attempt<MembershipError>>> {
        let router = self.clone();
        Box::pin(async move {
            router
                .deliver(source, target, |primary| async move {
                    primary.change(change).await
                })
                .await
        })
    }

    /// In process, a member can be reached once it runs; its address is
    /// not used.
    fn probe(&self, source: u64, target: u64, _address: String) -> Reply<Versions> {
        self.supported_versions(source, target)
    }

    fn supported_versions(&self, source: u64, target: u64) -> Reply<Versions> {
        let router = self.clone();
        Box::pin(async move {
            router
                .deliver(source, target, |member| async move {
                    member.supported_versions()
                })
                .await
        })
    }
}

fn unreachable(message: impl Into<String>) -> Unreachable<TypeConfig> {
    let error = std::io::Error::other(message.into());
    Unreachable::new(&error)
}

/// Creates connections from one replica to the others.
pub(crate) struct Network<S: StateMachine> {
    router: Router<S>,
    source: u64,
}

impl<S: StateMachine> RaftNetworkFactory<TypeConfig> for Network<S> {
    type Network = Connection<S>;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> Self::Network {
        Connection {
            router: self.router.clone(),
            source: self.source,
            target,
        }
    }
}

/// A connection from one replica to another.
pub(crate) struct Connection<S: StateMachine> {
    router: Router<S>,
    source: u64,
    target: u64,
}

impl<S: StateMachine> Connection<S> {
    /// Delivers one openraft message to the target's openraft handle.
    async fn deliver<T, E, F>(
        &self,
        send: impl FnOnce(RaftOf<S>) -> F,
    ) -> Result<T, Unreachable<TypeConfig>>
    where
        F: Future<Output = Result<T, E>>,
        E: std::fmt::Display,
    {
        self.router
            .deliver(self.source, self.target, |endpoint| send(endpoint.raft))
            .await
            .map_err(|undelivered| unreachable(undelivered.to_string()))?
            .map_err(|error| unreachable(error.to_string()))
    }
}

impl<S: StateMachine> RaftNetworkV2<TypeConfig> for Connection<S> {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        self.deliver(|raft| async move { raft.append_entries(rpc).await })
            .await
            .map_err(RPCError::Unreachable)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.deliver(|raft| async move { raft.vote(rpc).await })
            .await
            .map_err(RPCError::Unreachable)
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        _cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        self.deliver(|raft| async move { raft.install_full_snapshot(vote, snapshot).await })
            .await
            .map_err(StreamingError::Unreachable)
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.deliver(|raft| async move { raft.handle_transfer_leader(req).await })
            .await
            .map_err(RPCError::Unreachable)
    }
}
