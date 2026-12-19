//! An in-process network: replicas call each other's openraft handles
//! directly. Nodes can be isolated and reconnected, for tests.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};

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

type Vote = <TypeConfig as openraft::RaftTypeConfig>::Vote;
type RaftOf<S> = Raft<TypeConfig, Machine<S>>;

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
    nodes: BTreeMap<u64, RaftOf<S>>,
    isolated: BTreeSet<u64>,
}

impl<S: StateMachine> Router<S> {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(RouterInner {
                nodes: BTreeMap::new(),
                isolated: BTreeSet::new(),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, RouterInner<S>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn add(&self, node: u64, raft: RaftOf<S>) {
        self.lock().nodes.insert(node, raft);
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

    /// The handle of `target`, if `source` can reach it.
    fn route(&self, source: u64, target: u64) -> Result<RaftOf<S>, Unreachable<TypeConfig>> {
        let inner = self.lock();
        if inner.isolated.contains(&source) || inner.isolated.contains(&target) {
            return Err(unreachable(format!(
                "node {source} cannot reach node {target}"
            )));
        }
        inner
            .nodes
            .get(&target)
            .cloned()
            .ok_or_else(|| unreachable(format!("node {target} is unknown")))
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
    fn route(&self) -> Result<RaftOf<S>, Unreachable<TypeConfig>> {
        self.router.route(self.source, self.target)
    }
}

impl<S: StateMachine> RaftNetworkV2<TypeConfig> for Connection<S> {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.route()?;
        raft.append_entries(rpc)
            .await
            .map_err(|error| RPCError::Unreachable(unreachable(error.to_string())))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.route()?;
        raft.vote(rpc)
            .await
            .map_err(|error| RPCError::Unreachable(unreachable(error.to_string())))
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        _cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let raft = self.route()?;
        raft.install_full_snapshot(vote, snapshot)
            .await
            .map_err(|error| StreamingError::Unreachable(unreachable(error.to_string())))
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let raft = self.route()?;
        raft.handle_transfer_leader(req)
            .await
            .map_err(|error| RPCError::Unreachable(unreachable(error.to_string())))
    }
}
