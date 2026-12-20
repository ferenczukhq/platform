//! Connections from one member to the others: openraft's messages and
//! client requests forwarded to the primary.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use czuk_log::format::{EntryKind, FORMAT_VERSION};
use czuk_log::replica::Outcome;
use czuk_log::{MembershipError, ProposeError, ReadError, StateMachineVersion};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, RaftNetworkV2};
use tonic::transport::{Channel, Endpoint as TonicEndpoint};
use tonic::{Code, Request, Status};

use super::convert::{
    append_request_to, append_result_from, entry_kind_to, membership_answer_from,
    membership_change_to, read_answer_from, snapshot_meta_to, snapshot_response_from,
    transfer_request_to, transfer_response_from, vote_request_to, vote_response_from,
    write_answer_from,
};
use super::tls::TlsConfig;
use super::{CLUSTER_HEADER, NODE_HEADER, PROTOCOL_HEADER, PROTOCOL_VERSION};
use crate::config::{Snapshot, TypeConfig};
use crate::primary::{Attempt, MembershipChange, ReadIndex};
use crate::proto;
use crate::proto::replica_client::ReplicaClient;
use crate::transport::{Reply, Transport, Undelivered, Versions};

type Vote = <TypeConfig as openraft::RaftTypeConfig>::Vote;

/// How long a forwarded request may take: longer than the primary's own
/// quorum timeout, so that the primary answers first.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
/// Snapshots travel in chunks of this size.
const SNAPSHOT_CHUNK: usize = 1 << 20;

/// Finds a member's address in the cluster's membership.
pub(crate) type AddressBook = Arc<dyn Fn(u64) -> Option<String> + Send + Sync>;

/// The connections of one member to the others, shared by openraft's
/// network and the forwarding of client requests.
pub(crate) struct Peers {
    node: u64,
    cluster: String,
    tls: TlsConfig,
    /// State machine versions this member's binary supports.
    versions: Versions,
    addresses: Mutex<Option<AddressBook>>,
    connections: Mutex<BTreeMap<u64, (String, ReplicaClient<Channel>)>>,
}

impl Peers {
    pub(crate) fn new(node: u64, cluster: String, tls: TlsConfig, versions: Versions) -> Arc<Self> {
        Arc::new(Self {
            node,
            cluster,
            tls,
            versions,
            addresses: Mutex::new(None),
            connections: Mutex::new(BTreeMap::new()),
        })
    }

    /// Sets where to look up members' addresses for forwarded requests.
    pub(crate) fn set_addresses(&self, addresses: AddressBook) {
        *lock(&self.addresses) = Some(addresses);
    }

    fn address(&self, node: u64) -> Option<String> {
        lock(&self.addresses).as_ref().and_then(|book| book(node))
    }

    /// Adds the protocol metadata to a message.
    pub(crate) fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        let metadata = request.metadata_mut();
        let mut insert = |name: &'static str, value: String| {
            if let Ok(value) = value.parse() {
                metadata.insert(name, value);
            }
        };
        insert(PROTOCOL_HEADER, PROTOCOL_VERSION.to_string());
        insert(CLUSTER_HEADER, self.cluster.clone());
        insert(NODE_HEADER, self.node.to_string());
        request
    }

    /// A client for `target` at `address` that has completed the handshake.
    pub(crate) async fn connect(
        &self,
        target: u64,
        address: &str,
    ) -> Result<ReplicaClient<Channel>, Undelivered> {
        let known = lock(&self.connections)
            .get(&target)
            .filter(|(known, _)| known == address)
            .map(|(_, client)| client.clone());
        if let Some(client) = known {
            return Ok(client);
        }
        let (client, _) = self.shake_hands(target, address).await?;
        lock(&self.connections).insert(target, (address.to_string(), client.clone()));
        Ok(client)
    }

    /// Opens a new connection to `target` at `address` and completes the
    /// handshake. Returns the connection and what `target` said about
    /// itself.
    pub(crate) async fn shake_hands(
        &self,
        target: u64,
        address: &str,
    ) -> Result<(ReplicaClient<Channel>, proto::Hello), Undelivered> {
        let incompatible = |reason: String| {
            Undelivered::Incompatible(format!("node {target} at {address}: {reason}"))
        };
        let mut client = self.open(target, address).await?;
        let hello = proto::Hello {
            protocol_version: PROTOCOL_VERSION,
            format_version: u32::from(FORMAT_VERSION),
            cluster: self.cluster.clone(),
            node: self.node,
            min_state_machine_version: self.versions.start().get(),
            max_state_machine_version: self.versions.end().get(),
        };
        let answer = client
            .handshake(self.request(hello))
            .await
            .map_err(|status| match status.code() {
                Code::FailedPrecondition => incompatible(status.message().to_string()),
                _ => Undelivered::Refused(format!(
                    "node {target} at {address}: {}",
                    status.message()
                )),
            })?
            .into_inner();
        if answer.protocol_version != PROTOCOL_VERSION
            || answer.format_version != u32::from(FORMAT_VERSION)
            || answer.cluster != self.cluster
            || answer.node != target
            || answer.min_state_machine_version > answer.max_state_machine_version
        {
            return Err(incompatible(format!("incompatible peer: {answer:?}")));
        }
        Ok((client, answer))
    }

    /// A TLS connection to `target` at `address`, before the handshake.
    pub(crate) async fn open(
        &self,
        target: u64,
        address: &str,
    ) -> Result<ReplicaClient<Channel>, Undelivered> {
        let refused =
            |reason: String| Undelivered::Refused(format!("node {target} at {address}: {reason}"));
        let channel = TonicEndpoint::from_shared(format!("https://{address}"))
            .map_err(|error| refused(error.to_string()))?
            .tls_config(self.tls.client(&self.cluster, target))
            .map_err(|error| refused(error.to_string()))?
            .connect_timeout(CONNECT_TIMEOUT)
            .connect()
            .await
            .map_err(|error| refused(format!("{error:?}")))?;
        Ok(ReplicaClient::new(channel))
    }

    /// Sends one message to `target` and returns its answer, or why none
    /// came back.
    async fn call<T, F>(
        &self,
        target: u64,
        address: Option<String>,
        send: impl FnOnce(ReplicaClient<Channel>) -> F,
    ) -> Result<T, Undelivered>
    where
        F: Future<Output = Result<T, Status>>,
    {
        let address = address
            .or_else(|| self.address(target))
            .ok_or_else(|| Undelivered::Refused(format!("no address for node {target}")))?;
        let client = self.connect(target, &address).await?;
        send(client).await.map_err(|status| {
            // Reconnect, and shake hands again, on the next message.
            lock(&self.connections).remove(&target);
            undelivered(target, &status)
        })
    }
}

fn versions_of(hello: &proto::Hello) -> Versions {
    StateMachineVersion::new(hello.min_state_machine_version)
        ..=StateMachineVersion::new(hello.max_state_machine_version)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What a failed call says about the message.
fn undelivered(target: u64, status: &Status) -> Undelivered {
    let reason = format!("node {target}: {}: {}", status.code(), status.message());
    match status.code() {
        // The receiver speaks another protocol, or is in another cluster.
        Code::FailedPrecondition => Undelivered::Incompatible(reason),
        // The receiver refused the message before handling it.
        Code::PermissionDenied | Code::Unauthenticated | Code::InvalidArgument => {
            Undelivered::Refused(reason)
        }
        // The message may have been handled.
        _ => Undelivered::Lost(reason),
    }
}

fn unreachable(error: impl std::fmt::Display) -> Unreachable<TypeConfig> {
    Unreachable::new(&std::io::Error::other(error.to_string()))
}

impl Transport for Arc<Peers> {
    fn forward_write(
        &self,
        _source: u64,
        target: u64,
        kind: EntryKind,
    ) -> Reply<Result<Outcome, Attempt<ProposeError>>> {
        let peers = Arc::clone(self);
        Box::pin(async move {
            let message = entry_kind_to(kind).map_err(|error| Undelivered::Refused(error.0))?;
            let mut request = peers.request(message);
            request.set_timeout(FORWARD_TIMEOUT);
            let response = peers
                .call(target, None, |mut client| async move {
                    client.forward_write(request).await
                })
                .await?;
            write_answer_from(response.get_ref())
                .map_err(|error| Undelivered::Lost(error.to_string()))
        })
    }

    fn read_index(
        &self,
        _source: u64,
        target: u64,
    ) -> Reply<Result<ReadIndex, Attempt<ReadError>>> {
        let peers = Arc::clone(self);
        Box::pin(async move {
            let mut request = peers.request(proto::ReadIndexRequest {});
            request.set_timeout(FORWARD_TIMEOUT);
            let response = peers
                .call(target, None, |mut client| async move {
                    client.read_index(request).await
                })
                .await?;
            read_answer_from(response.get_ref())
                .map_err(|error| Undelivered::Lost(error.to_string()))
        })
    }

    fn forward_membership(
        &self,
        _source: u64,
        target: u64,
        change: MembershipChange,
    ) -> Reply<Result<(), Attempt<MembershipError>>> {
        let peers = Arc::clone(self);
        Box::pin(async move {
            let mut request = peers.request(membership_change_to(&change));
            request.set_timeout(FORWARD_TIMEOUT);
            let response = peers
                .call(target, None, |mut client| async move {
                    client.forward_membership(request).await
                })
                .await?;
            membership_answer_from(response.get_ref())
                .map_err(|error| Undelivered::Lost(error.to_string()))
        })
    }

    fn probe(&self, _source: u64, target: u64, address: String) -> Reply<Versions> {
        let peers = Arc::clone(self);
        Box::pin(async move {
            let (_, hello) = peers.shake_hands(target, &address).await?;
            Ok(versions_of(&hello))
        })
    }

    /// Shakes hands again, on a new connection, so that a member restarted
    /// with another binary answers for the binary it runs now.
    fn supported_versions(&self, _source: u64, target: u64) -> Reply<Versions> {
        let peers = Arc::clone(self);
        Box::pin(async move {
            let address = peers
                .address(target)
                .ok_or_else(|| Undelivered::Refused(format!("no address for node {target}")))?;
            let (_, hello) = peers.shake_hands(target, &address).await?;
            Ok(versions_of(&hello))
        })
    }
}

/// openraft's network factory over gRPC.
pub(crate) struct GrpcNetwork {
    pub(crate) peers: Arc<Peers>,
}

impl RaftNetworkFactory<TypeConfig> for GrpcNetwork {
    type Network = GrpcConnection;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        GrpcConnection {
            peers: Arc::clone(&self.peers),
            target,
            address: node.addr.clone(),
        }
    }
}

/// openraft's messages from one member to another, over gRPC.
pub(crate) struct GrpcConnection {
    peers: Arc<Peers>,
    target: u64,
    address: String,
}

impl GrpcConnection {
    async fn call<T, F>(
        &self,
        option: &RPCOption,
        send: impl FnOnce(ReplicaClient<Channel>, Duration) -> F,
    ) -> Result<T, Unreachable<TypeConfig>>
    where
        F: Future<Output = Result<T, Status>>,
    {
        let ttl = option.hard_ttl();
        self.peers
            .call(self.target, Some(self.address.clone()), |client| {
                send(client, ttl)
            })
            .await
            .map_err(unreachable)
    }
}

impl RaftNetworkV2<TypeConfig> for GrpcConnection {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let message = append_request_to(&rpc).map_err(|e| RPCError::Unreachable(unreachable(e)))?;
        let peers = Arc::clone(&self.peers);
        let response = self
            .call(&option, |mut client, ttl| async move {
                let mut request = peers.request(message);
                request.set_timeout(ttl);
                client.append_entries(request).await
            })
            .await
            .map_err(RPCError::Unreachable)?;
        append_result_from(response.get_ref()).map_err(|e| RPCError::Unreachable(unreachable(e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let message = vote_request_to(&rpc);
        let peers = Arc::clone(&self.peers);
        let response = self
            .call(&option, |mut client, ttl| async move {
                let mut request = peers.request(message);
                request.set_timeout(ttl);
                client.vote(request).await
            })
            .await
            .map_err(RPCError::Unreachable)?;
        vote_response_from(response.get_ref()).map_err(|e| RPCError::Unreachable(unreachable(e)))
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote,
        snapshot: Snapshot,
        _cancel: impl Future<Output = ReplicationClosed> + openraft::OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        use proto::snapshot_chunk::Part;
        let mut chunks = vec![proto::SnapshotChunk {
            part: Some(Part::Meta(snapshot_meta_to(&vote, &snapshot.meta))),
        }];
        chunks.extend(
            snapshot
                .snapshot
                .chunks(SNAPSHOT_CHUNK)
                .map(|data| proto::SnapshotChunk {
                    part: Some(Part::Data(data.to_vec())),
                }),
        );
        let peers = Arc::clone(&self.peers);
        let response = self
            .call(&option, |mut client, ttl| async move {
                let mut request = peers.request(futures_util::stream::iter(chunks));
                request.set_timeout(ttl);
                client.install_snapshot(request).await
            })
            .await
            .map_err(StreamingError::Unreachable)?;
        snapshot_response_from(response.get_ref())
            .map_err(|e| StreamingError::Unreachable(unreachable(e)))
    }

    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        let message = transfer_request_to(&rpc);
        let peers = Arc::clone(&self.peers);
        let response = self
            .call(&option, |mut client, ttl| async move {
                let mut request = peers.request(message);
                request.set_timeout(ttl);
                client.transfer_leader(request).await
            })
            .await
            .map_err(RPCError::Unreachable)?;
        transfer_response_from(response.get_ref())
            .map_err(|e| RPCError::Unreachable(unreachable(e)))
    }
}
