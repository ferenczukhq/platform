//! [`GrpcNode`]: one member of a cluster, in its own process, talking to
//! the others over gRPC with mutual TLS.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use czuk_log::replica::{Replica, system_clock};
use czuk_log::{ConsensusTime, NodeId, SessionPolicy, StateMachine};
use openraft::async_runtime::watch::WatchReceiver;
use openraft::{BasicNode, Config, Raft, SnapshotPolicy};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

use super::client::{GrpcNetwork, Peers};
use super::server::ReplicaService;
use super::tls::TlsConfig;
use crate::disk::Disk;
use crate::machine::Machine;
use crate::primary::{Clock, Endpoint};
use crate::proto::replica_server::ReplicaServer;
use crate::raft_log::RaftLog;

/// Error starting, initializing or stopping a [`GrpcNode`].
#[derive(Debug)]
pub struct GrpcError(String);

impl fmt::Display for GrpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "grpc node error: {}", self.0)
    }
}

impl std::error::Error for GrpcError {}

fn error(error: impl fmt::Display) -> GrpcError {
    GrpcError(error.to_string())
}

enum Listen {
    Address(SocketAddr),
    Listener(std::net::TcpListener),
}

/// Configures and starts a [`GrpcNode`].
pub struct GrpcNodeBuilder<S: StateMachine> {
    node: u64,
    state_machine: S,
    cluster: Option<String>,
    listen: Option<Listen>,
    tls: Option<TlsConfig>,
    session_policy: SessionPolicy,
    clock: Clock,
    snapshot_after: Option<u64>,
}

impl<S: StateMachine> GrpcNodeBuilder<S> {
    /// Name of the cluster. Members of different clusters refuse each
    /// other, and members' certificates carry it. Required.
    pub fn cluster(mut self, cluster: impl Into<String>) -> Self {
        self.cluster = Some(cluster.into());
        self
    }

    /// Address to listen on for the other members. This or
    /// [`listener`](Self::listener) is required.
    pub fn listen(mut self, address: SocketAddr) -> Self {
        self.listen = Some(Listen::Address(address));
        self
    }

    /// A socket already bound, to listen on for the other members.
    pub fn listener(mut self, listener: std::net::TcpListener) -> Self {
        self.listen = Some(Listen::Listener(listener));
        self
    }

    /// This member's certificates. Required.
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Expiry and table size of client sessions. Every member of a cluster
    /// must use the same policy. Default: [`SessionPolicy::default`].
    pub fn session_policy(mut self, policy: SessionPolicy) -> Self {
        self.session_policy = policy;
        self
    }

    /// Clock this member reads, as primary, to propose consensus time.
    /// Default: the system clock.
    pub fn clock(mut self, clock: impl Fn() -> ConsensusTime + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Takes a snapshot, and drops the log entries it covers, every
    /// `entries` applied entries. Default: openraft's policy.
    pub fn snapshot_after(mut self, entries: u64) -> Self {
        self.snapshot_after = Some(entries);
        self
    }

    /// Starts the member: its replica, with an empty log, and its gRPC
    /// server. The member joins a cluster when one member calls
    /// [`GrpcNode::initialize`] with it.
    ///
    /// # Errors
    ///
    /// Returns [`GrpcError`] if the cluster name, address or certificates
    /// are missing or invalid, or the address cannot be bound.
    pub async fn start(self) -> Result<GrpcNode<S>, GrpcError> {
        let cluster = self.cluster.ok_or_else(|| error("no cluster name"))?;
        let tls = self.tls.ok_or_else(|| error("no certificates"))?;
        let listener = match self
            .listen
            .ok_or_else(|| error("no address to listen on"))?
        {
            Listen::Address(address) => tokio::net::TcpListener::bind(address)
                .await
                .map_err(error)?,
            Listen::Listener(listener) => {
                listener.set_nonblocking(true).map_err(error)?;
                tokio::net::TcpListener::from_std(listener).map_err(error)?
            }
        };
        let local_addr = listener.local_addr().map_err(error)?;
        let server_tls = tls.server();

        let mut config = Config {
            cluster_name: cluster.clone(),
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            ..Config::default()
        };
        if let Some(entries) = self.snapshot_after {
            config.snapshot_policy = SnapshotPolicy::LogsSinceLast(entries);
            config.max_in_snapshot_log_to_keep = 0;
            config.purge_batch_size = 1;
        }
        let config = Arc::new(config.validate().map_err(error)?);

        let disk = Disk::default();
        let replica = Replica::new(self.state_machine, self.session_policy);
        let machine = Machine::recover(replica, Arc::clone(&disk.snapshot)).map_err(error)?;
        let peers = Peers::new(
            self.node,
            cluster.clone(),
            tls,
            machine.supported_versions(),
        );
        let raft = Raft::new(
            self.node,
            config,
            GrpcNetwork {
                peers: Arc::clone(&peers),
            },
            disk.log.clone(),
            machine.clone(),
        )
        .await
        .map_err(error)?;
        // Members' addresses live in the replicated membership.
        let metrics = raft.metrics();
        peers.set_addresses(Arc::new(move |node| {
            metrics
                .borrow_watched()
                .membership_config
                .membership()
                .get_node(&node)
                .map(|member| member.addr.clone())
        }));

        let endpoint = Endpoint::new(self.node, raft, self.clock, machine.clone());
        let service = ReplicaService {
            endpoint: endpoint.clone(),
            cluster,
        };
        let stop = Arc::new(Notify::new());
        let signal = Arc::clone(&stop);
        let server = Server::builder()
            .tls_config(server_tls)
            .map_err(error)?
            .add_service(ReplicaServer::new(service))
            .serve_with_incoming_shutdown(TcpIncoming::from(listener), async move {
                signal.notified().await;
            });
        let server = tokio::spawn(server);
        Ok(GrpcNode {
            log: RaftLog::new(endpoint, machine, Arc::new(peers)),
            local_addr,
            stop,
            server,
        })
    }
}

/// One member of a `czuk-log` cluster that talks to the other members over
/// gRPC with mutual TLS (ADR-0008).
///
/// Its log and snapshots are kept in memory for now. Dropping a `GrpcNode`
/// leaves the member running until the tokio runtime stops; call
/// [`shutdown`](Self::shutdown) to stop it.
pub struct GrpcNode<S: StateMachine> {
    log: RaftLog<S>,
    local_addr: SocketAddr,
    stop: Arc<Notify>,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl<S: StateMachine> GrpcNode<S> {
    /// Starts configuring member `node`, which applies committed commands
    /// to `state_machine`.
    pub fn builder(node: NodeId, state_machine: S) -> GrpcNodeBuilder<S> {
        GrpcNodeBuilder {
            node: node.get(),
            state_machine,
            cluster: None,
            listen: None,
            tls: None,
            session_policy: SessionPolicy::default(),
            clock: Arc::new(system_clock),
            snapshot_after: None,
        }
    }

    /// The member's log: products propose and read through it.
    pub fn log(&self) -> &RaftLog<S> {
        &self.log
    }

    /// The address the member listens on.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Forms a new cluster of `members`, each with the address the others
    /// reach it at, this member included. Call it on one member only, once.
    ///
    /// # Errors
    ///
    /// Returns [`GrpcError`] if this member already belongs to a cluster.
    pub async fn initialize(
        &self,
        members: impl IntoIterator<Item = (NodeId, String)>,
    ) -> Result<(), GrpcError> {
        let members: BTreeMap<u64, BasicNode> = members
            .into_iter()
            .map(|(node, address)| (node.get(), BasicNode::new(address)))
            .collect();
        self.log.raft.initialize(members).await.map_err(error)
    }

    /// Stops the member: its replica and its server.
    ///
    /// # Errors
    ///
    /// Returns [`GrpcError`] if the replica or the server stopped with an
    /// error.
    pub async fn shutdown(self) -> Result<(), GrpcError> {
        self.log.raft.shutdown().await.map_err(error)?;
        self.stop.notify_one();
        self.server.await.map_err(error)?.map_err(error)
    }
}
