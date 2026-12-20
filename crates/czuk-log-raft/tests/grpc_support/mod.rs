//! Certificates made at test time and clusters of `GrpcNode`s on local
//! ports. Nothing secret is stored in the repository.

#![allow(dead_code, reason = "each test file uses part of the support")]

use std::time::Duration;

use czuk_log::{Log, NodeId, Role, SessionPolicy};
use czuk_log_conformance::Probe;
use czuk_log_raft::RaftLog;
use czuk_log_raft::grpc::{GrpcNode, TlsConfig};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};

pub const CLUSTER: &str = "test";
pub const WAIT: Duration = Duration::from_secs(20);

/// A certificate authority that signs members' certificates.
pub struct Authority {
    pub pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl Authority {
    pub fn new() -> Self {
        let key = KeyPair::generate().expect("ca key");
        let mut params = CertificateParams::new(Vec::<String>::new()).expect("ca params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let pem = params.self_signed(&key).expect("ca certificate").pem();
        Self {
            pem,
            issuer: Issuer::new(params, key),
        }
    }

    /// Certificates whose name is `name`, signed by this authority.
    pub fn sign(&self, name: &str) -> TlsConfig {
        let key = KeyPair::generate().expect("member key");
        let params = CertificateParams::new(vec![name.to_string()]).expect("member params");
        let certificate = params
            .signed_by(&key, &self.issuer)
            .expect("member certificate");
        TlsConfig::from_pem(self.pem.clone(), certificate.pem(), key.serialize_pem())
    }

    /// Certificates of member `node` of `cluster`.
    pub fn member(&self, cluster: &str, node: u64) -> TlsConfig {
        self.sign(&format!("node-{node}.{cluster}"))
    }
}

/// A local socket for a member to listen on.
pub fn listener() -> std::net::TcpListener {
    std::net::TcpListener::bind("127.0.0.1:0").expect("local port")
}

/// Starts `size` members of cluster `CLUSTER` on local ports and forms the
/// cluster. The first member applies to `probe`.
pub async fn start_cluster(
    size: u64,
    probe: Probe,
    policy: SessionPolicy,
    clock: impl Fn() -> czuk_log::ConsensusTime + Send + Sync + 'static,
    snapshot_after: Option<u64>,
) -> Vec<GrpcNode<Probe>> {
    let authority = Authority::new();
    let clock = std::sync::Arc::new(clock);
    let mut probe = Some(probe);
    let mut nodes = Vec::new();
    for node in 1..=size {
        let mut builder = GrpcNode::builder(NodeId::new(node), probe.take().unwrap_or_default())
            .cluster(CLUSTER)
            .listener(listener())
            .tls(authority.member(CLUSTER, node))
            .session_policy(policy)
            .clock({
                let clock = std::sync::Arc::clone(&clock);
                move || clock()
            });
        if let Some(entries) = snapshot_after {
            builder = builder.snapshot_after(entries);
        }
        nodes.push(builder.start().await.expect("member starts"));
    }
    let members: Vec<(NodeId, String)> = nodes
        .iter()
        .map(|node| (node.log().node(), node.local_addr().to_string()))
        .collect();
    nodes[0].initialize(members).await.expect("cluster forms");
    nodes
}

/// The primary of `nodes`, once one is elected and every member knows it.
pub async fn primary(nodes: &[GrpcNode<Probe>]) -> RaftLog<Probe> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let primaries: Vec<&RaftLog<Probe>> = nodes
            .iter()
            .map(GrpcNode::log)
            .filter(|log| log.status().role == Role::Primary)
            .collect();
        if let [primary] = primaries.as_slice() {
            let known = nodes.iter().all(|node| {
                let status = node.log().status();
                status.primary == Some(primary.node())
                    && matches!(status.role, Role::Primary | Role::Voter)
            });
            if known {
                return (*primary).clone();
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "no primary");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
