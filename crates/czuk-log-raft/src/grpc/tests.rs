//! Members refuse peers that do not belong to their cluster or do not speak
//! their protocol.

use czuk_log::format::FORMAT_VERSION;
use czuk_log::{NodeId, StateMachine};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tonic::Code;

use super::client::Peers;
use super::{GrpcNode, PROTOCOL_HEADER, PROTOCOL_VERSION, TlsConfig};
use crate::proto;
use crate::transport::Undelivered;

const CLUSTER: &str = "test";

fn versions() -> crate::transport::Versions {
    czuk_log::StateMachineVersion::new(1)..=czuk_log::StateMachineVersion::new(1)
}

#[derive(Default)]
struct Nothing;

impl StateMachine for Nothing {
    fn apply(&mut self, _: &czuk_log::ApplyContext, _: &[u8]) -> Vec<u8> {
        Vec::new()
    }
    fn query(&self, _: &[u8]) -> Vec<u8> {
        Vec::new()
    }
    fn snapshot(&self) -> Vec<u8> {
        Vec::new()
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), czuk_log::RestoreError> {
        Ok(())
    }
}

struct Authority {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl Authority {
    fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let pem = params.self_signed(&key).unwrap().pem();
        Self {
            pem,
            issuer: Issuer::new(params, key),
        }
    }

    fn sign(&self, name: &str) -> TlsConfig {
        let key = KeyPair::generate().unwrap();
        let certificate = CertificateParams::new(vec![name.to_string()])
            .unwrap()
            .signed_by(&key, &self.issuer)
            .unwrap();
        TlsConfig::from_pem(self.pem.clone(), certificate.pem(), key.serialize_pem())
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Member 1 of cluster `test`, and its address.
async fn member(authority: &Authority) -> (GrpcNode<Nothing>, String) {
    let node = GrpcNode::builder(NodeId::new(1), Nothing)
        .cluster(CLUSTER)
        .listen("127.0.0.1:0".parse().unwrap())
        .tls(authority.sign("node-1.test"))
        .start()
        .await
        .unwrap();
    let address = node.local_addr().to_string();
    (node, address)
}

#[test]
fn a_member_of_the_cluster_completes_the_handshake() {
    runtime().block_on(async {
        let authority = Authority::new();
        let (node, address) = member(&authority).await;
        let peers = Peers::new(2, CLUSTER.into(), authority.sign("node-2.test"), versions());
        assert!(peers.connect(1, &address).await.is_ok());
        node.shutdown().await.unwrap();
    });
}

#[test]
fn a_certificate_from_another_authority_is_refused() {
    runtime().block_on(async {
        let authority = Authority::new();
        let (node, address) = member(&authority).await;
        let stranger = Authority::new();
        let peers = Peers::new(2, CLUSTER.into(), stranger.sign("node-2.test"), versions());
        assert!(matches!(
            peers.connect(1, &address).await,
            Err(Undelivered::Refused(_))
        ));
        node.shutdown().await.unwrap();
    });
}

#[test]
fn a_member_of_another_cluster_is_refused() {
    runtime().block_on(async {
        let authority = Authority::new();
        let (node, address) = member(&authority).await;
        let peers = Peers::new(
            2,
            "other".into(),
            authority.sign("node-2.other"),
            versions(),
        );
        assert!(matches!(
            peers.connect(1, &address).await,
            Err(Undelivered::Refused(_))
        ));
        node.shutdown().await.unwrap();
    });
}

#[test]
fn a_member_cannot_speak_for_another() {
    runtime().block_on(async {
        let authority = Authority::new();
        let (node, address) = member(&authority).await;
        // A valid certificate of node 2, claiming to be node 3.
        let peers = Peers::new(3, CLUSTER.into(), authority.sign("node-2.test"), versions());
        let mut client = peers.open(1, &address).await.unwrap();
        let status = client
            .read_index(peers.request(proto::ReadIndexRequest {}))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
        node.shutdown().await.unwrap();
    });
}

#[test]
fn another_protocol_version_is_refused() {
    runtime().block_on(async {
        let authority = Authority::new();
        let (node, address) = member(&authority).await;
        let peers = Peers::new(2, CLUSTER.into(), authority.sign("node-2.test"), versions());
        let mut client = peers.open(1, &address).await.unwrap();
        let mut request = peers.request(proto::ReadIndexRequest {});
        request.metadata_mut().insert(
            PROTOCOL_HEADER,
            (PROTOCOL_VERSION + 1).to_string().parse().unwrap(),
        );
        let status = client.read_index(request).await.unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
        node.shutdown().await.unwrap();
    });
}

#[test]
fn another_format_version_is_refused_at_the_handshake() {
    runtime().block_on(async {
        let authority = Authority::new();
        let (node, address) = member(&authority).await;
        let peers = Peers::new(2, CLUSTER.into(), authority.sign("node-2.test"), versions());
        let mut client = peers.open(1, &address).await.unwrap();
        let hello = proto::Hello {
            protocol_version: PROTOCOL_VERSION,
            format_version: u32::from(FORMAT_VERSION) + 1,
            cluster: CLUSTER.into(),
            node: 2,
            min_state_machine_version: 1,
            max_state_machine_version: 1,
        };
        let status = client.handshake(peers.request(hello)).await.unwrap_err();
        assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
        node.shutdown().await.unwrap();
    });
}
