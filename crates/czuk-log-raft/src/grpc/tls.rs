//! Mutual TLS between replicas: certificates signed by the cluster's
//! certificate authority, and identities bound to node ids.

use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
use x509_parser::prelude::{FromDer, GeneralName, X509Certificate};

/// The certificates of one member, in PEM.
///
/// Every member of a cluster trusts one certificate authority. A member's
/// certificate must name it, as a DNS subject alternative name, as
/// `node-<id>.<cluster>`: members check that name on both sides of every
/// connection, so that one member cannot speak for another.
#[derive(Clone)]
pub struct TlsConfig {
    ca: Vec<u8>,
    certificate: Vec<u8>,
    key: Vec<u8>,
}

impl std::fmt::Debug for TlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The private key is never printed.
        f.debug_struct("TlsConfig").finish_non_exhaustive()
    }
}

impl TlsConfig {
    /// The cluster's certificate authority, this member's certificate
    /// (with its chain, if any) and its private key, all in PEM.
    pub fn from_pem(
        ca: impl Into<Vec<u8>>,
        certificate: impl Into<Vec<u8>>,
        key: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            ca: ca.into(),
            certificate: certificate.into(),
            key: key.into(),
        }
    }

    fn identity(&self) -> Identity {
        Identity::from_pem(&self.certificate, &self.key)
    }

    fn ca(&self) -> Certificate {
        Certificate::from_pem(&self.ca)
    }

    /// Server side: present this member's certificate and require a client
    /// certificate signed by the cluster's authority.
    pub(crate) fn server(&self) -> ServerTlsConfig {
        ServerTlsConfig::new()
            .identity(self.identity())
            .client_ca_root(self.ca())
    }

    /// Client side, connecting to `target`: present this member's
    /// certificate and accept only the certificate of `target`.
    pub(crate) fn client(&self, cluster: &str, target: u64) -> ClientTlsConfig {
        ClientTlsConfig::new()
            .ca_certificate(self.ca())
            .identity(self.identity())
            .domain_name(server_name(cluster, target))
    }
}

/// The name a member's certificate carries.
pub(crate) fn server_name(cluster: &str, node: u64) -> String {
    format!("node-{node}.{cluster}")
}

/// Whether the DER certificate `leaf` names `node` of `cluster`.
pub(crate) fn names_node(leaf: &[u8], cluster: &str, node: u64) -> bool {
    let Ok((_, certificate)) = X509Certificate::from_der(leaf) else {
        return false;
    };
    let expected = server_name(cluster, node);
    let Ok(Some(names)) = certificate.subject_alternative_name() else {
        return false;
    };
    names.value.general_names.iter().any(
        |name| matches!(name, GeneralName::DNSName(dns) if dns.eq_ignore_ascii_case(&expected)),
    )
}
