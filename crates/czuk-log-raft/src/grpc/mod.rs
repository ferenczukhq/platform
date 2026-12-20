//! Members in separate processes, talking to each other over gRPC on
//! HTTP/2 with mutual TLS (ADR-0008).
//!
//! Each member serves the `czuk_log.v1.Replica` service, defined in
//! `proto/czuk_log/v1/replica.proto` and described in
//! `docs/design/czuk-log-replica-protocol.md`. Members shake hands once per
//! connection and check the protocol version, the storage format version,
//! the cluster and each other's certificates; any mismatch makes the peer
//! unreachable.

mod client;
mod convert;
mod node;
mod server;
mod tls;

pub use node::{GrpcError, GrpcNode, GrpcNodeBuilder};
pub use tls::TlsConfig;

/// Version of the replica protocol. Members with different versions refuse
/// each other.
pub const PROTOCOL_VERSION: u32 = 1;

pub(crate) const PROTOCOL_HEADER: &str = "czuk-protocol";
pub(crate) const CLUSTER_HEADER: &str = "czuk-cluster";
pub(crate) const NODE_HEADER: &str = "czuk-node";

#[cfg(test)]
mod tests;
