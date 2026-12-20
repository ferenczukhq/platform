//! The `Replica` service one member serves to the others.

use czuk_log::StateMachine;
use czuk_log::format::FORMAT_VERSION;
use tonic::{Request, Response, Status, Streaming};

use super::convert::{
    Malformed, append_request_from, append_result_to, entry_kind_from, membership_answer_to,
    membership_change_from, read_answer_to, snapshot_meta_from, snapshot_response_to,
    transfer_request_from, transfer_response_to, vote_request_from, vote_response_to,
    write_answer_to,
};
use super::tls::names_node;
use super::{CLUSTER_HEADER, NODE_HEADER, PROTOCOL_HEADER, PROTOCOL_VERSION};
use crate::config::Snapshot;
use crate::primary::Endpoint;
use crate::proto;
use crate::proto::replica_server::Replica;

/// Largest snapshot a member accepts: 4 GiB, the largest the storage
/// format can describe.
const MAX_SNAPSHOT: u64 = 4 << 30;

pub(crate) struct ReplicaService<S: StateMachine> {
    pub(crate) endpoint: Endpoint<S>,
    pub(crate) cluster: String,
}

fn malformed(error: Malformed) -> Status {
    Status::invalid_argument(error.to_string())
}

fn stopped(error: impl std::fmt::Display) -> Status {
    Status::unavailable(format!("member stopped: {error}"))
}

impl<S: StateMachine> ReplicaService<S> {
    /// Checks the protocol version and cluster in the metadata, and that the
    /// client's certificate names the node it claims to be. Returns that
    /// node.
    fn authorize<T>(&self, request: &Request<T>) -> Result<u64, Status> {
        let header = |name: &str| {
            request
                .metadata()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| Status::failed_precondition(format!("missing {name}")))
        };
        let protocol = header(PROTOCOL_HEADER)?;
        if protocol != PROTOCOL_VERSION.to_string() {
            return Err(Status::failed_precondition(format!(
                "protocol version {protocol} is not {PROTOCOL_VERSION}"
            )));
        }
        let cluster = header(CLUSTER_HEADER)?;
        if cluster != self.cluster {
            return Err(Status::failed_precondition(format!(
                "cluster {cluster} is not {}",
                self.cluster
            )));
        }
        let node: u64 = header(NODE_HEADER)?
            .parse()
            .map_err(|_| Status::failed_precondition("node is not a number"))?;
        let certificates = request
            .peer_certs()
            .ok_or_else(|| Status::unauthenticated("no client certificate"))?;
        let leaf = certificates
            .first()
            .ok_or_else(|| Status::unauthenticated("no client certificate"))?;
        if !names_node(leaf, &self.cluster, node) {
            return Err(Status::permission_denied(format!(
                "the client certificate does not name node {node}"
            )));
        }
        Ok(node)
    }
}

#[tonic::async_trait]
impl<S: StateMachine> Replica for ReplicaService<S> {
    async fn handshake(
        &self,
        request: Request<proto::Hello>,
    ) -> Result<Response<proto::Hello>, Status> {
        let node = self.authorize(&request)?;
        let hello = request.into_inner();
        if hello.min_state_machine_version > hello.max_state_machine_version
            || hello.protocol_version != PROTOCOL_VERSION
            || hello.format_version != u32::from(FORMAT_VERSION)
            || hello.cluster != self.cluster
            || hello.node != node
        {
            return Err(Status::failed_precondition(format!(
                "incompatible peer: {hello:?}"
            )));
        }
        let versions = self.endpoint.supported_versions();
        Ok(Response::new(proto::Hello {
            protocol_version: PROTOCOL_VERSION,
            format_version: u32::from(FORMAT_VERSION),
            cluster: self.cluster.clone(),
            node: self.endpoint.node,
            min_state_machine_version: versions.start().get(),
            max_state_machine_version: versions.end().get(),
        }))
    }

    async fn append_entries(
        &self,
        request: Request<proto::AppendEntriesRequest>,
    ) -> Result<Response<proto::AppendEntriesResponse>, Status> {
        self.authorize(&request)?;
        let rpc = append_request_from(request.into_inner()).map_err(malformed)?;
        let result = self
            .endpoint
            .raft
            .append_entries(rpc)
            .await
            .map_err(stopped)?;
        Ok(Response::new(append_result_to(&result)))
    }

    async fn vote(
        &self,
        request: Request<proto::VoteRequest>,
    ) -> Result<Response<proto::VoteResponse>, Status> {
        self.authorize(&request)?;
        let rpc = vote_request_from(request.get_ref()).map_err(malformed)?;
        let response = self.endpoint.raft.vote(rpc).await.map_err(stopped)?;
        Ok(Response::new(vote_response_to(&response)))
    }

    async fn install_snapshot(
        &self,
        request: Request<Streaming<proto::SnapshotChunk>>,
    ) -> Result<Response<proto::SnapshotResponse>, Status> {
        use proto::snapshot_chunk::Part;
        self.authorize(&request)?;
        let mut stream = request.into_inner();
        let Some(Part::Meta(meta)) = stream.message().await?.and_then(|chunk| chunk.part) else {
            return Err(Status::invalid_argument(
                "a snapshot stream starts with its metadata",
            ));
        };
        let (vote, meta) = snapshot_meta_from(&meta).map_err(malformed)?;
        let mut data = Vec::new();
        while let Some(chunk) = stream.message().await? {
            match chunk.part {
                Some(Part::Data(bytes)) => {
                    if (data.len() + bytes.len()) as u64 > MAX_SNAPSHOT {
                        return Err(Status::resource_exhausted("snapshot too large"));
                    }
                    data.extend_from_slice(&bytes);
                }
                _ => return Err(Status::invalid_argument("metadata sent twice")),
            }
        }
        let response = self
            .endpoint
            .raft
            .install_full_snapshot(
                vote,
                Snapshot {
                    meta,
                    snapshot: data,
                },
            )
            .await
            .map_err(stopped)?;
        Ok(Response::new(snapshot_response_to(&response)))
    }

    async fn forward_write(
        &self,
        request: Request<proto::ForwardWriteRequest>,
    ) -> Result<Response<proto::ForwardWriteResponse>, Status> {
        self.authorize(&request)?;
        let kind = entry_kind_from(request.get_ref()).map_err(malformed)?;
        let answer = self.endpoint.write(kind).await;
        Ok(Response::new(write_answer_to(&answer)))
    }

    async fn read_index(
        &self,
        request: Request<proto::ReadIndexRequest>,
    ) -> Result<Response<proto::ReadIndexResponse>, Status> {
        self.authorize(&request)?;
        let answer = self.endpoint.read_index().await;
        Ok(Response::new(read_answer_to(&answer)))
    }

    async fn transfer_leader(
        &self,
        request: Request<proto::TransferLeaderRequest>,
    ) -> Result<Response<proto::TransferLeaderResponse>, Status> {
        self.authorize(&request)?;
        let rpc = transfer_request_from(request.get_ref()).map_err(malformed)?;
        let response = self
            .endpoint
            .raft
            .handle_transfer_leader(rpc)
            .await
            .map_err(stopped)?;
        Ok(Response::new(transfer_response_to(&response)))
    }

    async fn forward_membership(
        &self,
        request: Request<proto::MembershipRequest>,
    ) -> Result<Response<proto::MembershipResponse>, Status> {
        self.authorize(&request)?;
        let change = membership_change_from(request.get_ref()).map_err(malformed)?;
        let answer = self.endpoint.change(change).await;
        Ok(Response::new(membership_answer_to(&answer)))
    }
}
