//! openraft type configuration and conversions to the storage format.

use std::collections::{BTreeMap, BTreeSet};
use std::io;

use czuk_log::format::{EntryKind, EntryRecord, FormatError, MembershipRecord, NodeAddress};
use czuk_log::replica::Outcome;
use czuk_log::{ConsensusTime, Epoch, NodeId, Position};
use openraft::BasicNode;
use openraft::entry::RaftEntry;
use openraft::vote::leader_id_std::CommittedLeaderId;

/// What a primary proposes: an entry kind and the consensus time the
/// primary read from its clock. Replicas decide the effective consensus time
/// when they apply the entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proposal {
    /// Consensus time proposed by the primary.
    pub consensus_time: ConsensusTime,
    /// An open session, command or upgrade.
    pub kind: EntryKind,
}

impl std::fmt::Display for Proposal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.kind {
            EntryKind::OpenSession => "open session".to_string(),
            EntryKind::Command {
                session, request, ..
            } => format!("command {request} of session {session}"),
            EntryKind::Upgrade(version) => format!("upgrade to version {version}"),
            other => format!("{other:?}"),
        };
        write!(f, "{kind} at {}", self.consensus_time)
    }
}

openraft::declare_raft_types!(
    /// openraft types of a `czuk-log` cluster.
    pub TypeConfig:
        D = Proposal,
        R = Outcome,
        NodeId = u64,
        Node = BasicNode,
        Term = u64,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
        AsyncRuntime = crate::runtime::Runtime,
);

pub(crate) type Entry = <TypeConfig as openraft::RaftTypeConfig>::Entry;
pub(crate) type CommittedId = CommittedLeaderId<u64>;
pub(crate) type LogId = openraft::LogId<CommittedId>;
pub(crate) type Membership = openraft::Membership<u64, BasicNode>;
pub(crate) type StoredMembership = openraft::StoredMembership<CommittedId, Membership>;
pub(crate) type SnapshotMeta = openraft::storage::SnapshotMeta<CommittedId, Membership>;
pub(crate) type Snapshot = openraft::storage::Snapshot<CommittedId, Membership, Vec<u8>>;
pub(crate) type Payload = openraft::EntryPayload<Proposal, Membership>;

pub(crate) fn log_id(epoch: Epoch, position: Position) -> LogId {
    LogId::new(CommittedLeaderId::new(epoch.get()), position.get())
}

pub(crate) fn epoch_of(log_id: &LogId) -> Epoch {
    Epoch::new(log_id.leader_id.term)
}

/// Converts an openraft entry to the stored record.
pub(crate) fn to_record(entry: &Entry) -> EntryRecord {
    let log_id = entry.log_id();
    let (consensus_time, kind) = match &entry.payload {
        Payload::Normal(proposal) => (proposal.consensus_time, proposal.kind.clone()),
        Payload::Blank => (ConsensusTime::default(), EntryKind::Blank),
        Payload::Membership(membership) => (
            ConsensusTime::default(),
            EntryKind::Membership(to_membership_record(membership)),
        ),
    };
    EntryRecord {
        position: Position::new(log_id.index),
        epoch: epoch_of(&log_id),
        consensus_time,
        kind,
    }
}

/// Converts a stored record back to an openraft entry.
pub(crate) fn from_record(record: EntryRecord) -> Result<Entry, FormatError> {
    let payload = match record.kind {
        EntryKind::Blank => Payload::Blank,
        EntryKind::Membership(membership) => {
            Payload::Membership(from_membership_record(&membership)?)
        }
        kind => Payload::Normal(Proposal {
            consensus_time: record.consensus_time,
            kind,
        }),
    };
    Ok(Entry {
        log_id: log_id(record.epoch, record.position),
        payload,
    })
}

pub(crate) fn to_membership_record(membership: &Membership) -> MembershipRecord {
    MembershipRecord {
        configs: membership
            .get_joint_config()
            .iter()
            .map(|config| config.iter().copied().map(NodeId::new).collect())
            .collect(),
        nodes: membership
            .nodes()
            .map(|(&node, info)| NodeAddress {
                node: NodeId::new(node),
                address: info.addr.clone(),
            })
            .collect(),
    }
}

pub(crate) fn from_membership_record(record: &MembershipRecord) -> Result<Membership, FormatError> {
    let configs: Vec<BTreeSet<u64>> = record
        .configs
        .iter()
        .map(|config| config.iter().map(|node| node.get()).collect())
        .collect();
    let nodes: BTreeMap<u64, BasicNode> = record
        .nodes
        .iter()
        .map(|node| (node.node.get(), BasicNode::new(node.address.clone())))
        .collect();
    Membership::new(configs, nodes)
        .map_err(|_| FormatError::Malformed("a voter has no member entry"))
}

/// Converts a storage format error to the I/O error openraft expects.
pub(crate) fn invalid_data(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
