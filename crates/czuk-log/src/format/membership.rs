//! Cluster membership, as stored in membership entries and snapshots.

use super::{FormatError, Reader, Writer, len_u32, to_usize};
use crate::{Epoch, NodeId, Position};

/// A member of the cluster and the address other members reach it at.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeAddress {
    /// The member.
    pub node: NodeId,
    /// How other members reach it; the format depends on the transport.
    pub address: String,
}

/// A membership configuration.
///
/// `configs` holds the voter sets whose majorities must agree: one set
/// normally, two during a joint-consensus change. Every node in `nodes` that
/// is in no voter set is a follower (it receives the log but does not vote).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct MembershipRecord {
    /// Voter sets, each in ascending node order.
    pub configs: Vec<Vec<NodeId>>,
    /// Every member with its address, in ascending node order.
    pub nodes: Vec<NodeAddress>,
}

/// The membership in force at a snapshot, with the position of the entry
/// that set it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct MembershipState {
    /// Epoch and position of the membership entry, or `None` if the
    /// membership was never written to the log.
    pub log_id: Option<(Epoch, Position)>,
    /// The membership configuration.
    pub membership: MembershipRecord,
}

impl MembershipRecord {
    pub(super) fn encode_into(&self, out: &mut Writer) -> Result<(), FormatError> {
        out.u32(len_u32(self.configs.len(), "voter set list")?);
        for config in &self.configs {
            out.u32(len_u32(config.len(), "voter set")?);
            for node in config {
                out.u64(node.get());
            }
        }
        out.u32(len_u32(self.nodes.len(), "member list")?);
        for node in &self.nodes {
            out.u64(node.node.get());
            out.u32(len_u32(node.address.len(), "member address")?);
            out.bytes(node.address.as_bytes());
        }
        Ok(())
    }

    pub(super) fn decode_from(reader: &mut Reader<'_>) -> Result<Self, FormatError> {
        let mut configs = Vec::new();
        for _ in 0..reader.u32()? {
            let mut config = Vec::new();
            for _ in 0..reader.u32()? {
                config.push(NodeId::new(reader.u64()?));
            }
            configs.push(config);
        }
        let mut nodes = Vec::new();
        for _ in 0..reader.u32()? {
            let node = NodeId::new(reader.u64()?);
            let len = to_usize(u64::from(reader.u32()?))?;
            let address = String::from_utf8(reader.take(len)?.to_vec())
                .map_err(|_| FormatError::Malformed("member address is not UTF-8"))?;
            nodes.push(NodeAddress { node, address });
        }
        Ok(Self { configs, nodes })
    }
}

impl MembershipState {
    pub(super) fn encode_into(&self, out: &mut Writer) -> Result<(), FormatError> {
        match self.log_id {
            None => out.u8(0),
            Some((epoch, position)) => {
                out.u8(1);
                out.u64(epoch.get());
                out.u64(position.get());
            }
        }
        self.membership.encode_into(out)
    }

    pub(super) fn decode_from(reader: &mut Reader<'_>) -> Result<Self, FormatError> {
        let log_id = match reader.u8()? {
            0 => None,
            1 => Some((Epoch::new(reader.u64()?), Position::new(reader.u64()?))),
            _ => return Err(FormatError::Malformed("invalid membership log id flag")),
        };
        let membership = MembershipRecord::decode_from(reader)?;
        Ok(Self { log_id, membership })
    }
}
