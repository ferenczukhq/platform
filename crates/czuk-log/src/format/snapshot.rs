//! Snapshot envelopes.

use super::{
    FormatError, MembershipState, Reader, Writer, check_header, len_u32, len_u64, to_usize,
    verify_checksum,
};
use crate::{
    Committed, ConsensusTime, Epoch, Position, RequestNumber, SessionId, StateMachineVersion,
};

/// Magic number of a snapshot frame.
const MAGIC: &[u8; 4] = b"CZLS";

/// A client session at the snapshot's position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRecord {
    /// The session.
    pub session: SessionId,
    /// Last request number applied in the session (0 if none).
    pub last_request: RequestNumber,
    /// Consensus time of the session's last activity.
    pub last_activity: ConsensusTime,
    /// Result of the last request, returned again on a retry.
    pub last_result: Option<Committed>,
}

/// Everything needed to resume a log at a position, as one portable unit.
///
/// Encoded as a `CZLS` frame: magic, format version, a reserved `u16`,
/// position, epoch, last consensus time, state machine version, the
/// membership, the client sessions, the product's state, and a CRC32C
/// checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEnvelope {
    /// Last position included in the snapshot.
    pub position: Position,
    /// Epoch of the entry at `position`.
    pub epoch: Epoch,
    /// Consensus time of the entry at `position`.
    pub consensus_time: ConsensusTime,
    /// State machine version in force at `position`.
    pub state_machine_version: StateMachineVersion,
    /// Membership in force at `position`.
    pub membership: MembershipState,
    /// Client sessions, in ascending session order.
    pub sessions: Vec<SessionRecord>,
    /// The product's state, from
    /// [`StateMachine::snapshot`](crate::StateMachine::snapshot).
    pub state: Vec<u8>,
}

impl SnapshotEnvelope {
    /// Encodes the envelope as a frame.
    ///
    /// # Errors
    ///
    /// Returns [`FormatError::TooLarge`] if a list has more than `u32::MAX`
    /// items, or a session response or member address is longer than
    /// 4 GiB.
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        let mut frame = Writer::new();
        frame.bytes(MAGIC);
        frame.u16(super::FORMAT_VERSION);
        frame.u16(0);
        frame.u64(self.position.get());
        frame.u64(self.epoch.get());
        frame.u64(self.consensus_time.as_unix_nanos());
        frame.u32(self.state_machine_version.get());

        self.membership.encode_into(&mut frame)?;

        frame.u32(len_u32(self.sessions.len(), "session table")?);
        for session in &self.sessions {
            frame.u128(session.session.get());
            frame.u64(session.last_request.get());
            frame.u64(session.last_activity.as_unix_nanos());
            match &session.last_result {
                None => frame.u8(0),
                Some(result) => {
                    frame.u8(1);
                    frame.u64(result.position.get());
                    frame.u32(len_u32(result.response.len(), "session response")?);
                    frame.bytes(&result.response);
                }
            }
        }

        frame.u64(len_u64(self.state.len(), "product state")?);
        frame.bytes(&self.state);
        Ok(frame.seal())
    }

    /// Decodes a buffer that holds exactly one envelope.
    ///
    /// # Errors
    ///
    /// Returns a [`FormatError`] if the envelope is corrupted, truncated, of
    /// an unknown version, or inconsistent.
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        check_header(&mut Reader(bytes), MAGIC)?;
        let body = verify_checksum(bytes)?;

        let mut reader = Reader(body);
        check_header(&mut reader, MAGIC)?;
        if reader.u16()? != 0 {
            return Err(FormatError::Malformed("reserved field is not zero"));
        }
        let position = Position::new(reader.u64()?);
        let epoch = Epoch::new(reader.u64()?);
        let consensus_time = ConsensusTime::from_unix_nanos(reader.u64()?);
        let state_machine_version = StateMachineVersion::new(reader.u32()?);

        let membership = MembershipState::decode_from(&mut reader)?;

        let mut sessions = Vec::new();
        for _ in 0..reader.u32()? {
            let session = SessionId::new(reader.u128()?);
            let last_request = RequestNumber::new(reader.u64()?);
            let last_activity = ConsensusTime::from_unix_nanos(reader.u64()?);
            let last_result = match reader.u8()? {
                0 => None,
                1 => {
                    let position = Position::new(reader.u64()?);
                    let len = to_usize(u64::from(reader.u32()?))?;
                    Some(Committed::new(position, reader.take(len)?.to_vec()))
                }
                _ => return Err(FormatError::Malformed("invalid session result flag")),
            };
            sessions.push(SessionRecord {
                session,
                last_request,
                last_activity,
                last_result,
            });
        }

        let state_len = to_usize(reader.u64()?)?;
        let state = reader.take(state_len)?.to_vec();
        reader.finish()?;

        Ok(Self {
            position,
            epoch,
            consensus_time,
            state_machine_version,
            membership,
            sessions,
            state,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NodeId;
    use crate::format::{MembershipRecord, NodeAddress, crc32c};

    fn envelope() -> SnapshotEnvelope {
        SnapshotEnvelope {
            position: Position::new(42),
            epoch: Epoch::new(3),
            consensus_time: ConsensusTime::from_unix_nanos(9_000),
            state_machine_version: StateMachineVersion::new(2),
            membership: MembershipState {
                log_id: Some((Epoch::new(1), Position::new(2))),
                membership: MembershipRecord {
                    configs: vec![vec![NodeId::new(1), NodeId::new(2), NodeId::new(3)]],
                    nodes: vec![
                        NodeAddress {
                            node: NodeId::new(1),
                            address: "a".into(),
                        },
                        NodeAddress {
                            node: NodeId::new(4),
                            address: "b".into(),
                        },
                    ],
                },
            },
            sessions: vec![
                SessionRecord {
                    session: SessionId::new(1),
                    last_request: RequestNumber::new(0),
                    last_activity: ConsensusTime::from_unix_nanos(10),
                    last_result: None,
                },
                SessionRecord {
                    session: SessionId::new(7),
                    last_request: RequestNumber::new(5),
                    last_activity: ConsensusTime::from_unix_nanos(8_000),
                    last_result: Some(Committed::new(Position::new(40), b"ok".to_vec())),
                },
            ],
            state: b"product state".to_vec(),
        }
    }

    fn reseal(frame: &mut [u8]) {
        let split = frame.len() - 4;
        let checksum = crc32c(&frame[..split]);
        frame[split..].copy_from_slice(&checksum.to_le_bytes());
    }

    #[test]
    fn envelope_round_trips() {
        let frame = envelope().encode().unwrap();
        assert_eq!(SnapshotEnvelope::decode(&frame), Ok(envelope()));

        let empty = SnapshotEnvelope {
            membership: MembershipState::default(),
            sessions: Vec::new(),
            state: Vec::new(),
            ..envelope()
        };
        assert_eq!(
            SnapshotEnvelope::decode(&empty.encode().unwrap()),
            Ok(empty)
        );
    }

    #[test]
    fn every_single_bit_flip_is_detected() {
        let frame = envelope().encode().unwrap();
        for bit in 0..frame.len() * 8 {
            let mut corrupted = frame.clone();
            corrupted[bit / 8] ^= 1 << (bit % 8);
            assert!(
                SnapshotEnvelope::decode(&corrupted).is_err(),
                "bit {bit} flipped undetected"
            );
        }
    }

    #[test]
    fn every_truncation_is_detected() {
        let frame = envelope().encode().unwrap();
        for len in 0..frame.len() {
            assert!(SnapshotEnvelope::decode(&frame[..len]).is_err());
        }
    }

    #[test]
    fn inconsistent_contents_are_rejected_even_with_a_valid_checksum() {
        let frame = envelope().encode().unwrap();

        let mut version = frame.clone();
        version[4..6].copy_from_slice(&9_u16.to_le_bytes());
        reseal(&mut version);
        assert_eq!(
            SnapshotEnvelope::decode(&version),
            Err(FormatError::UnsupportedVersion(9))
        );

        let mut flag = frame.clone();
        let membership_flag = 4 + 2 + 2 + 8 + 8 + 8 + 4;
        flag[membership_flag] = 7;
        reseal(&mut flag);
        assert!(matches!(
            SnapshotEnvelope::decode(&flag),
            Err(FormatError::Malformed(_))
        ));

        let mut address = frame.clone();
        let first_address = membership_flag + 1 + 8 + 8 + 4 + 4 + 3 * 8 + 4 + 8 + 4;
        assert_eq!(address[first_address], b'a');
        address[first_address] = 0xFF;
        reseal(&mut address);
        assert!(matches!(
            SnapshotEnvelope::decode(&address),
            Err(FormatError::Malformed(_))
        ));

        let mut extra = frame[..frame.len() - 4].to_vec();
        extra.push(0);
        extra.extend_from_slice(&[0; 4]);
        reseal(&mut extra);
        assert!(matches!(
            SnapshotEnvelope::decode(&extra),
            Err(FormatError::Malformed(_))
        ));
    }

    #[test]
    fn entry_frames_are_not_snapshots() {
        let entry = crate::format::EntryRecord {
            position: Position::new(1),
            epoch: Epoch::new(1),
            consensus_time: ConsensusTime::from_unix_nanos(1),
            kind: crate::format::EntryKind::OpenSession,
        };
        assert_eq!(
            SnapshotEnvelope::decode(&entry.encode().unwrap()),
            Err(FormatError::BadMagic)
        );
    }
}
