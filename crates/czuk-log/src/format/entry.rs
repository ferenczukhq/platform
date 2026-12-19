//! Log entry frames.

use super::{
    CHECKSUM_LEN, FormatError, MembershipRecord, Reader, Writer, check_header, len_u32, to_usize,
    verify_checksum,
};
use crate::{ConsensusTime, Epoch, Position, RequestNumber, SessionId, StateMachineVersion};

/// Magic number of an entry frame.
const MAGIC: &[u8; 4] = b"CZLE";

/// Size of the fixed part of an entry frame, before the payload.
const HEADER_LEN: usize = 36;

const OPEN_SESSION: u8 = 1;
const COMMAND: u8 = 2;
const UPGRADE: u8 = 3;
const BLANK: u8 = 4;
const MEMBERSHIP: u8 = 5;

/// What a log entry records.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EntryKind {
    /// A client session was opened.
    OpenSession,
    /// A product command, proposed in a client session.
    Command {
        /// Session that proposed the command.
        session: SessionId,
        /// Request number of the command within the session.
        request: RequestNumber,
        /// The command, opaque to `czuk-log`.
        command: Vec<u8>,
    },
    /// A state machine upgrade: commands after this entry use `version`.
    Upgrade(StateMachineVersion),
    /// An entry with no content, written by a new primary to commit the
    /// entries of earlier epochs.
    Blank,
    /// A change of cluster membership.
    Membership(MembershipRecord),
}

/// A log entry as stored.
///
/// Encoded as a `CZLE` frame: a fixed 36-byte header (magic, format
/// version, kind, a reserved byte, position, epoch, consensus time and
/// payload length), the payload, and a CRC32C checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryRecord {
    /// Position of the entry in the log.
    pub position: Position,
    /// Epoch of the primary that ordered the entry.
    pub epoch: Epoch,
    /// Consensus time assigned to the entry.
    pub consensus_time: ConsensusTime,
    /// What the entry records.
    pub kind: EntryKind,
}

impl EntryRecord {
    /// Encodes the entry as a frame.
    ///
    /// # Errors
    ///
    /// Returns [`FormatError::TooLarge`] if the payload does not fit in a
    /// frame (4 GiB).
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        let mut payload = Writer::new();
        let kind = match &self.kind {
            EntryKind::OpenSession => OPEN_SESSION,
            EntryKind::Command {
                session,
                request,
                command,
            } => {
                payload.u128(session.get());
                payload.u64(request.get());
                payload.bytes(command);
                COMMAND
            }
            EntryKind::Upgrade(version) => {
                payload.u32(version.get());
                UPGRADE
            }
            EntryKind::Blank => BLANK,
            EntryKind::Membership(membership) => {
                membership.encode_into(&mut payload)?;
                MEMBERSHIP
            }
        };
        let payload = payload.0;

        let mut frame = Writer::new();
        frame.bytes(MAGIC);
        frame.u16(super::FORMAT_VERSION);
        frame.u8(kind);
        frame.u8(0);
        frame.u64(self.position.get());
        frame.u64(self.epoch.get());
        frame.u64(self.consensus_time.as_unix_nanos());
        frame.u32(len_u32(payload.len(), "entry payload")?);
        frame.bytes(&payload);
        Ok(frame.seal())
    }

    /// Decodes a buffer that holds exactly one frame.
    ///
    /// # Errors
    ///
    /// Returns a [`FormatError`] if the frame is corrupted, truncated, of an
    /// unknown version or kind, or followed by other bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let (record, len) = Self::decode_prefix(bytes)?;
        if len == bytes.len() {
            Ok(record)
        } else {
            Err(FormatError::Malformed("bytes after the entry frame"))
        }
    }

    /// Decodes the frame at the start of `bytes` and returns it with its
    /// length, so that a sequence of frames can be read one after another.
    ///
    /// # Errors
    ///
    /// Returns a [`FormatError`] if the first frame is corrupted, truncated,
    /// or of an unknown version or kind.
    pub fn decode_prefix(bytes: &[u8]) -> Result<(Self, usize), FormatError> {
        let mut header = Reader(bytes);
        check_header(&mut header, MAGIC)?;
        let kind = header.u8()?;
        let reserved = header.u8()?;
        let position = Position::new(header.u64()?);
        let epoch = Epoch::new(header.u64()?);
        let consensus_time = ConsensusTime::from_unix_nanos(header.u64()?);
        let payload_len = to_usize(u64::from(header.u32()?))?;

        let frame_len = HEADER_LEN
            .checked_add(payload_len)
            .and_then(|len| len.checked_add(CHECKSUM_LEN))
            .ok_or(FormatError::Truncated)?;
        let frame = bytes.get(..frame_len).ok_or(FormatError::Truncated)?;
        let body = verify_checksum(frame)?;
        if reserved != 0 {
            return Err(FormatError::Malformed("reserved byte is not zero"));
        }

        let mut payload = Reader(&body[HEADER_LEN..]);
        let kind = match kind {
            OPEN_SESSION => EntryKind::OpenSession,
            COMMAND => EntryKind::Command {
                session: SessionId::new(payload.u128()?),
                request: RequestNumber::new(payload.u64()?),
                command: payload.take(payload.0.len())?.to_vec(),
            },
            UPGRADE => EntryKind::Upgrade(StateMachineVersion::new(payload.u32()?)),
            BLANK => EntryKind::Blank,
            MEMBERSHIP => EntryKind::Membership(MembershipRecord::decode_from(&mut payload)?),
            other => return Err(FormatError::UnknownEntryKind(other)),
        };
        payload.finish()?;

        let record = Self {
            position,
            epoch,
            consensus_time,
            kind,
        };
        Ok((record, frame_len))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::crc32c;

    fn records() -> Vec<EntryRecord> {
        let base = |position, kind| EntryRecord {
            position: Position::new(position),
            epoch: Epoch::new(3),
            consensus_time: ConsensusTime::from_unix_nanos(1_000 + position),
            kind,
        };
        vec![
            base(1, EntryKind::OpenSession),
            base(
                2,
                EntryKind::Command {
                    session: SessionId::new(1),
                    request: RequestNumber::new(1),
                    command: b"put k v".to_vec(),
                },
            ),
            base(
                3,
                EntryKind::Command {
                    session: SessionId::new(u128::MAX),
                    request: RequestNumber::new(u64::MAX),
                    command: Vec::new(),
                },
            ),
            base(4, EntryKind::Upgrade(StateMachineVersion::new(2))),
            base(5, EntryKind::Blank),
            base(
                6,
                EntryKind::Membership(MembershipRecord {
                    configs: vec![
                        vec![crate::NodeId::new(1), crate::NodeId::new(2)],
                        vec![crate::NodeId::new(2), crate::NodeId::new(3)],
                    ],
                    nodes: vec![
                        crate::format::NodeAddress {
                            node: crate::NodeId::new(1),
                            address: "replica-1:7000".into(),
                        },
                        crate::format::NodeAddress {
                            node: crate::NodeId::new(4),
                            address: String::new(),
                        },
                    ],
                }),
            ),
        ]
    }

    /// Recomputes the checksum of a frame after a test changed it.
    fn reseal(frame: &mut [u8]) {
        let split = frame.len() - 4;
        let checksum = crc32c(&frame[..split]);
        frame[split..].copy_from_slice(&checksum.to_le_bytes());
    }

    #[test]
    fn records_round_trip() {
        for record in records() {
            let frame = record.encode().unwrap();
            assert_eq!(EntryRecord::decode(&frame), Ok(record));
        }
    }

    #[test]
    fn frames_can_be_read_one_after_another() {
        let mut stream = Vec::new();
        for record in records() {
            stream.extend(record.encode().unwrap());
        }
        let mut rest = &stream[..];
        let mut decoded = Vec::new();
        while !rest.is_empty() {
            let (record, len) = EntryRecord::decode_prefix(rest).unwrap();
            decoded.push(record);
            rest = &rest[len..];
        }
        assert_eq!(decoded, records());
    }

    #[test]
    fn header_layout_is_stable() {
        let frame = records()[0].encode().unwrap();
        assert_eq!(frame.len(), HEADER_LEN + CHECKSUM_LEN);
        assert_eq!(&frame[0..4], b"CZLE");
        assert_eq!(&frame[4..6], &1_u16.to_le_bytes());
        assert_eq!(frame[6], OPEN_SESSION);
        assert_eq!(&frame[8..16], &1_u64.to_le_bytes());
        assert_eq!(&frame[32..36], &0_u32.to_le_bytes());
    }

    #[test]
    fn every_single_bit_flip_is_detected() {
        for record in records() {
            let frame = record.encode().unwrap();
            for bit in 0..frame.len() * 8 {
                let mut corrupted = frame.clone();
                corrupted[bit / 8] ^= 1 << (bit % 8);
                assert!(
                    EntryRecord::decode(&corrupted).is_err(),
                    "bit {bit} of {record:?} flipped undetected"
                );
            }
        }
    }

    #[test]
    fn every_truncation_is_detected() {
        for record in records() {
            let frame = record.encode().unwrap();
            for len in 0..frame.len() {
                assert!(EntryRecord::decode(&frame[..len]).is_err());
            }
        }
    }

    #[test]
    fn trailing_bytes_are_rejected() {
        let mut frame = records()[1].encode().unwrap();
        frame.push(0);
        assert!(matches!(
            EntryRecord::decode(&frame),
            Err(FormatError::Malformed(_))
        ));
    }

    #[test]
    fn unknown_version_and_kind_are_rejected_even_with_a_valid_checksum() {
        let frame = records()[0].encode().unwrap();

        let mut version = frame.clone();
        version[4..6].copy_from_slice(&2_u16.to_le_bytes());
        reseal(&mut version);
        assert_eq!(
            EntryRecord::decode(&version),
            Err(FormatError::UnsupportedVersion(2))
        );

        let mut kind = frame.clone();
        kind[6] = 9;
        reseal(&mut kind);
        assert_eq!(
            EntryRecord::decode(&kind),
            Err(FormatError::UnknownEntryKind(9))
        );

        let mut reserved = frame;
        reserved[7] = 1;
        reseal(&mut reserved);
        assert!(matches!(
            EntryRecord::decode(&reserved),
            Err(FormatError::Malformed(_))
        ));
    }

    #[test]
    fn payload_must_match_its_kind() {
        let mut frame = records()[3].encode().unwrap();
        frame[6] = OPEN_SESSION;
        reseal(&mut frame);
        assert!(matches!(
            EntryRecord::decode(&frame),
            Err(FormatError::Malformed(_))
        ));
    }
}
