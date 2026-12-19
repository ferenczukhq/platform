//! The storage format of `czuk-log`, version 1.
//!
//! Everything that an implementation of [`Log`](crate::Log) persists is
//! encoded with this module: log entries as [`EntryRecord`] frames and
//! snapshots as [`SnapshotEnvelope`] frames. The format belongs to
//! `czuk-log`, not to the consensus library, so that upgrading or replacing
//! the consensus library does not change what is on disk.
//!
//! This module is for implementations of [`Log`](crate::Log) and for tools;
//! products do not need it.
//!
//! Every frame starts with a magic number and the format version and ends
//! with a CRC32C checksum of all the bytes before it. Integers are
//! little-endian. Decoding fails with a [`FormatError`] on any wrong magic,
//! unknown version or kind, truncation, checksum mismatch or leftover bytes;
//! corrupted data is never returned.
//!
//! The byte-level specification is in
//! [`docs/design/czuk-log-storage-format.md`](https://github.com/ferenczukhq/platform/blob/main/docs/design/czuk-log-storage-format.md).

use std::error::Error;
use std::fmt;

mod crc32c;
mod entry;
mod snapshot;

pub use crc32c::crc32c;
pub use entry::{EntryKind, EntryRecord};
pub use snapshot::{Member, MemberRole, SessionRecord, SnapshotEnvelope};

/// Version of the storage format written by this crate.
pub const FORMAT_VERSION: u16 = 1;

/// Size of the checksum at the end of every frame.
const CHECKSUM_LEN: usize = 4;

/// Error returned when encoding or decoding a frame.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FormatError {
    /// The bytes end before the frame does.
    Truncated,
    /// The frame does not start with the expected magic number.
    BadMagic,
    /// The frame was written with a format version this crate cannot read.
    UnsupportedVersion(u16),
    /// The checksum does not match the frame's bytes.
    ChecksumMismatch,
    /// The entry kind is unknown to this format version.
    UnknownEntryKind(u8),
    /// The member role is unknown to this format version.
    UnknownMemberRole(u8),
    /// The frame's checksum is valid but its contents are inconsistent.
    Malformed(&'static str),
    /// A field is too large to be encoded.
    TooLarge(&'static str),
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => f.write_str("truncated frame"),
            Self::BadMagic => f.write_str("bad magic number"),
            Self::UnsupportedVersion(version) => {
                write!(f, "unsupported format version {version}")
            }
            Self::ChecksumMismatch => f.write_str("checksum mismatch"),
            Self::UnknownEntryKind(kind) => write!(f, "unknown entry kind {kind}"),
            Self::UnknownMemberRole(role) => write!(f, "unknown member role {role}"),
            Self::Malformed(detail) => write!(f, "malformed frame: {detail}"),
            Self::TooLarge(field) => write!(f, "{field} is too large to encode"),
        }
    }
}

impl Error for FormatError {}

/// Appends little-endian fields to a buffer.
struct Writer(Vec<u8>);

impl Writer {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn bytes(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }

    fn u8(&mut self, value: u8) {
        self.0.push(value);
    }

    fn u16(&mut self, value: u16) {
        self.bytes(&value.to_le_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.bytes(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.bytes(&value.to_le_bytes());
    }

    fn u128(&mut self, value: u128) {
        self.bytes(&value.to_le_bytes());
    }

    /// Appends the checksum of everything written so far and returns the
    /// frame.
    fn seal(mut self) -> Vec<u8> {
        let checksum = crc32c(&self.0);
        self.u32(checksum);
        self.0
    }
}

/// Reads little-endian fields from a byte slice.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], FormatError> {
        if self.0.len() < len {
            return Err(FormatError::Truncated);
        }
        let (head, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], FormatError> {
        let bytes = self.take(N)?;
        Ok(bytes.try_into().expect("take returned N bytes"))
    }

    fn u8(&mut self) -> Result<u8, FormatError> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16, FormatError> {
        self.array().map(u16::from_le_bytes)
    }

    fn u32(&mut self) -> Result<u32, FormatError> {
        self.array().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, FormatError> {
        self.array().map(u64::from_le_bytes)
    }

    fn u128(&mut self) -> Result<u128, FormatError> {
        self.array().map(u128::from_le_bytes)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Fails unless every byte was read.
    fn finish(self) -> Result<(), FormatError> {
        if self.is_empty() {
            Ok(())
        } else {
            Err(FormatError::Malformed(
                "unexpected bytes after the last field",
            ))
        }
    }
}

/// Checks the magic number and the format version at the start of a frame.
fn check_header(reader: &mut Reader<'_>, magic: &[u8; 4]) -> Result<(), FormatError> {
    if reader.take(4)? != magic {
        return Err(FormatError::BadMagic);
    }
    match reader.u16()? {
        FORMAT_VERSION => Ok(()),
        version => Err(FormatError::UnsupportedVersion(version)),
    }
}

/// Splits a complete frame into its body and checks the trailing checksum.
fn verify_checksum(frame: &[u8]) -> Result<&[u8], FormatError> {
    let split = frame
        .len()
        .checked_sub(CHECKSUM_LEN)
        .ok_or(FormatError::Truncated)?;
    let (body, checksum) = frame.split_at(split);
    let checksum = u32::from_le_bytes(checksum.try_into().expect("4 checksum bytes"));
    if crc32c(body) == checksum {
        Ok(body)
    } else {
        Err(FormatError::ChecksumMismatch)
    }
}

/// Converts a length to a `u32` field.
fn len_u32(len: usize, field: &'static str) -> Result<u32, FormatError> {
    u32::try_from(len).map_err(|_| FormatError::TooLarge(field))
}

/// Converts a length to a `u64` field.
fn len_u64(len: usize, field: &'static str) -> Result<u64, FormatError> {
    u64::try_from(len).map_err(|_| FormatError::TooLarge(field))
}

/// Converts a length field read from a frame to `usize`.
fn to_usize(len: u64) -> Result<usize, FormatError> {
    usize::try_from(len).map_err(|_| FormatError::Truncated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_describe_themselves() {
        assert_eq!(
            FormatError::UnsupportedVersion(7).to_string(),
            "unsupported format version 7"
        );
        assert_eq!(
            FormatError::ChecksumMismatch.to_string(),
            "checksum mismatch"
        );
    }
}
