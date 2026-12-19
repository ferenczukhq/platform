# czuk-log storage format, version 1

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision:** [ADR-0007](../adr/0007-versioning-upgrades-and-migration.md)
- **Code:** `czuk_log::format`

`czuk-log` owns its storage format, so that upgrading or replacing the consensus library does not change what is on disk (ADR-0007). This document specifies the bytes. It covers two frames: log entries and snapshot envelopes. Files, segments, `fsync` and log compaction are not part of the format and are specified with the durable implementation.

## Conventions

- Integers are unsigned and **little-endian**.
- Every frame starts with a 4-byte **magic number** and a `u16` **format version**, and ends with a `u32` **CRC32C** (Castagnoli, reflected polynomial `0x82F63B78`) of all the bytes before it.
- Reserved fields are written as zero and must read as zero.
- A reader refuses a frame, and never uses its contents, when the magic number is wrong, the version is unknown, the bytes end early, the checksum does not match, a kind or role is unknown, a reserved field is not zero, or bytes are left over after the last field.

## Entry frame (`CZLE`)

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | magic `CZLE` |
| 4 | 2 | format version (1) |
| 6 | 1 | kind |
| 7 | 1 | reserved (0) |
| 8 | 8 | position |
| 16 | 8 | epoch |
| 24 | 8 | consensus time (nanoseconds since the Unix epoch) |
| 32 | 4 | payload length *n* |
| 36 | *n* | payload |
| 36 + *n* | 4 | CRC32C of bytes 0 to 35 + *n* |

Payload by kind:

| Kind | Name | Payload |
|---|---|---|
| 1 | open session | empty |
| 2 | command | session (`u128`), request number (`u64`), command bytes (the rest of the payload) |
| 3 | upgrade | state machine version (`u32`) |

The payload length makes frames self-delimiting, so a sequence of frames can be read one after another. New kinds (for example membership changes) get new codes within the same format version; a reader that does not know a kind refuses the frame.

## Snapshot envelope (`CZLS`)

| Field | Size |
|---|---|
| magic `CZLS` | 4 |
| format version (1) | 2 |
| reserved (0) | 2 |
| position | 8 |
| epoch | 8 |
| consensus time | 8 |
| state machine version | 4 |
| member count *m* | 4 |
| *m* × member: node id (`u64`), role (`u8`: 1 voter, 2 follower) | 9 each |
| session count *s* | 4 |
| *s* × session (below) | variable |
| product state length *p* (`u64`) | 8 |
| product state | *p* |
| CRC32C of all the bytes before it | 4 |

Each session:

| Field | Size |
|---|---|
| session id | 16 |
| last request number (0 if none) | 8 |
| consensus time of the last activity | 8 |
| has a stored result (0 or 1) | 1 |
| if 1: position of the result | 8 |
| if 1: response length *r* (`u32`) | 4 |
| if 1: response | *r* |

Sessions are written in ascending session order. The envelope is the portable unit across versions and protocols: it holds everything needed to resume the log at its position.

## Versioning

Version 1 is the only version. A reader refuses any other version. When a version 2 exists, readers will accept the current and the previous version, so that rolling upgrades can read what older replicas wrote.
