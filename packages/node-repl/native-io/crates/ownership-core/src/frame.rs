//! Fixed 40-byte frame header from `contracts/transport.md` section 3, with
//! class-based bound validation and a bounded incremental frame buffer.
//!
//! The codec is pure and cross-platform so both the broker addon and the native
//! worker validate frames identically. It moves no bytes itself and holds no
//! OS resources.

use crate::error::{
    CoreError, Result, FRAME_TOO_LARGE, PROTOCOL_VIOLATION, STREAM_OFFSET_MISMATCH,
    STREAM_OFFSET_OVERFLOW,
};

pub const HEADER_LEN: usize = 40;
/// The exact-JSON ceiling (2^53 - 1) for stream numbers, offsets and epochs.
/// A wire value above it cannot survive a JSON number round trip, so the
/// decoder refuses it instead of carrying it (`contracts/transport.md` 5).
pub const MAX_EXACT_U64: u64 = 9_007_199_254_740_991;
pub const MAGIC: u8 = 0x4E;
pub const VERSION: u8 = 1;

/// Data-class cap; the normal chunk is smaller but the contract only caps the max.
pub const DATA_FRAME_MAX: usize = 262_144;
pub const CONTROL_FRAME_MAX: usize = 1_048_576;
pub const PRIORITY_FRAME_MAX: usize = 4_096;

pub mod frame_type {
    pub const DATA: u8 = 1;
    pub const EOF: u8 = 2;
    pub const SHUTDOWN_WRITE: u8 = 3;
    pub const TERMINAL: u8 = 4;
    pub const ERROR: u8 = 5;
    pub const HEARTBEAT: u8 = 6;
    pub const RESET_STREAM: u8 = 7;
    pub const HELLO: u8 = 8;
    pub const DRAIN: u8 = 9;
    pub const OPEN: u8 = 10;
    pub const CLOSE: u8 = 11;
    pub const TERMINAL_RECORD: u8 = 12;
    pub const GAP: u8 = 13;
    pub const CREDIT: u8 = 14;
    pub const STATUS: u8 = 15;
    pub const CANCEL: u8 = 16;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameClass {
    Data,
    Control,
    Priority,
}

impl FrameClass {
    pub fn max_payload(self) -> usize {
        match self {
            FrameClass::Data => DATA_FRAME_MAX,
            FrameClass::Control => CONTROL_FRAME_MAX,
            FrameClass::Priority => PRIORITY_FRAME_MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    In,
    Out,
}

impl Direction {
    pub fn as_byte(self) -> u8 {
        match self {
            Direction::In => 0,
            Direction::Out => 1,
        }
    }

    pub fn from_byte(value: u8) -> Option<Self> {
        match value {
            0 => Some(Direction::In),
            1 => Some(Direction::Out),
            _ => None,
        }
    }
}

pub fn class_of(frame_type: u8) -> Option<FrameClass> {
    match frame_type {
        frame_type::DATA => Some(FrameClass::Data),
        frame_type::EOF
        | frame_type::SHUTDOWN_WRITE
        | frame_type::TERMINAL
        | frame_type::HEARTBEAT
        | frame_type::RESET_STREAM
        | frame_type::DRAIN
        | frame_type::CANCEL => Some(FrameClass::Priority),
        frame_type::ERROR
        | frame_type::HELLO
        | frame_type::OPEN
        | frame_type::CLOSE
        | frame_type::TERMINAL_RECORD
        | frame_type::GAP
        | frame_type::CREDIT
        | frame_type::STATUS => Some(FrameClass::Control),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub frame_type: u8,
    pub direction: Direction,
    pub stream_number: u64,
    pub byte_offset: u64,
    pub payload_length: u32,
    pub incarnation_epoch: u64,
}

impl FrameHeader {
    pub fn class(&self) -> Option<FrameClass> {
        class_of(self.frame_type)
    }

    pub fn encode(&self) -> [u8; HEADER_LEN] {
        let mut bytes = [0u8; HEADER_LEN];
        bytes[0] = MAGIC;
        bytes[1] = VERSION;
        bytes[2] = self.frame_type;
        bytes[3] = 0;
        bytes[4] = self.direction.as_byte();
        bytes[5] = 0;
        bytes[6..8].copy_from_slice(&[0, 0]);
        bytes[8..16].copy_from_slice(&self.stream_number.to_le_bytes());
        bytes[16..24].copy_from_slice(&self.byte_offset.to_le_bytes());
        bytes[24..28].copy_from_slice(&self.payload_length.to_le_bytes());
        bytes[28..32].copy_from_slice(&[0, 0, 0, 0]);
        bytes[32..40].copy_from_slice(&self.incarnation_epoch.to_le_bytes());
        bytes
    }

    /// Parses and validates one header. Payload bytes are not read here.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < HEADER_LEN {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                "frame header is shorter than 40 bytes",
            ));
        }
        if bytes[0] != MAGIC {
            return Err(CoreError::new(PROTOCOL_VIOLATION, "frame magic mismatch"));
        }
        if bytes[1] != VERSION {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                format!("unsupported frame version {}", bytes[1]),
            ));
        }
        if bytes[3] != 0 {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                "reserved frame flags must be zero",
            ));
        }
        let direction = Direction::from_byte(bytes[4])
            .ok_or_else(|| CoreError::new(PROTOCOL_VIOLATION, "invalid frame direction"))?;
        if bytes[5] != 0 || bytes[6] != 0 || bytes[7] != 0 {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                "reserved header bytes must be zero",
            ));
        }
        let frame_type = bytes[2];
        let Some(class) = class_of(frame_type) else {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                format!("unknown frame type {frame_type}"),
            ));
        };
        let stream_number = read_exact_u64(bytes, 8, "stream number")?;
        let byte_offset = read_exact_u64(bytes, 16, "byte offset")?;
        let payload_length =
            u32::from_le_bytes(bytes[24..28].try_into().expect("4 bytes")) as usize;
        if bytes[28] != 0 || bytes[29] != 0 || bytes[30] != 0 || bytes[31] != 0 {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                "reserved header bytes must be zero",
            ));
        }
        if payload_length > class.max_payload() {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                format!("frame payload {payload_length} exceeds the {:?} cap", class),
            ));
        }
        if frame_type == frame_type::DATA && stream_number == 0 {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                "DATA frame requires a nonzero stream number",
            ));
        }
        let incarnation_epoch = read_exact_u64(bytes, 32, "incarnation epoch")?;
        Ok(Self {
            frame_type,
            direction,
            stream_number,
            byte_offset,
            payload_length: payload_length as u32,
            incarnation_epoch,
        })
    }

    /// Rejects a header that is locally too large to send.
    pub fn validate_outgoing(&self) -> Result<()> {
        let Some(class) = self.class() else {
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                format!("unknown frame type {}", self.frame_type),
            ));
        };
        if self.payload_length as usize > class.max_payload() {
            return Err(CoreError::new(
                FRAME_TOO_LARGE,
                format!("frame payload {} exceeds the send cap", self.payload_length),
            ));
        }
        Ok(())
    }

    /// Enforces exact epoch equality; a different epoch is never adopted.
    pub fn require_epoch(&self, expected: u64) -> Result<()> {
        if self.incarnation_epoch != expected {
            return Err(CoreError::new(
                crate::error::STREAM_STALE_INCARNATION,
                format!(
                    "frame epoch {} does not match {}",
                    self.incarnation_epoch, expected
                ),
            ));
        }
        Ok(())
    }
}

fn read_exact_u64(bytes: &[u8], at: usize, field: &str) -> Result<u64> {
    let value = u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
    if value > MAX_EXACT_U64 {
        return Err(CoreError::new(
            STREAM_OFFSET_OVERFLOW,
            format!("frame {field} exceeds the exact-integer range"),
        ));
    }
    Ok(value)
}

/// Bounded incremental parser.
///
/// The bound applies per frame, not per read: complete frames are never
/// counted against it, and the trailing partial frame may hold at most one
/// maximum-size frame. A peer therefore cannot make the reader buffer more than
/// one maximum-size partial frame beyond the complete frames of the current
/// read, and a declared oversized payload is refused at header parse time
/// before allocation.
pub struct FrameBuffer {
    buffer: Vec<u8>,
    max_buffered: usize,
}

impl FrameBuffer {
    pub fn new() -> Self {
        Self {
            buffer: Vec::with_capacity(64 * 1024),
            max_buffered: HEADER_LEN + CONTROL_FRAME_MAX,
        }
    }

    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }

    /// Appends one read. Only the bytes after the last complete frame count
    /// against the bound; on refusal the buffer is left as it was.
    pub fn push(&mut self, bytes: &[u8]) -> Result<()> {
        let previous = self.buffer.len();
        self.buffer.extend_from_slice(bytes);
        if self.buffer.len() - self.complete_prefix() > self.max_buffered {
            self.buffer.truncate(previous);
            return Err(CoreError::new(
                PROTOCOL_VIOLATION,
                "frame buffer would exceed its bound",
            ));
        }
        Ok(())
    }

    /// Length of the run of complete frames at the front of the buffer. A
    /// header that does not decode ends the run; `parse_next` reports it once
    /// the frames before it are taken.
    fn complete_prefix(&self) -> usize {
        let mut start = 0;
        while self.buffer.len() - start >= HEADER_LEN {
            let Ok(header) = FrameHeader::decode(&self.buffer[start..start + HEADER_LEN]) else {
                break;
            };
            let total = HEADER_LEN + header.payload_length as usize;
            if self.buffer.len() - start < total {
                break;
            }
            start += total;
        }
        start
    }

    /// Returns one complete frame when available. The header is validated before
    /// any payload bytes are consumed.
    pub fn parse_next(&mut self) -> Result<Option<(FrameHeader, Vec<u8>)>> {
        if self.buffer.len() < HEADER_LEN {
            return Ok(None);
        }
        let header = FrameHeader::decode(&self.buffer[..HEADER_LEN])?;
        let total = HEADER_LEN + header.payload_length as usize;
        if self.buffer.len() < total {
            return Ok(None);
        }
        let payload = self.buffer[HEADER_LEN..total].to_vec();
        self.buffer.drain(..total);
        Ok(Some((header, payload)))
    }
}

impl Default for FrameBuffer {
    fn default() -> Self {
        Self::new()
    }
}

/// Rejects an offset that does not continue exactly from the last accepted byte.
pub fn require_next_offset(expected: u64, observed: u64) -> Result<()> {
    if expected != observed {
        return Err(CoreError::new(
            STREAM_OFFSET_MISMATCH,
            format!("expected offset {expected}, received {observed}"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(frame_type: u8, payload: u32) -> FrameHeader {
        FrameHeader {
            frame_type,
            direction: Direction::Out,
            stream_number: 7,
            byte_offset: 1024,
            payload_length: payload,
            incarnation_epoch: 3,
        }
    }

    #[test]
    fn round_trips_every_field() {
        let original = header(frame_type::DATA, 65_536);
        let decoded = FrameHeader::decode(&original.encode()).expect("decode");
        assert_eq!(decoded, original);
    }

    #[test]
    fn rejects_a_bad_magic_or_version() {
        let mut bytes = header(frame_type::DATA, 1).encode();
        bytes[0] = 0;
        assert_eq!(
            FrameHeader::decode(&bytes).expect_err("magic").code(),
            PROTOCOL_VIOLATION
        );
        let mut bytes = header(frame_type::DATA, 1).encode();
        bytes[1] = 2;
        assert_eq!(
            FrameHeader::decode(&bytes).expect_err("version").code(),
            PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn rejects_reserved_flags_and_unknown_types() {
        let mut bytes = header(frame_type::DATA, 1).encode();
        bytes[3] = 1;
        assert_eq!(
            FrameHeader::decode(&bytes).expect_err("flags").code(),
            PROTOCOL_VIOLATION
        );
        let bytes = header(99, 1).encode();
        assert_eq!(
            FrameHeader::decode(&bytes).expect_err("type").code(),
            PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn enforces_class_caps() {
        let bytes = header(frame_type::DATA, DATA_FRAME_MAX as u32 + 1).encode();
        assert_eq!(
            FrameHeader::decode(&bytes).expect_err("data cap").code(),
            PROTOCOL_VIOLATION
        );
        let bytes = header(frame_type::HEARTBEAT, PRIORITY_FRAME_MAX as u32 + 1).encode();
        assert_eq!(
            FrameHeader::decode(&bytes)
                .expect_err("priority cap")
                .code(),
            PROTOCOL_VIOLATION
        );
        let bytes = header(frame_type::STATUS, CONTROL_FRAME_MAX as u32 + 1).encode();
        assert_eq!(
            FrameHeader::decode(&bytes).expect_err("control cap").code(),
            PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn refuses_an_oversized_outgoing_frame() {
        let mut outgoing = header(frame_type::HEARTBEAT, 0);
        outgoing.payload_length = PRIORITY_FRAME_MAX as u32 + 1;
        assert_eq!(
            outgoing.validate_outgoing().expect_err("too large").code(),
            FRAME_TOO_LARGE
        );
    }

    #[test]
    fn requires_exact_epoch_equality() {
        let header = header(frame_type::DATA, 1);
        header.require_epoch(3).expect("equal");
        assert_eq!(
            header.require_epoch(4).expect_err("epoch").code(),
            crate::error::STREAM_STALE_INCARNATION
        );
    }

    #[test]
    fn buffers_a_partial_frame_and_yields_it_once_complete() {
        let header = header(frame_type::DATA, 4);
        let mut frame = header.encode().to_vec();
        frame.extend_from_slice(b"abcd");
        let mut buffer = FrameBuffer::new();
        buffer.push(&frame[..10]).expect("partial");
        assert!(buffer.parse_next().expect("parse").is_none());
        buffer.push(&frame[10..]).expect("rest");
        let (parsed, payload) = buffer.parse_next().expect("parse").expect("frame");
        assert_eq!(parsed, header);
        assert_eq!(payload, b"abcd");
        assert!(buffer.parse_next().expect("empty").is_none());
    }

    #[test]
    fn yields_two_coalesced_frames_in_order() {
        let first = header(frame_type::DATA, 2);
        let second = FrameHeader {
            byte_offset: 1026,
            payload_length: 3,
            ..first
        };
        let mut bytes = first.encode().to_vec();
        bytes.extend_from_slice(b"ab");
        bytes.extend_from_slice(&second.encode());
        bytes.extend_from_slice(b"cde");
        let mut buffer = FrameBuffer::new();
        buffer.push(&bytes).expect("push");
        let (one, payload) = buffer.parse_next().expect("first").expect("frame");
        assert_eq!((one.byte_offset, payload.as_slice()), (1024, &b"ab"[..]));
        let (two, payload) = buffer.parse_next().expect("second").expect("frame");
        assert_eq!((two.byte_offset, payload.as_slice()), (1026, &b"cde"[..]));
    }

    #[test]
    fn rejects_a_declared_oversize_before_buffering_payload() {
        let bytes = header(frame_type::DATA, DATA_FRAME_MAX as u32 + 1).encode();
        let mut buffer = FrameBuffer::new();
        buffer.push(&bytes).expect("header only");
        assert_eq!(
            buffer.parse_next().expect_err("oversize").code(),
            PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn round_trips_the_exact_ceiling_and_refuses_one_above_it() {
        let at_ceiling = FrameHeader {
            stream_number: MAX_EXACT_U64,
            byte_offset: MAX_EXACT_U64,
            incarnation_epoch: MAX_EXACT_U64,
            ..header(frame_type::DATA, 1)
        };
        let encoded = at_ceiling.encode();
        assert_eq!(FrameHeader::decode(&encoded).expect("ceiling"), at_ceiling);
        for at in [8, 16, 32] {
            let mut above = encoded;
            above[at..at + 8].copy_from_slice(&(MAX_EXACT_U64 + 1).to_le_bytes());
            assert_eq!(
                FrameHeader::decode(&above).expect_err("overflow").code(),
                STREAM_OFFSET_OVERFLOW
            );
        }
    }

    #[test]
    fn accepts_a_maximum_control_frame_and_the_next_frame_in_one_push() {
        let max = header(frame_type::ERROR, CONTROL_FRAME_MAX as u32);
        let next = header(frame_type::STATUS, 2);
        let mut bytes = max.encode().to_vec();
        bytes.resize(HEADER_LEN + CONTROL_FRAME_MAX, b' ');
        bytes.extend_from_slice(&next.encode());
        bytes.extend_from_slice(b"{}");
        let mut buffer = FrameBuffer::new();
        // A partial maximum frame first, then the rest plus a whole frame.
        buffer.push(&bytes[..CONTROL_FRAME_MAX]).expect("partial");
        buffer.push(&bytes[CONTROL_FRAME_MAX..]).expect("rest");
        let (one, payload) = buffer.parse_next().expect("first").expect("frame");
        assert_eq!((one, payload.len()), (max, CONTROL_FRAME_MAX));
        let (two, payload) = buffer.parse_next().expect("second").expect("frame");
        assert_eq!((two, payload.as_slice()), (next, &b"{}"[..]));
        assert_eq!(buffer.buffered(), 0);
    }

    #[test]
    fn still_bounds_the_partial_remainder() {
        let mut buffer = FrameBuffer::new();
        let mut bad = header(frame_type::STATUS, 0).encode().to_vec();
        bad[0] = 0;
        buffer.push(&bad).expect("bad header alone");
        let flood = vec![0u8; CONTROL_FRAME_MAX + 1];
        assert_eq!(
            buffer.push(&flood).expect_err("over bound").code(),
            PROTOCOL_VIOLATION
        );
        assert_eq!(buffer.buffered(), HEADER_LEN);
        assert_eq!(
            buffer.parse_next().expect_err("magic").code(),
            PROTOCOL_VIOLATION
        );
    }

    #[test]
    fn enforces_exact_offset_continuity() {
        require_next_offset(16, 16).expect("continuous");
        assert_eq!(
            require_next_offset(16, 32).expect_err("gap").code(),
            STREAM_OFFSET_MISMATCH
        );
    }
}
