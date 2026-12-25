// SPDX-License-Identifier: Apache-2.0

//! Zero-copy HTTP/2 frame envelope.

use bytes::Buf;
#[cfg(test)]
use bytes::BufMut;

use super::{ConnectionError, ErrorCode, H2Error};
use crate::IoBuf;
#[cfg(test)]
use crate::IoBufBuilder;

pub(crate) const FRAME_HEADER_LEN: usize = 9;
pub(crate) const DEFAULT_MAX_FRAME_SIZE: u32 = 16 * 1024;
pub(crate) const MAX_FRAME_SIZE: u32 = (1 << 24) - 1;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct StreamId(u32);

impl StreamId {
    pub const CONNECTION: Self = Self(0);

    pub const fn new(raw: u32) -> Option<Self> {
        if raw & 0x8000_0000 == 0 { Some(Self(raw)) } else { None }
    }

    pub const fn as_u32(self) -> u32 {
        self.0
    }

    pub const fn is_connection(self) -> bool {
        self.0 == 0
    }

    pub const fn is_client_initiated(self) -> bool {
        self.0 != 0 && self.0 & 1 == 1
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FrameKind {
    Data,
    Headers,
    Priority,
    RstStream,
    Settings,
    PushPromise,
    Ping,
    GoAway,
    WindowUpdate,
    Continuation,
    Unknown(u8),
}

impl FrameKind {
    pub const fn from_wire(value: u8) -> Self {
        match value {
            0x0 => Self::Data,
            0x1 => Self::Headers,
            0x2 => Self::Priority,
            0x3 => Self::RstStream,
            0x4 => Self::Settings,
            0x5 => Self::PushPromise,
            0x6 => Self::Ping,
            0x7 => Self::GoAway,
            0x8 => Self::WindowUpdate,
            0x9 => Self::Continuation,
            other => Self::Unknown(other),
        }
    }

    pub const fn wire(self) -> u8 {
        match self {
            Self::Data => 0x0,
            Self::Headers => 0x1,
            Self::Priority => 0x2,
            Self::RstStream => 0x3,
            Self::Settings => 0x4,
            Self::PushPromise => 0x5,
            Self::Ping => 0x6,
            Self::GoAway => 0x7,
            Self::WindowUpdate => 0x8,
            Self::Continuation => 0x9,
            Self::Unknown(value) => value,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct FrameFlags(u8);

impl FrameFlags {
    pub const ACK: u8 = 0x1;
    pub const END_STREAM: u8 = 0x1;
    pub const END_HEADERS: u8 = 0x4;
    pub const PADDED: u8 = 0x8;
    pub const PRIORITY: u8 = 0x20;

    pub const fn new(bits: u8) -> Self {
        Self(bits)
    }

    pub const fn bits(self) -> u8 {
        self.0
    }

    pub const fn contains(self, flag: u8) -> bool {
        self.0 & flag != 0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FrameHeader {
    pub length: u32,
    pub kind: FrameKind,
    pub flags: FrameFlags,
    pub stream_id: StreamId,
}

impl FrameHeader {
    pub(crate) fn parse(header: &[u8; FRAME_HEADER_LEN]) -> Self {
        // The high bit is reserved and recipients must ignore it.
        let stream_id = u32::from_be_bytes([header[5], header[6], header[7], header[8]]);
        Self {
            length: u32::from_be_bytes([0, header[0], header[1], header[2]]),
            kind: FrameKind::from_wire(header[3]),
            flags: FrameFlags::new(header[4]),
            stream_id: StreamId(stream_id & 0x7fff_ffff),
        }
    }

    pub(crate) fn encode_into(self, output: &mut [u8; FRAME_HEADER_LEN]) {
        output[0] = (self.length >> 16) as u8;
        output[1] = (self.length >> 8) as u8;
        output[2] = self.length as u8;
        output[3] = self.kind.wire();
        output[4] = self.flags.bits();
        output[5..].copy_from_slice(&self.stream_id.as_u32().to_be_bytes());
    }
}

#[derive(Debug)]
pub(crate) struct Frame {
    pub header: FrameHeader,
    pub payload: IoBuf,
}

pub(crate) fn decode(input: &mut IoBuf, max_frame_size: u32) -> Result<Option<Frame>, H2Error> {
    if input.len() < FRAME_HEADER_LEN {
        return Ok(None);
    }

    let mut scratch;
    let header = if let Some(header) = input.chunk().first_chunk::<FRAME_HEADER_LEN>() {
        header
    } else {
        scratch = [0; FRAME_HEADER_LEN];
        let mut copied = 0;
        for chunk in input.chunks() {
            let count = (FRAME_HEADER_LEN - copied).min(chunk.len());
            scratch[copied..copied + count].copy_from_slice(&chunk[..count]);
            copied += count;
            if copied == FRAME_HEADER_LEN {
                break;
            }
        }
        &scratch
    };

    let header = FrameHeader::parse(header);
    let length = header.length;
    if length > max_frame_size || length > MAX_FRAME_SIZE {
        return Err(H2Error::Connection(ConnectionError::new(
            ErrorCode::FrameSizeError,
            "inbound frame exceeds the configured maximum",
        )));
    }
    let frame_len = FRAME_HEADER_LEN + length as usize;
    if input.len() < frame_len {
        return Ok(None);
    }

    let payload = input.split_after_prefix(FRAME_HEADER_LEN, length as usize);
    Ok(Some(Frame { header, payload }))
}

#[cfg(test)]
pub(crate) fn encode(mut frame: Frame) -> Result<IoBuf, H2Error> {
    if frame.header.length != frame.payload.len() as u32 || frame.header.length > MAX_FRAME_SIZE {
        return Err(H2Error::Connection(ConnectionError::new(
            ErrorCode::FrameSizeError,
            "outbound frame length is invalid",
        )));
    }
    let mut header = [0; FRAME_HEADER_LEN];
    frame.header.encode_into(&mut header);
    let mut builder = IoBufBuilder::new();
    builder.put_slice(&header);
    let mut output = builder.finish();
    output.append_movable(&mut frame.payload);
    Ok(output)
}

#[cfg(test)]
mod tests {
    #[cfg(test)]
    use bytes::BufMut;

    use super::*;

    fn input(bytes: &[u8]) -> IoBuf {
        let mut builder = IoBufBuilder::new();
        builder.put_slice(bytes);
        builder.finish()
    }

    #[test]
    fn incomplete_frame_is_not_consumed() {
        let mut bytes = input(&[0, 0, 3, 0, 0, 0, 0, 0, 1, 1, 2]);
        assert!(decode(&mut bytes, DEFAULT_MAX_FRAME_SIZE).unwrap().is_none());
        assert_eq!(bytes.len(), 11);
    }

    #[test]
    fn frame_payload_is_split_without_flattening() {
        let mut bytes = input(&[0, 0, 3, 0, 1, 0, 0, 0, 1, 1, 2, 3]);
        let frame = decode(&mut bytes, DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
        assert_eq!(frame.header.kind, FrameKind::Data);
        assert_eq!(frame.header.stream_id.as_u32(), 1);
        assert!(frame.header.flags.contains(FrameFlags::END_STREAM));
        assert_eq!(frame.payload.chunks().flatten().copied().collect::<Vec<_>>(), [1, 2, 3]);
        assert!(bytes.is_empty());
    }

    #[test]
    fn frame_header_can_cross_buffer_chunks() {
        let frame_bytes = [0, 0, 1, 0, 1, 0x80, 0, 0, 3, 42];
        for split in 1..FRAME_HEADER_LEN {
            let mut bytes = input(&frame_bytes[..split]);
            bytes.append_movable(&mut input(&frame_bytes[split..]));
            let frame = decode(&mut bytes, DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
            assert_eq!(frame.header.stream_id.as_u32(), 3);
            assert_eq!(frame.payload.chunk(), &[42]);
            assert!(bytes.is_empty());
        }
    }

    #[test]
    fn oversized_frame_is_rejected_before_payload_arrives() {
        let mut bytes = input(&[0, 0x40, 1, 0, 0, 0, 0, 0, 1]);
        let error = decode(&mut bytes, DEFAULT_MAX_FRAME_SIZE).unwrap_err();
        assert!(
            matches!(error, H2Error::Connection(error) if error.code == ErrorCode::FrameSizeError)
        );
        assert_eq!(bytes.len(), FRAME_HEADER_LEN);
    }
}
