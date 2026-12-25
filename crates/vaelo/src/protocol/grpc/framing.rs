// SPDX-License-Identifier: Apache-2.0

//! Incremental gRPC length-prefixed message framing.

use std::num::NonZeroU32;

use bytes::{Buf, BufMut};

use crate::{IoBuf, IoBufBuilder, Status, StatusCode};

pub(crate) const MESSAGE_PREFIX_LEN: usize = 5;

#[derive(Clone, Copy)]
pub(crate) enum MessageDirection {
    Request,
    Response,
}

impl MessageDirection {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Response => "response",
        }
    }
}

pub(crate) struct MessageStreamDecoder {
    max_message_size: usize,
    direction: MessageDirection,
    prefix: [u8; MESSAGE_PREFIX_LEN],
    prefix_len: u8,
    expected_len: Option<NonZeroU32>,
    payload: IoBuf,
}

impl MessageStreamDecoder {
    pub fn new(max_message_size: usize, direction: MessageDirection) -> Self {
        Self {
            max_message_size,
            direction,
            prefix: [0; MESSAGE_PREFIX_LEN],
            prefix_len: 0,
            expected_len: None,
            payload: IoBuf::new(),
        }
    }

    pub(crate) fn is_single_message(&self, data: &[u8]) -> bool {
        is_single_message(data, self.max_message_size)
    }

    #[cfg(test)]
    fn push(&mut self, data: IoBuf, end_stream: bool) -> Result<StreamDecodeProgress, Status> {
        let mut messages = Vec::new();
        self.push_each(data, end_stream, |message| {
            messages.push(message);
            Ok(())
        })?;
        Ok(StreamDecodeProgress { messages })
    }

    pub(crate) fn push_each(
        &mut self,
        mut data: IoBuf,
        end_stream: bool,
        mut emit: impl FnMut(IoBuf) -> Result<(), Status>,
    ) -> Result<(), Status> {
        while !data.is_empty() {
            let expected_len = if let Some(len) = self.expected_len {
                len.get()
            } else if self.prefix_len == 0
                && let Some(prefix) = data.chunk().first_chunk()
            {
                let len = self.parse_prefix(prefix)?;
                if len as usize <= data.len() - MESSAGE_PREFIX_LEN {
                    emit(data.split_after_prefix(MESSAGE_PREFIX_LEN, len as usize))?;
                    continue;
                }
                data.consume(MESSAGE_PREFIX_LEN);
                len
            } else {
                while usize::from(self.prefix_len) < MESSAGE_PREFIX_LEN && !data.is_empty() {
                    let start = usize::from(self.prefix_len);
                    let chunk = data.chunk();
                    let count = (MESSAGE_PREFIX_LEN - start).min(chunk.len());
                    self.prefix[start..start + count].copy_from_slice(&chunk[..count]);
                    data.consume(count);
                    self.prefix_len += count as u8;
                }
                if usize::from(self.prefix_len) != MESSAGE_PREFIX_LEN {
                    break;
                }
                self.parse_prefix(&self.prefix)?
            };

            let missing = expected_len as usize - self.payload.len();
            if missing > data.len() {
                self.payload.append_movable(&mut data);
                self.expected_len = NonZeroU32::new(expected_len);
                break;
            }
            let mut chunk = data.split_to(missing);
            if !self.payload.is_empty() {
                self.payload.append_movable(&mut chunk);
                chunk = std::mem::take(&mut self.payload);
            }
            self.prefix_len = 0;
            self.expected_len = None;
            emit(chunk)?;
        }

        if end_stream { self.finish() } else { Ok(()) }
    }

    fn parse_prefix(
        &self,
        &[compressed, a, b, c, d]: &[u8; MESSAGE_PREFIX_LEN],
    ) -> Result<u32, Status> {
        if compressed != 0 {
            return Err(Status::new(
                StatusCode::Unimplemented,
                "compressed gRPC messages are not supported",
            ));
        }
        let len = u32::from_be_bytes([a, b, c, d]);
        if len as usize > self.max_message_size {
            return Err(Status::new(
                StatusCode::ResourceExhausted,
                format!(
                    "gRPC {} message size {len} exceeds decoding limit {}",
                    self.direction.as_str(),
                    self.max_message_size,
                ),
            ));
        }
        Ok(len)
    }

    pub(crate) fn finish(&self) -> Result<(), Status> {
        if self.prefix_len != 0 || self.expected_len.is_some() {
            return Err(Status::new(
                StatusCode::Internal,
                format!("gRPC {} ended before a complete message arrived", self.direction.as_str(),),
            ));
        }

        Ok(())
    }
}

pub(crate) fn is_single_message(data: &[u8], max_message_size: usize) -> bool {
    let Some(&[0, a, b, c, d]) = data.first_chunk() else { return false };
    let len = u32::from_be_bytes([a, b, c, d]) as usize;
    len == data.len() - MESSAGE_PREFIX_LEN && len <= max_message_size
}

#[cfg(test)]
#[derive(Debug)]
struct StreamDecodeProgress {
    messages: Vec<IoBuf>,
}

pub(crate) fn encode_prefix(
    builder: &mut IoBufBuilder,
    len: usize,
    max_size: usize,
    direction: MessageDirection,
) -> Result<(), Status> {
    if len > max_size || len > u32::MAX as usize {
        return Err(Status::new(
            StatusCode::ResourceExhausted,
            format!(
                "gRPC {} message size {len} exceeds encoding limit {max_size}",
                direction.as_str()
            ),
        ));
    }
    let [a, b, c, d] = (len as u32).to_be_bytes();
    builder.put_slice(&[0, a, b, c, d]);
    Ok(())
}

pub(crate) fn encode_message(
    mut payload: IoBuf,
    max_size: usize,
    direction: MessageDirection,
) -> Result<IoBuf, Status> {
    let mut builder = IoBufBuilder::new();
    encode_prefix(&mut builder, payload.len(), max_size, direction)?;
    let mut output = builder.finish();
    output.append_movable(&mut payload);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;

    use super::*;

    fn iobuf(bytes: &[u8]) -> IoBuf {
        let mut builder = IoBufBuilder::new();
        builder.put_slice(bytes);
        builder.finish()
    }

    fn flatten(input: IoBuf) -> Vec<u8> {
        input.chunks().flatten().copied().collect()
    }

    #[test]
    fn stream_decoder_accepts_multiple_fragmented_messages() {
        let mut decoder = MessageStreamDecoder::new(16, MessageDirection::Request);
        let first = encode_message(iobuf(&[1, 2]), 16, MessageDirection::Request).unwrap();
        let second = encode_message(iobuf(&[3, 4, 5]), 16, MessageDirection::Request).unwrap();
        let mut bytes = flatten(first);
        bytes.extend(flatten(second));

        assert!(decoder.push(iobuf(&bytes[..3]), false).unwrap().messages.is_empty());
        let progress = decoder.push(iobuf(&bytes[3..8]), false).unwrap();
        assert_eq!(progress.messages.len(), 1);
        assert_eq!(flatten(progress.messages.into_iter().next().unwrap()), [1, 2]);

        let progress = decoder.push(iobuf(&bytes[8..]), true).unwrap();
        assert_eq!(progress.messages.len(), 1);
        assert_eq!(flatten(progress.messages.into_iter().next().unwrap()), [3, 4, 5]);
    }

    #[test]
    fn prefix_across_buffer_chunks_and_empty_message() {
        let mut decoder = MessageStreamDecoder::new(16, MessageDirection::Request);
        let mut data = iobuf(&[0, 0]);
        data.append_movable(&mut iobuf(&[0, 0, 0, 0, 0, 0, 0, 2, 7]));

        let progress = decoder.push(data, false).unwrap();
        assert_eq!(progress.messages.len(), 1);
        assert!(progress.messages[0].is_empty());
        assert_eq!(decoder.finish().unwrap_err().code(), StatusCode::Internal);

        let progress = decoder.push(iobuf(&[8]), true).unwrap();
        assert_eq!(progress.messages.len(), 1);
        assert_eq!(flatten(progress.messages.into_iter().next().unwrap()), [7, 8]);
    }

    #[test]
    fn size_errors_report_direction_actual_size_and_limit() {
        let error = encode_message(iobuf(&[0; 17]), 16, MessageDirection::Response).unwrap_err();
        assert_eq!(error.code(), StatusCode::ResourceExhausted);
        assert_eq!(error.message(), "gRPC response message size 17 exceeds encoding limit 16");

        let framed = encode_message(iobuf(&[0; 17]), 32, MessageDirection::Request).unwrap();
        let error = MessageStreamDecoder::new(16, MessageDirection::Request)
            .push(framed, true)
            .unwrap_err();
        assert_eq!(error.code(), StatusCode::ResourceExhausted);
        assert_eq!(error.message(), "gRPC request message size 17 exceeds decoding limit 16");
    }
}
