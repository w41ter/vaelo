// SPDX-License-Identifier: Apache-2.0

//! Incremental gRPC length-prefixed message framing.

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
    prefix_len: usize,
    expected_len: Option<usize>,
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
                len
            } else {
                let chunk = data.chunk();
                let prefix = if self.prefix_len == 0 && chunk.len() >= MESSAGE_PREFIX_LEN {
                    let prefix = [chunk[0], chunk[1], chunk[2], chunk[3], chunk[4]];
                    data.consume(MESSAGE_PREFIX_LEN);
                    prefix
                } else {
                    while self.prefix_len < MESSAGE_PREFIX_LEN && !data.is_empty() {
                        let chunk = data.chunk();
                        let count = (MESSAGE_PREFIX_LEN - self.prefix_len).min(chunk.len());
                        self.prefix[self.prefix_len..self.prefix_len + count]
                            .copy_from_slice(&chunk[..count]);
                        data.consume(count);
                        self.prefix_len += count;
                    }
                    if self.prefix_len != MESSAGE_PREFIX_LEN {
                        break;
                    }
                    self.prefix
                };
                if prefix[0] != 0 {
                    return Err(Status::new(
                        StatusCode::Unimplemented,
                        "compressed gRPC messages are not supported",
                    ));
                }
                let len = u32::from_be_bytes([prefix[1], prefix[2], prefix[3], prefix[4]]) as usize;
                if len > self.max_message_size {
                    return Err(Status::new(
                        StatusCode::ResourceExhausted,
                        format!(
                            "gRPC {} message size {len} exceeds decoding limit {}",
                            self.direction.as_str(),
                            self.max_message_size,
                        ),
                    ));
                }
                len
            };

            let missing = expected_len - self.payload.len();
            let available = data.len();
            let take = missing.min(available);
            let mut chunk =
                if take == available { std::mem::take(&mut data) } else { data.split_to(take) };
            if take != missing {
                self.payload.append_movable(&mut chunk);
                self.expected_len = Some(expected_len);
                break;
            }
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
