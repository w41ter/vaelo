// SPDX-License-Identifier: Apache-2.0

//! Streaming HTTP/1 body framing. The session owns write order and connection
//! closure.

use bytes::BufMut;
use http::HeaderMap;

use super::write_fields;
use crate::http::Frame;
use crate::{IoBuf, Status};

#[derive(Clone, Copy)]
pub(super) enum Direction {
    Request,
    Response,
}

/// A fixed request retains the last DATA frame for submission with its call
/// context. Fixed responses can publish each frame immediately.
pub(super) enum BodyEncoder {
    Fixed { remaining: u64, direction: Direction, delayed: Option<IoBuf> },
    Chunked { trailers: Option<HeaderMap> },
}

impl BodyEncoder {
    pub(super) fn new(length: Option<u64>, direction: Direction) -> Self {
        match length {
            Some(remaining) => Self::Fixed { remaining, direction, delayed: None },
            None => Self::Chunked { trailers: None },
        }
    }

    pub(super) fn encode(&mut self, frame: Frame) -> Result<Option<IoBuf>, Status> {
        match (self, frame) {
            (_, Frame::Data(data)) if data.is_empty() => Ok(None),
            (Self::Fixed { remaining, direction, delayed }, Frame::Data(data)) => {
                *remaining = remaining.checked_sub(data.len() as u64).ok_or_else(|| {
                    Status::internal(match direction {
                        Direction::Request => "HTTP request body exceeds Content-Length",
                        Direction::Response => "HTTP response body exceeds Content-Length",
                    })
                })?;
                Ok(match direction {
                    Direction::Request => delayed.replace(data),
                    Direction::Response => Some(data),
                })
            }
            (Self::Fixed { direction, .. }, Frame::Trailers(_)) => {
                Err(Status::internal(match direction {
                    Direction::Request => "HTTP request trailers require chunked transfer encoding",
                    Direction::Response => "HTTP trailers require chunked transfer encoding",
                }))
            }
            (Self::Chunked { .. }, Frame::Data(data)) => Ok(Some(encode_chunk(data))),
            (Self::Chunked { trailers }, Frame::Trailers(value)) => {
                *trailers = Some(value);
                Ok(None)
            }
        }
    }

    pub(super) fn finish(self) -> Result<Option<IoBuf>, Status> {
        match self {
            Self::Fixed { remaining: 0, delayed, .. } => Ok(delayed),
            Self::Fixed { direction, .. } => Err(Status::internal(match direction {
                Direction::Request => "HTTP request body ended before Content-Length",
                Direction::Response => "HTTP response body ended before Content-Length",
            })),
            Self::Chunked { trailers } => Ok(Some(encode_last_chunk(trailers))),
        }
    }
}

fn encode_chunk(mut payload: IoBuf) -> IoBuf {
    let mut builder = crate::IoBufBuilder::new();
    builder.put_slice(format!("{:x}\r\n", payload.len()).as_bytes());
    let mut frame = builder.finish();
    frame.append_movable(&mut payload);
    let mut suffix = crate::IoBufBuilder::new();
    suffix.put_slice(b"\r\n");
    frame.append_movable(&mut suffix.finish());
    frame
}

fn encode_last_chunk(trailers: Option<HeaderMap>) -> IoBuf {
    let mut builder = crate::IoBufBuilder::new();
    builder.put_slice(b"0\r\n");
    if let Some(trailers) = trailers {
        write_fields(&mut builder, &trailers);
    }
    builder.put_slice(b"\r\n");
    builder.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(input: &[u8]) -> Frame {
        let mut builder = crate::IoBufBuilder::new();
        builder.put_slice(input);
        Frame::Data(builder.finish())
    }

    #[test]
    fn only_fixed_requests_delay_the_last_frame() {
        let mut request = BodyEncoder::new(Some(2), Direction::Request);
        assert!(request.encode(data(b"a")).unwrap().is_none());
        assert!(request.encode(data(b"")).unwrap().is_none());
        assert_eq!(request.encode(data(b"b")).unwrap().unwrap().peek(), Some(*b"a"));
        assert_eq!(request.finish().unwrap().unwrap().peek(), Some(*b"b"));
        let mut response = BodyEncoder::new(Some(1), Direction::Response);
        assert_eq!(response.encode(data(b"a")).unwrap().unwrap().peek(), Some(*b"a"));
        assert!(response.finish().unwrap().is_none());
    }

    #[test]
    fn fixed_length_checks_both_bounds_and_trailers() {
        for side in [Direction::Request, Direction::Response] {
            let mut encoder = BodyEncoder::new(Some(2), side);
            assert!(encoder.encode(data(b"abc")).is_err());
            assert!(encoder.encode(Frame::Trailers(HeaderMap::new())).is_err());
            assert!(encoder.finish().is_err());
        }
    }

    #[test]
    fn chunked_encoding_has_a_single_terminator() {
        let mut encoder = BodyEncoder::new(None, Direction::Request);
        assert!(encoder.encode(data(b"")).unwrap().is_none());
        assert_eq!(encoder.encode(data(b"abc")).unwrap().unwrap().peek(), Some(*b"3\r\nabc\r\n"));
        let mut trailers = HeaderMap::new();
        trailers.insert("x-end", "yes".parse().unwrap());
        assert!(encoder.encode(Frame::Trailers(trailers)).unwrap().is_none());
        assert_eq!(encoder.finish().unwrap().unwrap().peek(), Some(*b"0\r\nx-end: yes\r\n\r\n"));
    }
}
