// SPDX-License-Identifier: Apache-2.0

//! Conversion between HTTP application messages and HTTP/2 streams.
//! Pseudo headers belong to the request and response adapters.

use std::future::poll_fn;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue};

use super::connection::H2SendStream;
use super::hpack::{HeaderBlock, HeaderField, HeaderIndexing};
use crate::http::{BoxBody, Frame, SizeHint};
use crate::{Error, IoBuf, Result};

#[derive(Clone, Copy)]
pub(super) enum Message {
    Request,
    Response,
}

fn decode_fields(
    block: &HeaderBlock,
    bad_name: &'static str,
    bad_value: &'static str,
) -> Result<HeaderMap> {
    // Field count includes repeated values, but HeaderMap reserves keys.
    // Bound the initial estimate to one small table and grow on distinct keys.
    const INITIAL_KEYS: usize = 6;
    let mut headers = HeaderMap::with_capacity(block.fields().size_hint().0.min(INITIAL_KEYS));
    for field in block.fields() {
        let name =
            HeaderName::from_bytes(&field.name).map_err(|_| Error::Protocol(bad_name.into()))?;
        let value =
            HeaderValue::from_bytes(&field.value).map_err(|_| Error::Protocol(bad_value.into()))?;
        headers.append(name, value);
    }
    Ok(headers)
}

pub(crate) fn decode_trailers(block: &HeaderBlock) -> Result<HeaderMap> {
    decode_fields(block, "invalid HTTP/2 trailer name", "invalid HTTP/2 trailer value")
}

impl Message {
    pub(super) fn decode(self, block: &HeaderBlock) -> Result<(HeaderMap, SizeHint)> {
        let headers = match self {
            Self::Request => decode_fields(
                block,
                "HTTP/2 request has invalid header name",
                "HTTP/2 request has invalid header value",
            )?,
            Self::Response => decode_fields(
                block,
                "invalid HTTP/2 response header name",
                "invalid HTTP/2 response header value",
            )?,
        };
        let hint = headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .map_or_else(SizeHint::unknown, SizeHint::exact);
        Ok((headers, hint))
    }

    pub(super) fn fields(self, headers: &HeaderMap) -> HeaderBlock {
        let mut block = HeaderBlock::new();
        for (name, value) in headers {
            match name.as_str() {
                "connection" | "proxy-connection" | "keep-alive" | "transfer-encoding"
                | "upgrade" => continue,
                "host" if matches!(self, Self::Request) => continue,
                _ => {}
            }
            let sensitive = match self {
                Self::Request => matches!(name.as_str(), "authorization" | "cookie"),
                Self::Response => name == http::header::SET_COOKIE,
            };
            block.push(HeaderField {
                name: Bytes::copy_from_slice(name.as_str().as_bytes()),
                value: Bytes::copy_from_slice(value.as_bytes()),
                indexing: if sensitive {
                    HeaderIndexing::NeverIndexed
                } else {
                    HeaderIndexing::WithoutIndexing
                },
            });
        }
        block
    }

    pub(super) async fn stream(
        self,
        send: &mut H2SendStream,
        headers: HeaderBlock,
        mut body: BoxBody,
    ) -> Result<()> {
        self.send_headers::<false>(send, headers).await?;
        while let Some(frame) = body.frame().await {
            match frame.map_err(|e| Error::Encode(e.to_string().into()))? {
                Frame::Data(data) => self.send_data::<false>(send, data).await?,
                Frame::Trailers(trailers) => {
                    return self.send_headers::<true>(send, self.fields(&trailers)).await;
                }
            }
        }
        self.send_data::<true>(send, IoBuf::new()).await
    }

    // Keep the pending frame in the poll closure itself. A nested async fn
    // would also reserve space for its unpolled arguments.
    fn send_data<const END: bool>(
        self,
        send: &mut H2SendStream,
        data: IoBuf,
    ) -> impl Future<Output = Result<()>> {
        let mut data = Some(data);
        poll_fn(move |cx| {
            send.poll_send_data(cx, &mut data, END).map_err(|_| {
                let message = match self {
                    Self::Response => "failed to send HTTP/2 response DATA",
                    Self::Request if END => "failed to finish HTTP/2 request body",
                    Self::Request => "failed to send HTTP/2 request body",
                };
                Error::Channel(message.into())
            })
        })
    }

    fn send_headers<const END: bool>(
        self,
        send: &mut H2SendStream,
        headers: HeaderBlock,
    ) -> impl Future<Output = Result<()>> {
        let mut headers = Some(headers.into());
        poll_fn(move |cx| {
            send.poll_send_headers(cx, &mut headers, END).map_err(|_| {
                let message = match self {
                    Self::Response => "failed to send HTTP/2 response HEADERS",
                    Self::Request if END => "failed to send HTTP/2 request trailers",
                    Self::Request => "failed to send HTTP/2 request headers",
                };
                Error::Channel(message.into())
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_fields_do_not_reserve_a_key_per_value() {
        let mut block = HeaderBlock::new();
        for _ in 0..64 {
            block.push(HeaderField {
                name: Bytes::from_static(b"set-cookie"),
                value: Bytes::from_static(b"a=1"),
                indexing: HeaderIndexing::NeverIndexed,
            });
        }
        let headers = decode_trailers(&block).unwrap();
        assert_eq!(headers.get_all("set-cookie").iter().count(), 64);
        assert!(headers.capacity() < headers.len());
    }

    #[test]
    fn request_and_response_header_policies_remain_distinct() {
        let mut fields = HeaderMap::new();
        fields.insert("host", "example.org".parse().unwrap());
        fields.insert("connection", "close".parse().unwrap());
        fields.insert("authorization", "secret".parse().unwrap());
        fields.append("set-cookie", "a=1".parse().unwrap());
        fields.append("set-cookie", "b=2".parse().unwrap());
        fields.insert("content-length", "42".parse().unwrap());
        let request = Message::Request.fields(&fields);
        assert!(
            request
                .fields()
                .any(|f| f.name == "authorization" && f.indexing == HeaderIndexing::NeverIndexed)
        );
        let (headers, hint) = Message::Request.decode(&request).unwrap();
        assert!(!headers.contains_key("connection") && !headers.contains_key("host"));
        assert_eq!(hint.upper(), Some(42));
        let response = Message::Response.fields(&fields);
        assert_eq!(
            response
                .fields()
                .filter(|f| f.name == "set-cookie" && f.indexing == HeaderIndexing::NeverIndexed)
                .count(),
            2
        );
        let headers = decode_trailers(&response).unwrap();
        assert_eq!(headers.get_all("set-cookie").iter().count(), 2);
        assert!(!headers.contains_key("connection"));
    }
}
