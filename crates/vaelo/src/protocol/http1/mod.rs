// SPDX-License-Identifier: Apache-2.0

pub(crate) mod client;
mod outbound;
mod server;

use std::net::SocketAddr;

use bytes::{Buf, BufMut};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode};

use crate::IoBuf;
use crate::http::Frame;
use crate::protocol::{ProbeResult, ProtocolProbe, ServerProtocol};
use crate::server::http::{HttpRequest, HttpResponse, HttpServerOptions};

pub(crate) static HTTP1_PROTOCOL: Http1Protocol = Http1Protocol;

pub(crate) struct Http1Protocol;

impl ProtocolProbe for Http1Protocol {
    fn probe(&self, input: &IoBuf) -> ProbeResult {
        let mut scratch = [0; 32];
        let len = input.len().min(scratch.len());
        let prefix = &mut scratch[..len];
        input.copy_prefix_into(prefix);
        if super::http2::CLIENT_PREFACE.starts_with(prefix) {
            return ProbeResult::NeedMoreData;
        }
        let Some(space) = prefix.iter().position(|byte| *byte == b' ') else {
            return if prefix.iter().all(|byte| is_method_token(*byte)) {
                ProbeResult::NeedMoreData
            } else {
                ProbeResult::NoMatch
            };
        };
        let method = &prefix[..space];
        if method.is_empty()
            || method == b"PRI"
            || !method.iter().all(|byte| is_method_token(*byte))
        {
            return ProbeResult::NoMatch;
        }
        ProbeResult::Match
    }
}

impl Http1Protocol {
    /// Decodes one HTTP/1 request from server-side input.
    ///
    /// This is a codec operation, not session policy. The returned
    /// `close_after_response` flag tells the session whether the decoded
    /// request is a keep-alive boundary. The session still owns pipeline
    /// admission, response ordering, and write-barrier handling.
    pub(crate) fn decode_server_request(
        &self,
        input: &mut IoBuf,
        remote_addr: SocketAddr,
        options: &HttpServerOptions,
    ) -> Result<Option<Http1ServerRequest>, Http1Error> {
        parse_request_head(input, remote_addr, options).map_err(Http1Error::from_status)
    }

    /// Encodes one HTTP/1 response frame.
    ///
    /// HTTP/1 response ordering is not enforced here. Callers must submit
    /// encoded frames to the TCP writer only after the session has restored the
    /// required FIFO order.
    pub(crate) fn encode_server_response(
        &self,
        response: HttpResponse,
        close_after_response: bool,
    ) -> IoBuf {
        encode_response(response, close_after_response)
    }

    pub(crate) fn encode_streaming_response_head(
        &self,
        response: &mut HttpResponse,
        content_length: Option<u64>,
        close: bool,
    ) -> IoBuf {
        encode_response_head(response, content_length, close)
    }

    /// Encodes one client request.
    ///
    /// The eventual implementation should support the explicitly documented
    /// HTTP/1 feature set only: fixed `Content-Length`, no chunked request
    /// bodies, no CONNECT tunnel, and no upgrade. The client session owns FIFO
    /// pending publication before submitting the returned frame.
    pub(crate) fn encode_client_request(&self, request: Request<IoBuf>) -> crate::Result<IoBuf> {
        encode_request(request)
    }

    pub(crate) fn encode_client_request_head(
        &self,
        mut parts: http::request::Parts,
        content_length: Option<u64>,
    ) -> crate::Result<IoBuf> {
        if parts.headers.contains_key(http::header::TRANSFER_ENCODING)
            || parts.headers.contains_key(http::header::CONTENT_LENGTH)
        {
            return Err(crate::Error::Protocol(
                "streaming HTTP/1 framing headers are managed by the runtime".into(),
            ));
        }
        set_framing(&mut parts.headers, content_length);
        Ok(encode_request_head(parts))
    }

    pub(crate) fn decode_client_response_head(
        &self,
        input: &mut IoBuf,
        options: &HttpClientResponseOptions,
    ) -> Result<Option<Http1ClientResponseHead>, Http1Error> {
        parse_response_head(input, options).map_err(Http1Error::from_status)
    }
}

pub(crate) struct Http1ClientResponseHead {
    pub response: Response<()>,
    pub body: Http1BodyDecoder,
}

pub(crate) enum BodyDecodeEvent {
    Frame(Frame),
    End,
}

pub(crate) struct Http1BodyDecoder {
    state: BodyState,
    total: usize,
    limit: usize,
}

enum BodyState {
    Fixed(usize),
    CloseDelimited,
    ChunkSize,
    ChunkData(usize),
    ChunkDataCrlf,
    ChunkTrailers,
    EndAfterTrailers,
    Done,
}

impl Http1BodyDecoder {
    const FRAME_BYTES: usize = 16 * 1024;

    fn fixed(length: usize, limit: usize) -> Self {
        Self { state: BodyState::Fixed(length), total: 0, limit }
    }

    fn chunked(limit: usize) -> Self {
        Self { state: BodyState::ChunkSize, total: 0, limit }
    }

    fn close_delimited(limit: usize) -> Self {
        Self { state: BodyState::CloseDelimited, total: 0, limit }
    }

    pub(crate) fn is_close_delimited(&self) -> bool {
        matches!(self.state, BodyState::CloseDelimited)
    }

    pub(crate) fn size_hint(&self) -> crate::http::SizeHint {
        match self.state {
            BodyState::Fixed(length) => crate::http::SizeHint::exact(length as u64),
            _ => crate::http::SizeHint::unknown(),
        }
    }

    fn check_capacity(&self, count: usize) -> Result<(), Http1Error> {
        if count > self.limit.saturating_sub(self.total) {
            return Err(Http1Error::from_status(StatusCode::PAYLOAD_TOO_LARGE));
        }
        Ok(())
    }

    fn take_data(&mut self, input: &mut IoBuf, count: usize) -> BodyDecodeEvent {
        self.total += count;
        BodyDecodeEvent::Frame(Frame::Data(input.split_to(count)))
    }

    pub(crate) fn decode(
        &mut self,
        input: &mut IoBuf,
    ) -> Result<Option<BodyDecodeEvent>, Http1Error> {
        loop {
            match self.state {
                BodyState::Fixed(0) | BodyState::EndAfterTrailers => {
                    self.state = BodyState::Done;
                    return Ok(Some(BodyDecodeEvent::End));
                }
                BodyState::Fixed(remaining) | BodyState::ChunkData(remaining) => {
                    if input.is_empty() {
                        return Ok(None);
                    }
                    let count = remaining.min(input.len()).min(Self::FRAME_BYTES);
                    self.state = match self.state {
                        BodyState::Fixed(_) => BodyState::Fixed(remaining - count),
                        _ if count == remaining => BodyState::ChunkDataCrlf,
                        _ => BodyState::ChunkData(remaining - count),
                    };
                    return Ok(Some(self.take_data(input, count)));
                }
                BodyState::CloseDelimited => {
                    if input.is_empty() {
                        return Ok(None);
                    }
                    let count = input.len().min(Self::FRAME_BYTES);
                    self.check_capacity(count)?;
                    return Ok(Some(self.take_data(input, count)));
                }
                BodyState::ChunkSize => {
                    let Some(line_end) = find_bytes(input, b"\r\n", MAX_CHUNK_LINE)? else {
                        return Ok(None);
                    };
                    let size = if let Some(line) = input.chunk().get(..line_end) {
                        parse_chunk_size(line)
                    } else {
                        parse_fragmented::<MAX_CHUNK_LINE, _>(input, line_end, parse_chunk_size)
                    };
                    input.advance(line_end + 2);
                    let size = size?;
                    if size == 0 {
                        self.state = BodyState::ChunkTrailers;
                    } else {
                        self.check_capacity(size)?;
                        self.state = BodyState::ChunkData(size);
                    }
                }
                BodyState::ChunkDataCrlf => {
                    if input.len() < 2 {
                        return Ok(None);
                    }
                    if input.peek() != Some(*b"\r\n") {
                        return Err(Http1Error::from_status(StatusCode::BAD_GATEWAY));
                    }
                    input.advance(2);
                    self.state = BodyState::ChunkSize;
                }
                BodyState::ChunkTrailers => {
                    if input.peek() == Some(*b"\r\n") {
                        input.advance(2);
                        self.state = BodyState::Done;
                        return Ok(Some(BodyDecodeEvent::End));
                    }
                    let Some(end) = find_bytes(input, b"\r\n\r\n", MAX_TRAILERS)? else {
                        return Ok(None);
                    };
                    let trailers = with_prefix(input, end, parse_trailers);
                    input.advance(end + 4);
                    let trailers = trailers?;
                    self.state = BodyState::EndAfterTrailers;
                    return Ok(Some(BodyDecodeEvent::Frame(Frame::Trailers(trailers))));
                }
                BodyState::Done => return Ok(Some(BodyDecodeEvent::End)),
            }
        }
    }
}

pub(crate) struct Http1ServerRequest {
    pub request: HttpRequest,
    pub body: Http1BodyDecoder,
    pub close_after_response: bool,
}

pub(crate) struct HttpClientResponseOptions {
    pub max_header_size: usize,
    pub max_body_size: usize,
}

impl Default for HttpClientResponseOptions {
    fn default() -> Self {
        Self { max_header_size: 32 * 1024, max_body_size: 64 * 1024 * 1024 }
    }
}

#[derive(Debug)]
pub(crate) struct Http1Error {
    status: StatusCode,
}

impl Http1Error {
    fn from_status(status: StatusCode) -> Self {
        Self { status }
    }

    pub(crate) fn status(&self) -> StatusCode {
        self.status
    }
}

impl ServerProtocol for Http1Protocol {
    fn handle_read_connection(
        &'static self,
        connection: crate::Resource<crate::transport::tcp::TcpConnection>,
        context: crate::server::ServerSessionContext,
        input: IoBuf,
    ) {
        let remote_addr = *connection.remote_addr();
        match server::new_session(connection, self, context) {
            Ok(session) => {
                log::debug!("http1 server session started: remote={remote_addr}");
                session.handle_read_event(input);
            }
            Err(error) => log::error!(
                "failed to create http1 server session: remote={remote_addr}, error={error}"
            ),
        }
    }
}

fn is_method_token(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'#'
            | b'$'
            | b'%'
            | b'&'
            | b'\''
            | b'*'
            | b'+'
            | b'-'
            | b'.'
            | b'^'
            | b'_'
            | b'`'
            | b'|'
            | b'~'
            | b'0'..=b'9'
            | b'A'..=b'Z'
            | b'a'..=b'z'
    )
}

const MAX_FIELDS: usize = 64;
const MAX_CHUNK_LINE: usize = 128;
const MAX_TRAILERS: usize = 32 * 1024;
const MAX_STACK_PREFIX: usize = 32 * 1024 + 1;

/// httparse borrows a contiguous slice. Only the parser needs the joined
/// bytes, and its result must own any fields retained after this call.
fn with_prefix<T>(input: &IoBuf, len: usize, parse: impl FnOnce(&[u8]) -> T) -> T {
    if let Some(bytes) = input.chunk().get(..len) {
        return parse(bytes);
    }
    match len {
        0..=1024 => parse_fragmented::<1024, _>(input, len, parse),
        1025..=4096 => parse_fragmented::<4096, _>(input, len, parse),
        // The default header limit plus one byte for the oversize check.
        4097..=MAX_STACK_PREFIX => parse_fragmented::<MAX_STACK_PREFIX, _>(input, len, parse),
        _ => {
            // Only possible with a larger, explicitly configured server limit.
            let mut bytes = vec![0; len];
            input.copy_prefix_into(&mut bytes);
            parse(&bytes)
        }
    }
}

// Keep the larger scratch arrays off the contiguous parser's stack.
#[inline(never)]
fn parse_fragmented<const N: usize, T>(
    input: &IoBuf,
    len: usize,
    parse: impl FnOnce(&[u8]) -> T,
) -> T {
    let mut scratch = [0; N];
    let bytes = &mut scratch[..len];
    input.copy_prefix_into(bytes);
    parse(bytes)
}

fn parse_head<T>(
    input: &mut IoBuf,
    limit: usize,
    parse: impl FnOnce(&[u8]) -> Result<Option<(usize, T)>, StatusCode>,
) -> Result<Option<T>, StatusCode> {
    let mut len = input.len().min(limit.saturating_add(1));
    // Avoid copying body bytes when the header ends in an earlier block.
    if len > input.chunk().len() || len > limit {
        if let Some(end) = delimiter_position(input, b"\r\n\r\n", len) {
            // httparse skips leading blank lines. Their CRLF pairs do not
            // necessarily terminate a header.
            if !matches!(input.chunk().first(), Some(b'\r' | b'\n')) {
                len = end + 4;
            }
        } else if len > limit {
            return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
        }
    }
    let Some((consumed, head)) = with_prefix(input, len, parse)? else { return Ok(None) };
    input.advance(consumed);
    Ok(Some(head))
}

fn http_version(version: u8) -> http::Version {
    if version == 1 { http::Version::HTTP_11 } else { http::Version::HTTP_10 }
}

struct ParsedFields {
    headers: HeaderMap,
    framing: Framing,
    close: bool,
}

enum Framing {
    Chunked,
    Length(usize),
    Unspecified,
}

impl Framing {
    fn decoder(
        self,
        response: Option<StatusCode>,
        limit: usize,
    ) -> Result<Http1BodyDecoder, StatusCode> {
        let no_body = response.is_some_and(|s| {
            s.is_informational() || s == StatusCode::NO_CONTENT || s == StatusCode::NOT_MODIFIED
        });
        let length = match self {
            Self::Chunked => return Ok(Http1BodyDecoder::chunked(limit)),
            _ if no_body => Some(0),
            Self::Length(length) => Some(length),
            Self::Unspecified => response.is_none().then_some(0),
        };
        match length {
            Some(n) if n > limit => Err(StatusCode::PAYLOAD_TOO_LARGE),
            Some(n) => Ok(Http1BodyDecoder::fixed(n, limit)),
            None => Ok(Http1BodyDecoder::close_delimited(limit)),
        }
    }
}

fn parse_fields(
    raw: &[httparse::Header<'_>],
    request_version: Option<u8>,
) -> Result<ParsedFields, StatusCode> {
    let invalid =
        if request_version.is_some() { StatusCode::BAD_REQUEST } else { StatusCode::BAD_GATEWAY };
    let http10 = request_version == Some(0);
    let mut headers = HeaderMap::with_capacity(raw.len());
    let mut content_length = None;
    let mut chunked = false;
    let mut close = http10;
    for header in raw {
        let name = HeaderName::from_bytes(header.name.as_bytes()).map_err(|_| invalid)?;
        let value = HeaderValue::from_bytes(header.value).map_err(|_| invalid)?;
        if name == http::header::CONTENT_LENGTH {
            let length = value.to_str().ok().and_then(|value| value.parse().ok()).ok_or(invalid)?;
            if content_length.replace(length).is_some_and(|old| old != length) {
                return Err(invalid);
            }
        }
        if name == http::header::TRANSFER_ENCODING {
            chunked = value.to_str().is_ok_and(is_chunked_only);
            if !chunked {
                return Err(StatusCode::NOT_IMPLEMENTED);
            }
        }
        if request_version.is_some() && name == http::header::CONNECTION {
            let connection = value.to_str().unwrap_or_default();
            close = connection.eq_ignore_ascii_case("close")
                || (http10 && !connection.eq_ignore_ascii_case("keep-alive"));
        }
        headers.append(name, value);
    }
    if chunked && content_length.is_some() {
        return Err(invalid);
    }
    let framing = if chunked {
        Framing::Chunked
    } else if let Some(length) = content_length {
        Framing::Length(length)
    } else {
        Framing::Unspecified
    };
    Ok(ParsedFields { headers, framing, close })
}

fn parse_request_head(
    input: &mut IoBuf,
    remote_addr: SocketAddr,
    options: &HttpServerOptions,
) -> Result<Option<Http1ServerRequest>, StatusCode> {
    parse_head(input, options.max_header_size, |bytes| {
        let mut raw_headers = [httparse::EMPTY_HEADER; MAX_FIELDS];
        let mut parsed = httparse::Request::new(&mut raw_headers);
        let header_len = match parsed.parse(bytes) {
            Ok(httparse::Status::Complete(size)) => size,
            Ok(httparse::Status::Partial) => return Ok(None),
            Err(_) => return Err(StatusCode::BAD_REQUEST),
        };
        let method = parsed
            .method
            .and_then(|value| Method::from_bytes(value.as_bytes()).ok())
            .ok_or(StatusCode::BAD_REQUEST)?;
        let target = parsed.path.ok_or(StatusCode::BAD_REQUEST)?;
        let version = parsed.version.ok_or(StatusCode::BAD_REQUEST)?;
        let ParsedFields { headers, framing, close } = parse_fields(parsed.headers, Some(version))?;
        let body = framing.decoder(None, options.max_body_size)?;
        let (path, query) = target
            .split_once('?')
            .map_or((target, None), |(path, query)| (path, Some(query.to_owned())));
        let path = path.to_owned();
        Ok(Some((
            header_len,
            Http1ServerRequest {
                request: HttpRequest {
                    method,
                    version: http_version(version),
                    path,
                    query,
                    headers,
                    body: crate::http::Incoming::buffered(IoBuf::new()),
                    path_parameters: Default::default(),
                    remote_addr,
                },
                body,
                close_after_response: close,
            },
        )))
    })
}

fn encode_request(request: Request<IoBuf>) -> crate::Result<IoBuf> {
    let (mut parts, mut body) = request.into_parts();
    if parts.headers.contains_key(http::header::TRANSFER_ENCODING) {
        return Err(crate::Error::Protocol(
            "HTTP/1 client does not support transfer-encoding".into(),
        ));
    }
    set_framing(&mut parts.headers, Some(body.len() as u64));
    let mut frame = encode_request_head(parts);
    frame.append_movable(&mut body);
    Ok(frame)
}

fn write_fields(builder: &mut crate::IoBufBuilder, headers: &HeaderMap) {
    for (name, value) in headers {
        builder.put_slice(name.as_str().as_bytes());
        builder.put_slice(b": ");
        builder.put_slice(value.as_bytes());
        builder.put_slice(b"\r\n");
    }
}

fn encode_request_head(parts: http::request::Parts) -> IoBuf {
    let target = parts.uri.path_and_query().map_or("/", |target| target.as_str());
    let version = match parts.version {
        http::Version::HTTP_10 => "HTTP/1.0",
        _ => "HTTP/1.1",
    };
    let mut builder = crate::IoBufBuilder::new();
    builder.put_slice(parts.method.as_str().as_bytes());
    builder.put_slice(b" ");
    builder.put_slice(target.as_bytes());
    builder.put_slice(b" ");
    builder.put_slice(version.as_bytes());
    builder.put_slice(b"\r\n");
    write_fields(&mut builder, &parts.headers);
    builder.put_slice(b"\r\n");
    builder.finish()
}

fn parse_response_head(
    input: &mut IoBuf,
    options: &HttpClientResponseOptions,
) -> Result<Option<Http1ClientResponseHead>, StatusCode> {
    parse_head(input, options.max_header_size, |bytes| {
        let mut raw_headers = [httparse::EMPTY_HEADER; MAX_FIELDS];
        let mut parsed = httparse::Response::new(&mut raw_headers);
        let header_len = match parsed.parse(bytes) {
            Ok(httparse::Status::Complete(size)) => size,
            Ok(httparse::Status::Partial) => return Ok(None),
            Err(_) => return Err(StatusCode::BAD_GATEWAY),
        };
        let status = parsed
            .code
            .and_then(|code| StatusCode::from_u16(code).ok())
            .ok_or(StatusCode::BAD_GATEWAY)?;
        let version = parsed.version.ok_or(StatusCode::BAD_GATEWAY)?;
        let ParsedFields { headers, framing, .. } = parse_fields(parsed.headers, None)?;
        let body = framing.decoder(Some(status), options.max_body_size)?;
        let mut response = Response::new(());
        *response.status_mut() = status;
        *response.version_mut() = http_version(version);
        *response.headers_mut() = headers;
        Ok(Some((header_len, Http1ClientResponseHead { response, body })))
    })
}

fn delimiter_position<const N: usize>(
    input: &IoBuf,
    needle: &[u8; N],
    length: usize,
) -> Option<usize> {
    if let Some(bytes) = input.chunk().get(..length) {
        return bytes.windows(N).position(|part| part == needle);
    }
    // Only CRLF and CRLFCRLF are searched. A fixed rolling window also
    // handles a delimiter split across any number of blocks.
    let mut window = [0; N];
    for (index, &byte) in input.chunks().flatten().take(length).enumerate() {
        window.rotate_left(1);
        window[N - 1] = byte;
        if index + 1 >= N && window == *needle {
            return Some(index + 1 - N);
        }
    }
    None
}

fn find_bytes<const N: usize>(
    input: &IoBuf,
    needle: &[u8; N],
    limit: usize,
) -> Result<Option<usize>, Http1Error> {
    let length = input.len().min(limit.saturating_add(N));
    if let Some(position) = delimiter_position(input, needle, length) {
        return Ok(Some(position));
    }
    if input.len() > limit {
        Err(Http1Error::from_status(StatusCode::BAD_GATEWAY))
    } else {
        Ok(None)
    }
}

fn parse_chunk_size(line: &[u8]) -> Result<usize, Http1Error> {
    let number = line.split(|byte| *byte == b';').next().unwrap_or_default();
    std::str::from_utf8(number)
        .ok()
        .and_then(|text| usize::from_str_radix(text.trim(), 16).ok())
        .ok_or_else(|| Http1Error::from_status(StatusCode::BAD_GATEWAY))
}

fn parse_trailers(bytes: &[u8]) -> Result<HeaderMap, Http1Error> {
    let mut trailers = HeaderMap::new();
    for line in bytes.split(|byte| *byte == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            continue;
        }
        let Some(colon) = line.iter().position(|byte| *byte == b':') else {
            return Err(Http1Error::from_status(StatusCode::BAD_GATEWAY));
        };
        let name = HeaderName::from_bytes(&line[..colon])
            .map_err(|_| Http1Error::from_status(StatusCode::BAD_GATEWAY))?;
        let value = HeaderValue::from_bytes(line[colon + 1..].trim_ascii())
            .map_err(|_| Http1Error::from_status(StatusCode::BAD_GATEWAY))?;
        trailers.append(name, value);
    }
    Ok(trailers)
}

fn is_chunked_only(value: &str) -> bool {
    value.trim().eq_ignore_ascii_case("chunked")
}

fn encode_response(mut response: HttpResponse, close: bool) -> IoBuf {
    let length = response.body.len() as u64;
    set_framing(&mut response.headers, Some(length));
    let mut frame = response_head(&mut response, close);
    frame.append_movable(&mut response.body);
    frame
}

fn encode_response_head(
    response: &mut HttpResponse,
    content_length: Option<u64>,
    close: bool,
) -> IoBuf {
    response.headers.remove(http::header::CONTENT_LENGTH);
    response.headers.remove(http::header::TRANSFER_ENCODING);
    set_framing(&mut response.headers, content_length);
    response_head(response, close)
}

fn set_framing(headers: &mut HeaderMap, length: Option<u64>) {
    match length {
        Some(n) => headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from(n)),
        None => {
            headers.insert(http::header::TRANSFER_ENCODING, HeaderValue::from_static("chunked"))
        }
    };
}

fn response_head(response: &mut HttpResponse, close: bool) -> IoBuf {
    if close {
        response.headers.insert(http::header::CONNECTION, HeaderValue::from_static("close"));
    }
    let reason = response.status.canonical_reason().unwrap_or("Unknown");
    let mut builder = crate::IoBufBuilder::new();
    builder.put_slice(b"HTTP/1.1 ");
    builder.put_slice(response.status.as_str().as_bytes());
    builder.put_slice(b" ");
    builder.put_slice(reason.as_bytes());
    builder.put_slice(b"\r\n");
    write_fields(&mut builder, &response.headers);
    builder.put_slice(b"\r\n");
    builder.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fragmented(bytes: &[u8], width: usize) -> IoBuf {
        let mut input = IoBuf::new();
        for part in bytes.chunks(width) {
            let mut builder = crate::IoBufBuilder::new();
            builder.put_slice(part);
            input.append_movable(&mut builder.finish());
        }
        input
    }

    #[test]
    fn fragmented_heads_leave_partial_input_and_body_untouched() {
        let wire = b"\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nbody";
        let options = HttpClientResponseOptions::default();
        for width in 1..wire.len() {
            let mut input = fragmented(wire, width);
            let head = parse_response_head(&mut input, &options).unwrap().unwrap();
            assert_eq!(head.body.size_hint().upper(), Some(4));
            assert_eq!(input.peek(), Some(*b"body"));
            assert_eq!(input.len(), 4);
        }
        let mut partial = fragmented(b"HTTP/1.1 200 OK\r\nX-Value: abc\r\n\r", 2);
        let len = partial.len();
        assert!(parse_response_head(&mut partial, &options).unwrap().is_none());
        assert_eq!(partial.len(), len);
    }

    #[test]
    fn fragmented_requests_preserve_configured_header_limits() {
        let remote = "127.0.0.1:1234".parse().unwrap();
        for size in [64, 2048, 8192, 40 * 1024] {
            let wire = format!("GET / HTTP/1.1\r\nX-Test: {}\r\n\r\nnext", "a".repeat(size));
            let mut input = fragmented(wire.as_bytes(), 17);
            let small = HttpServerOptions::default().max_header_size(32);
            assert!(matches!(
                parse_request_head(&mut input, remote, &small),
                Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE)
            ));
            assert_eq!(input.len(), wire.len());
            let options = HttpServerOptions::default().max_header_size(wire.len());
            let head = parse_request_head(&mut input, remote, &options).unwrap().unwrap();
            assert_eq!(head.request.headers["x-test"].as_bytes().len(), size);
            assert_eq!(input.peek(), Some(*b"next"));
        }
    }

    #[test]
    fn ambiguous_framing_is_rejected_in_both_directions() {
        for fields in [
            [("Content-Length", "1"), ("Content-Length", "2")],
            [("Content-Length", "1"), ("Transfer-Encoding", "chunked")],
        ] {
            let raw =
                fields.map(|(name, value)| httparse::Header { name, value: value.as_bytes() });
            assert!(matches!(parse_fields(&raw, Some(1)), Err(StatusCode::BAD_REQUEST)));
            assert!(matches!(parse_fields(&raw, None), Err(StatusCode::BAD_GATEWAY)));
        }
    }

    #[test]
    fn connection_and_framing_defaults_depend_on_message_kind() {
        let request = parse_fields(&[], Some(0)).unwrap();
        assert!(request.close);
        assert_eq!(request.framing.decoder(None, 10).unwrap().size_hint().upper(), Some(0));
        let keep_alive = [httparse::Header { name: "Connection", value: b"keep-alive" }];
        assert!(!parse_fields(&keep_alive, Some(0)).unwrap().close);
        assert!(
            Framing::Unspecified.decoder(Some(StatusCode::OK), 10).unwrap().is_close_delimited()
        );
        assert_eq!(
            Framing::Length(20)
                .decoder(Some(StatusCode::NOT_MODIFIED), 10)
                .unwrap()
                .size_hint()
                .upper(),
            Some(0)
        );
        assert!(matches!(
            Framing::Length(20).decoder(None, 10),
            Err(StatusCode::PAYLOAD_TOO_LARGE)
        ));
    }

    #[test]
    fn chunked_decoder_stops_before_the_next_response() {
        let mut decoder = Http1BodyDecoder::chunked(3);
        let mut input = fragmented(b"3;ext=1\r\nabc\r\n0\r\nX-Result: ok\r\n\r\nnext", 1);
        assert!(
            matches!(decoder.decode(&mut input).unwrap(), Some(BodyDecodeEvent::Frame(Frame::Data(data))) if data.peek() == Some(*b"abc"))
        );
        assert!(
            matches!(decoder.decode(&mut input).unwrap(), Some(BodyDecodeEvent::Frame(Frame::Trailers(t))) if t["x-result"] == "ok")
        );
        assert!(matches!(decoder.decode(&mut input).unwrap(), Some(BodyDecodeEvent::End)));
        assert_eq!(input.peek(), Some(*b"next"));
    }
}
