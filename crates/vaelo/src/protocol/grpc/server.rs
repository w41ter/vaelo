// SPDX-License-Identifier: Apache-2.0

//! gRPC server adapter over the HTTP/2 connection engine.

use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use tokio_util::sync::CancellationToken;

use super::framing::{MessageDirection, MessageStreamDecoder, encode_message};
use super::metadata::{
    append_metadata, append_metadata_unchecked, encode_grpc_message, encode_status_details,
    metadata_from_headers, validate_metadata,
};
use super::{GrpcOptions, GrpcServerOptions, status_from_h2_reset};
use crate::protocol::http2::H2Error;
use crate::protocol::http2::connection::{
    AcceptedStream, FlowCredit, H2DirectSend, H2RecvStream, H2SendStream, H2Stream, PackedUnary,
    ReceivedEvent, RecvStreamError, SendHeaders, SendHeadersError,
};
use crate::protocol::http2::hpack::{
    DeferredHeaders, HeaderBlock, HeaderField, HeaderIndexing, HpackEncoder,
};
use crate::runtime::TimeScheduler;
use crate::runtime::profile::h2::{Step, Timeline};
use crate::server::{MethodId, ServerCall, ServerReply, ServerRequestContext, ServerResponseBody};
use crate::{
    IoBuf, MetadataMap, MethodKind, RequestProtocol, ServerResponse, ServiceRegistry, Status,
    StatusCode,
};

const TIMELINE: Timeline = Timeline::server();

pub(crate) struct GrpcServerRecvStream {
    h2: H2RecvStream,
    decoder: MessageStreamDecoder,
    messages: VecDeque<IoBuf>,
    credits: Vec<FlowCredit>,
    release_credits_when_empty: bool,
    terminal: bool,
}

impl GrpcServerRecvStream {
    fn new(h2: H2RecvStream, terminal: bool, max_message_size: usize) -> Self {
        Self {
            h2,
            decoder: MessageStreamDecoder::new(max_message_size, MessageDirection::Request),
            messages: VecDeque::new(),
            credits: Vec::new(),
            release_credits_when_empty: false,
            terminal,
        }
    }

    pub(crate) fn poll_message(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<Option<IoBuf>, Status>> {
        if let Some(message) = self.messages.pop_front() {
            self.release_credits_if_possible();
            return Poll::Ready(Ok(Some(message)));
        }
        if self.terminal {
            return Poll::Ready(Ok(None));
        }
        loop {
            match std::pin::pin!(self.h2.recv()).poll(context) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(server_recv_status(error))),
                Poll::Ready(Ok(None)) => {
                    return Poll::Ready(Err(Status::new(
                        StatusCode::Internal,
                        "gRPC request ended unexpectedly",
                    )));
                }
                Poll::Ready(Ok(Some(ReceivedEvent::Data(data)))) => {
                    let (payload, end_stream, credit) = data.into_parts_with_credit();
                    self.credits.extend(credit);
                    let messages = &mut self.messages;
                    self.decoder.push_each(payload, end_stream, |message| {
                        messages.push_back(message);
                        Ok(())
                    })?;
                    // The decoder has taken ownership of this DATA payload and
                    // bounds its partial-message buffer by the configured
                    // maximum message size. H2 credit therefore no longer has
                    // to wait for the complete gRPC message. Waiting until the
                    // decoder becomes idle deadlocks every message larger than
                    // the initial H2 window: the peer needs WINDOW_UPDATE to
                    // send the remainder that would make the decoder idle.
                    self.release_credits_when_empty = true;
                    self.release_credits_if_possible();
                    if end_stream {
                        self.terminal = true;
                    }
                    if let Some(message) = self.messages.pop_front() {
                        self.release_credits_if_possible();
                        return Poll::Ready(Ok(Some(message)));
                    }
                    if self.terminal {
                        self.credits.clear();
                        return Poll::Ready(Ok(None));
                    }
                }
                Poll::Ready(Ok(Some(ReceivedEvent::Headers { headers, end_stream, trailers }))) => {
                    if !trailers || !end_stream {
                        return Poll::Ready(Err(Status::new(
                            StatusCode::Internal,
                            "invalid gRPC request trailers",
                        )));
                    }
                    validate_request_trailers(&headers)?;
                    self.decoder.finish()?;
                    self.terminal = true;
                    self.credits.clear();
                    return Poll::Ready(Ok(None));
                }
            }
        }
    }

    fn release_credits_if_possible(&mut self) {
        if self.messages.is_empty() && self.release_credits_when_empty {
            self.credits.clear();
            self.release_credits_when_empty = false;
        }
    }
}

fn server_recv_status(error: RecvStreamError) -> Status {
    match error {
        RecvStreamError::Reset(code) => status_from_h2_reset(code),
        RecvStreamError::ResourceExhausted => {
            Status::new(StatusCode::ResourceExhausted, "HTTP/2 stream resources exhausted")
        }
        _ => Status::new(StatusCode::Unavailable, "HTTP/2 request stream failed"),
    }
}

pub(crate) enum UnaryHeaders {
    Decoded(HeaderBlock),
    Deferred(DeferredHeaders),
}

impl UnaryHeaders {
    fn decode(self) -> Result<HeaderBlock, H2Error> {
        match self {
            Self::Decoded(headers) => Ok(headers),
            Self::Deferred(headers) => {
                let _time = TIMELINE.scope(Step::ReadHpackDeferred);
                headers.decode()
            }
        }
    }
}

pub(crate) struct PendingRequest {
    headers: UnaryHeaders,
    method: MethodId,
    context: UnaryRequestContext,
    send: H2SendStream,
    decoder: MessageStreamDecoder,
    terminal: bool,
    message: Option<IoBuf>,
}

pub(crate) struct ReadyRequest {
    headers: UnaryHeaders,
    method: MethodId,
    stream: ReadyStream,
    message: Result<IoBuf, Status>,
}

enum ReadyStream {
    Bound(H2SendStream, UnaryRequestContext),
    Packed(H2Stream),
}

pub(crate) struct UnaryRequestContext {
    deadline: Option<Instant>,
    cancellation: CancellationToken,
}

struct PreparedUnaryRequest {
    method: MethodId,
    context: UnaryRequestContext,
    send: H2SendStream,
    message: Result<IoBuf, Status>,
    metadata: MetadataMap,
}

impl PendingRequest {
    pub(crate) fn new(
        services: &ServiceRegistry,
        accepted: AcceptedStream,
        config: GrpcServerOptions,
    ) -> Result<Self, AcceptedStream> {
        let Some((method, context)) = Self::resolve(services, &accepted.headers) else {
            return Err(accepted);
        };
        let AcceptedStream { stream, headers, end_stream } = accepted;
        Ok(Self::from_stream(
            stream,
            UnaryHeaders::Decoded(headers),
            method,
            context,
            end_stream,
            config,
        ))
    }

    pub(crate) fn resolve(
        services: &ServiceRegistry,
        headers: &HeaderBlock,
    ) -> Option<(MethodId, UnaryRequestContext)> {
        let (method, kind) = resolve_method(services, headers).ok()?;
        if kind != MethodKind::Unary {
            return None;
        }
        let deadline = request_deadline(headers).ok()?;
        Some((method, UnaryRequestContext { deadline, cancellation: CancellationToken::new() }))
    }

    pub(crate) fn from_stream(
        stream: H2Stream,
        headers: UnaryHeaders,
        method: MethodId,
        context: UnaryRequestContext,
        end_stream: bool,
        config: GrpcServerOptions,
    ) -> Self {
        let send = stream.into_unary_send(&context.cancellation);
        Self {
            headers,
            method,
            context,
            send,
            decoder: MessageStreamDecoder::new(
                config.limits.max_decoding_message_size,
                MessageDirection::Request,
            ),
            terminal: end_stream,
            message: None,
        }
    }

    pub(crate) fn validate_headers(self) -> Result<(), H2Error> {
        self.headers.decode().map(drop)
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.context.deadline
    }

    pub(crate) fn receive(&mut self, event: ReceivedEvent) -> Result<(), Status> {
        match event {
            ReceivedEvent::Data(data) => {
                let (payload, end_stream, credit) = data.into_parts_with_credit();
                let message = &mut self.message;
                let result = self.decoder.push_each(payload, end_stream, |next| {
                    if message.replace(next).is_some() {
                        return Err(Status::new(
                            StatusCode::InvalidArgument,
                            "gRPC method expects exactly one request message",
                        ));
                    }
                    Ok(())
                });
                drop(credit);
                result?;
                self.terminal |= end_stream;
            }
            ReceivedEvent::Headers { headers, end_stream, trailers } => {
                if !trailers || !end_stream {
                    return Err(Status::new(StatusCode::Internal, "invalid gRPC request trailers"));
                }
                validate_request_trailers(&headers)?;
                self.decoder.finish()?;
                self.terminal = true;
            }
        }
        Ok(())
    }

    pub(crate) fn take_ready(&mut self) -> Option<Option<Result<IoBuf, Status>>> {
        if self.context.cancellation.is_cancelled() {
            return Some(None);
        }
        if self.deadline().is_some_and(|deadline| deadline <= Instant::now()) {
            return Some(Some(Err(Status::deadline_exceeded("gRPC deadline exceeded"))));
        }
        self.terminal.then(|| {
            Some(self.message.take().ok_or_else(|| {
                Status::new(
                    StatusCode::InvalidArgument,
                    "gRPC method expects one request message, received none",
                )
            }))
        })
    }

    pub(crate) fn finish(self, message: Result<IoBuf, Status>) -> ReadyRequest {
        TIMELINE.point(self.send.trace_id(), "request_ready");
        ReadyRequest {
            headers: self.headers,
            method: self.method,
            stream: ReadyStream::Bound(self.send, self.context),
            message,
        }
    }
}

impl ReadyRequest {
    pub(crate) fn is_packed(&self) -> bool {
        matches!(self.stream, ReadyStream::Packed(_))
    }

    pub(crate) fn from_packed(
        stream: H2Stream,
        headers: HeaderBlock,
        method: MethodId,
        message: IoBuf,
    ) -> Self {
        TIMELINE.point(stream.trace_id(), "request_ready");
        Self {
            headers: UnaryHeaders::Decoded(headers),
            method,
            stream: ReadyStream::Packed(stream),
            message: Ok(message),
        }
    }

    pub(crate) fn trace_id(&self) -> u32 {
        match &self.stream {
            ReadyStream::Bound(send, _) => send.trace_id(),
            ReadyStream::Packed(stream) => stream.trace_id(),
        }
    }
}

impl UnaryRequestContext {
    pub(crate) fn without_deadline() -> Self {
        Self { deadline: None, cancellation: CancellationToken::new() }
    }

    pub(crate) fn has_deadline(&self) -> bool {
        self.deadline.is_some()
    }
}

async fn read_single_request(mut recv: GrpcServerRecvStream) -> Result<IoBuf, Status> {
    let mut message = None;
    while let Some(next) = poll_fn(|cx| recv.poll_message(cx)).await? {
        if message.replace(next).is_some() {
            return Err(Status::new(
                StatusCode::InvalidArgument,
                "gRPC method expects exactly one request message",
            ));
        }
    }
    message.ok_or_else(|| {
        Status::new(
            StatusCode::InvalidArgument,
            "gRPC method expects one request message, received none",
        )
    })
}

pub(crate) async fn handle_grpc_request(
    remote_addr: SocketAddr,
    services: ServiceRegistry,
    accepted: AcceptedStream,
    config: GrpcServerOptions,
) -> Result<(), Status> {
    let AcceptedStream { stream, headers, end_stream } = accepted;
    let (mut send, recv) = stream.split();
    let ((method, kind), context) = match resolve_method(&services, &headers).and_then(|route| {
        let mut context = request_context(remote_addr, &headers)?;
        context.metadata = metadata_from_headers(&headers)
            .map_err(|error| Status::new(StatusCode::InvalidArgument, error.to_string()))?;
        Ok((route, context))
    }) {
        Ok(resolved) => resolved,
        Err(status) => {
            log::warn!("gRPC request rejected: remote={remote_addr}, status={status}");
            return send_response(&mut send, ServerResponse::failed(status), config.limits)
                .finish()
                .await;
        }
    };
    let deadline = context.deadline;
    let cancellation = context.cancellation.clone();
    recv.set_cancellation(&cancellation);
    let prepare_call = async move {
        let request =
            GrpcServerRecvStream::new(recv, end_stream, config.limits.max_decoding_message_size);
        let call = match kind {
            MethodKind::Unary | MethodKind::ServerStreaming => {
                let message = read_single_request(request).await?;
                services.start_resolved(method, context, message)
            }
            MethodKind::ClientStreaming | MethodKind::BidirectionalStreaming => services
                .start_stream_resolved(
                    method,
                    context,
                    crate::client::RawStreaming::server(request),
                ),
        };
        Ok(call)
    };
    handle_call(send, prepare_call, None, kind, deadline, cancellation, config).await
}

fn prepare_unary_request(request: ReadyRequest) -> Result<PreparedUnaryRequest, Status> {
    let ReadyRequest { headers, method, stream, mut message } = request;
    let (send, context) = match stream {
        ReadyStream::Bound(send, context) => (send, context),
        ReadyStream::Packed(stream) => {
            let context = UnaryRequestContext::without_deadline();
            let send = stream.into_packed_unary_send(&context.cancellation);
            (send, context)
        }
    };
    let headers = match headers.decode() {
        Ok(headers) => headers,
        Err(error) => {
            send.fail_compression();
            return Err(Status::internal(error.to_string()));
        }
    };
    let metadata = {
        let _time = TIMELINE.scope(Step::ReadMetadata);
        match metadata_from_headers(&headers) {
            Ok(metadata) => metadata,
            Err(error) => {
                message = Err(Status::new(StatusCode::InvalidArgument, error.to_string()));
                MetadataMap::new()
            }
        }
    };
    drop(headers);
    Ok(PreparedUnaryRequest { method, context, send, message, metadata })
}

pub(crate) fn handle_unary_request(
    services: &ServiceRegistry,
    request: ReadyRequest,
    remote_addr: SocketAddr,
    config: GrpcServerOptions,
) -> impl Future<Output = Result<(), Status>> + Send + '_ {
    // The service task calls this on its first poll. Release the header
    // storage before constructing the future that can suspend in the handler.
    handle_prepared_unary_request(services, prepare_unary_request(request), remote_addr, config)
}

async fn handle_prepared_unary_request(
    services: &ServiceRegistry,
    request: Result<PreparedUnaryRequest, Status>,
    remote_addr: SocketAddr,
    config: GrpcServerOptions,
) -> Result<(), Status> {
    let PreparedUnaryRequest { mut send, method, context, metadata, message } = request?;
    let UnaryRequestContext { deadline, cancellation } = context;
    let message = match message {
        Ok(message) => message,
        Err(status) => {
            if cancellation.is_cancelled() {
                return Ok(());
            }
            if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
                return send_deadline_exceeded(&mut send);
            }
            send_response(&mut send, ServerResponse::failed(status), config.limits)
                .finish()
                .await?;
            // Let the writer take the error headers before endpoint cleanup can
            // reset an unfinished request body.
            return poll_fn(|cx| send.poll_flush(cx))
                .await
                .map_err(|_| Status::unavailable("failed to send gRPC error response"));
        }
    };
    let handler_cancellation = cancellation.clone();
    let prepare_call = async move {
        let context = grpc_context(remote_addr, deadline, handler_cancellation, metadata);
        Ok(services.start_resolved(method, context, message))
    };
    handle_call(send, prepare_call, None, MethodKind::Unary, deadline, cancellation, config).await
}

pub(crate) struct PackedUnaryTask {
    state: PackedTaskState,
    remote_addr: SocketAddr,
    config: GrpcServerOptions,
}

enum PackedTaskState {
    Request(ServiceRegistry, ReadyRequest),
    Pending(Pin<Box<dyn Future<Output = Result<(), Status>> + Send>>),
    Done,
}

impl PackedUnaryTask {
    pub(crate) fn new(
        services: ServiceRegistry,
        request: ReadyRequest,
        remote_addr: SocketAddr,
        config: GrpcServerOptions,
    ) -> Self {
        Self { state: PackedTaskState::Request(services, request), remote_addr, config }
    }

    fn complete(&self, result: Result<(), Status>) -> Poll<()> {
        if let Err(error) = result {
            let remote = self.remote_addr;
            log::warn!("HTTP/2 gRPC stream failed: remote={remote}, error={error}");
        }
        Poll::Ready(())
    }

    fn poll_slow(
        &mut self,
        cx: &mut Context<'_>,
        mut future: Pin<Box<dyn Future<Output = Result<(), Status>> + Send>>,
    ) -> Poll<()> {
        match future.as_mut().poll(cx) {
            Poll::Ready(result) => self.complete(result),
            Poll::Pending => {
                self.state = PackedTaskState::Pending(future);
                Poll::Pending
            }
        }
    }
}

impl Future for PackedUnaryTask {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let task = self.get_mut();
        let (services, request) = match std::mem::replace(&mut task.state, PackedTaskState::Done) {
            PackedTaskState::Request(services, request) => (services, request),
            PackedTaskState::Pending(future) => return task.poll_slow(cx, future),
            PackedTaskState::Done => unreachable!("completed unary service task polled again"),
        };
        let remote = task.remote_addr;
        let config = task.config;
        let trace_id = request.trace_id();
        TIMELINE.point(trace_id, "handler_started");
        let prepared = prepare_unary_request(request);
        let Ok(PreparedUnaryRequest { mut send, method, context, metadata, message: Ok(message) }) =
            prepared
        else {
            return task.poll_slow(
                cx,
                Box::pin(async move {
                    handle_prepared_unary_request(&services, prepared, remote, config).await
                }),
            );
        };
        let UnaryRequestContext { cancellation, deadline } = context;
        debug_assert!(deadline.is_none());
        if cancellation.is_cancelled() {
            return Poll::Ready(());
        }
        let execute = TIMELINE.scope(Step::ServiceExecute);
        let context = grpc_context(remote, None, cancellation.clone(), metadata);
        let mut call = services.start_resolved(method, context, message);
        let reply = call.poll_reply(cx);
        drop(execute);
        let Poll::Ready(reply) = reply else {
            // The method future is already pinned inside ServerCall. Its
            // first poll registered this task's waker before we move the handle.
            return task.poll_slow(
                cx,
                Box::pin(handle_call(
                    send,
                    std::future::pending(),
                    Some(call),
                    MethodKind::Unary,
                    None,
                    cancellation,
                    config,
                )),
            );
        };
        drop(call);
        TIMELINE.point(trace_id, "response_ready");
        let response = match reply {
            ServerReply::PackedGrpc(packed) => {
                match check_response_size(packed.data_len, config.limits) {
                    Ok(()) => return task.complete(send_packed_response(&mut send, packed)),
                    Err(status) => ServerResponse::failed(status),
                }
            }
            ServerReply::Response(response) => response,
        };
        task.poll_slow(
            cx,
            Box::pin(async move {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => Ok(()),
                    result = send_response(&mut send, response, config.limits).finish() => result,
                }
            }),
        )
    }
}

async fn handle_call(
    mut send: H2SendStream,
    prepare_call: impl Future<Output = Result<ServerCall, Status>> + Send,
    mut started: Option<ServerCall>,
    kind: MethodKind,
    deadline: Option<Instant>,
    cancellation: CancellationToken,
    config: GrpcServerOptions,
) -> Result<(), Status> {
    let trace_id = send.trace_id();
    let mut already_polled = started.is_some();
    let work = async {
        let execute_time = TIMELINE.scope(Step::ServiceExecute);
        let response = if let Some(call) = &mut started {
            poll_fn(|cx| {
                if std::mem::take(&mut already_polled) {
                    Poll::Pending
                } else {
                    call.poll_reply(cx)
                }
            })
            .await
        } else {
            match prepare_call.await {
                Ok(call) => {
                    let call = started.insert(call);
                    let response = poll_fn(|cx| call.poll_reply(cx)).await;
                    response
                }
                Err(status) => ServerReply::Response(ServerResponse::failed(status)),
            }
        };
        drop(started.take());
        drop(execute_time);
        TIMELINE.point(trace_id, "response_ready");
        let response = match response {
            ServerReply::Response(response) => response,
            ServerReply::PackedGrpc(packed) => {
                if let Err(status) = check_response_size(packed.data_len, config.limits) {
                    ServerResponse::failed(status)
                } else {
                    return send_packed_response(&mut send, packed);
                }
            }
        };
        send_response(&mut send, response, config.limits).finish().await
    };
    let wait_for_deadline = async {
        match deadline {
            Some(deadline) => TimeScheduler::wait_until(deadline)
                .await
                .map_err(|_| Status::resource_exhausted("gRPC deadline resources exhausted"))?,
            None => std::future::pending().await,
        }
        cancellation.cancel();
        Ok::<(), Status>(())
    };
    let expired = tokio::select! {
        biased;
        _ = cancellation.cancelled() => false,
        result = wait_for_deadline => {
            result?;
            true
        }
        result = work => return result,
    };

    let started_unary =
        started.filter(|_| kind == MethodKind::Unary && config.continue_unary_on_cancel);
    let result = if expired { send_deadline_exceeded(&mut send) } else { Ok(()) };
    drop(send);
    if let Some(mut call) = started_unary {
        // The RPC has ended. Reuse its task to finish the handler after releasing
        // transport state.
        drop(poll_fn(|cx| call.poll_reply(cx)).await);
    }
    result
}

fn resolve_method(
    services: &ServiceRegistry,
    headers: &HeaderBlock,
) -> Result<(MethodId, MethodKind), Status> {
    if headers.pseudo.method.as_deref() != Some(b"POST".as_slice()) {
        return Err(Status::new(StatusCode::Unimplemented, "gRPC requires POST"));
    }
    let path = headers
        .pseudo
        .path
        .as_deref()
        .and_then(|path| std::str::from_utf8(path).ok())
        .ok_or_else(|| Status::new(StatusCode::Unimplemented, "invalid gRPC path"))?;
    let (service, method) = parse_grpc_path(path)
        .ok_or_else(|| Status::new(StatusCode::Unimplemented, "invalid gRPC path"))?;
    services
        .resolve_with_kind(service, method)
        .ok_or_else(|| Status::new(StatusCode::Unimplemented, "unknown RPC method"))
}

fn request_context(
    remote_addr: SocketAddr,
    headers: &HeaderBlock,
) -> Result<ServerRequestContext, Status> {
    let deadline = request_deadline(headers)?;
    Ok(grpc_context(remote_addr, deadline, CancellationToken::new(), MetadataMap::new()))
}

fn request_deadline(headers: &HeaderBlock) -> Result<Option<Instant>, Status> {
    let (mut content_type, mut te, mut timeout) = (None, None, None);
    for field in headers.fields() {
        let value = Some(field.value.as_ref());
        match field.name.as_ref() {
            b"content-type" if content_type.is_none() => content_type = value,
            b"te" if te.is_none() => te = value,
            b"grpc-timeout" if timeout.is_none() => timeout = value,
            _ => {}
        }
    }
    let content_type = content_type
        .ok_or_else(|| Status::new(StatusCode::InvalidArgument, "missing gRPC content-type"))?;
    if !content_type.starts_with(b"application/grpc") {
        return Err(Status::new(StatusCode::InvalidArgument, "invalid gRPC content-type"));
    }
    if te != Some(b"trailers".as_slice()) {
        return Err(Status::new(StatusCode::InvalidArgument, "gRPC requires TE: trailers"));
    }

    Ok(timeout.map(parse_grpc_timeout).transpose()?.map(|timeout| Instant::now() + timeout))
}

fn grpc_context(
    remote_addr: SocketAddr,
    deadline: Option<Instant>,
    cancellation: CancellationToken,
    metadata: MetadataMap,
) -> ServerRequestContext {
    ServerRequestContext {
        remote_addr,
        protocol: RequestProtocol::Grpc,
        deadline,
        cancellation,
        metadata,
        log_id: None,
        request_id: None,
        attachment: IoBuf::new(),
    }
}

fn validate_request_trailers(headers: &HeaderBlock) -> Result<(), Status> {
    if header_value(headers, b"grpc-status").is_some_and(|value| value != b"0") {
        return Err(Status::new(StatusCode::Internal, "client sent non-OK gRPC trailers"));
    }
    Ok(())
}

enum SendResponse<'a> {
    Ready(Result<(), Status>),
    Pending(Pin<Box<dyn Future<Output = Result<(), Status>> + Send + 'a>>),
}

impl SendResponse<'_> {
    async fn finish(self) -> Result<(), Status> {
        match self {
            Self::Ready(result) => result,
            Self::Pending(future) => future.await,
        }
    }
}

static OK_HEADERS: LazyLock<Bytes> = LazyLock::new(|| {
    HpackEncoder::encode_prefix(&response_headers()).expect("gRPC response headers").bytes
});

static OK_TRAILERS: LazyLock<Bytes> = LazyLock::new(|| {
    HpackEncoder::encode_prefix(&response_trailers(None, &MetadataMap::new()))
        .expect("gRPC success trailers")
        .bytes
});

pub(crate) fn ok_trailers_bytes() -> &'static [u8] {
    &OK_TRAILERS
}

pub(crate) fn ok_headers_bytes() -> &'static [u8] {
    &OK_HEADERS
}

pub(crate) fn pack_response(
    message: &impl prost::Message,
    size: usize,
) -> Option<Result<PackedUnary, Status>> {
    PackedUnary::encode(
        &OK_HEADERS,
        size.saturating_add(super::framing::MESSAGE_PREFIX_LEN),
        Some(&OK_TRAILERS),
        |body| {
            super::framing::encode_prefix(body, size, usize::MAX, MessageDirection::Response)?;
            crate::protocol::encode_prost_with_len(message, body, size)
                .map_err(|error| Status::internal(format!("encode protobuf response: {error}")))
        },
    )
}

fn check_response_size(encoded_len: usize, config: GrpcOptions) -> Result<(), Status> {
    let size = encoded_len
        .checked_sub(super::framing::MESSAGE_PREFIX_LEN)
        .ok_or_else(|| Status::internal("missing gRPC response prefix"))?;
    if size > config.max_encoding_message_size {
        return Err(Status::resource_exhausted(format!(
            "gRPC response message size {size} exceeds encoding limit {}",
            config.max_encoding_message_size
        )));
    }
    Ok(())
}

fn send_packed_response(send: &mut H2SendStream, packed: PackedUnary) -> Result<(), Status> {
    let _time = TIMELINE.scope(Step::WriteGrpcResponse);
    send.send_direct(H2DirectSend::packed(packed))
        .map_err(|_| Status::unavailable("failed to send gRPC response"))
}

fn send_response<'a>(
    send: &'a mut H2SendStream,
    response: ServerResponse,
    config: GrpcOptions,
) -> SendResponse<'a> {
    let _time = TIMELINE.scope(Step::WriteGrpcResponse);
    let ServerResponse { body, status, metadata, trailing_metadata, .. } = response;
    let mut headers = (!metadata.is_empty()).then(response_headers);
    let status =
        headers.as_mut().and_then(|headers| append_metadata(headers, &metadata).err()).or(status);
    let encode = move |payload| {
        encode_message(payload, config.max_encoding_message_size, MessageDirection::Response)
    };
    let encoded = match (status, body) {
        (Some(status), _) => Err(status),
        (None, ServerResponseBody::Unary(payload)) => encode(payload).map(Some),
        (None, ServerResponseBody::GrpcUnary(payload)) => {
            check_response_size(payload.len(), config).map(|()| Some(payload))
        }
        (None, ServerResponseBody::Stream(messages)) => messages
            .into_iter()
            .try_fold(IoBuf::new(), |mut body, payload| {
                body.append_movable(&mut encode(payload)?);
                Ok(body)
            })
            .map(|body| (!body.is_empty()).then_some(body)),
        (None, ServerResponseBody::Incremental(mut stream)) => {
            return SendResponse::Pending(Box::pin(async move {
                let block = encode_response_headers(headers)?;
                send_headers_wait(send, SendHeaders::Encoded { block, has_pseudo: true }, false)
                    .await?;
                let mut terminal_status = None;
                while let Some(item) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
                    match item.and_then(encode) {
                        Ok(payload) => send_data_wait(send, payload, false).await?,
                        Err(status) => {
                            terminal_status = Some(status);
                            break;
                        }
                    }
                }
                let block = encode_response_trailers(terminal_status.as_ref(), &trailing_metadata)?;
                send_headers_wait(send, SendHeaders::Encoded { block, has_pseudo: false }, true)
                    .await
            }));
        }
    };

    let payload = match encoded {
        Ok(payload) => payload,
        Err(status) => {
            // Report failures before any body as a trailers-only response.
            let mut headers = headers.unwrap_or_else(response_headers);
            append_response_trailers(&mut headers, Some(&status), &trailing_metadata);
            return SendResponse::Ready(super::encode_headers(&headers, true).and_then(|block| {
                send.send_headers(SendHeaders::Encoded { block, has_pseudo: true }, true)
                    .map_err(|_| Status::unavailable("failed to send gRPC trailers-only response"))
            }));
        }
    };
    SendResponse::Ready((|| {
        let headers = encode_response_headers(headers)?;
        let trailers = encode_response_trailers(None, &trailing_metadata)?;
        send.send_complete_encoded(headers, payload, Some(trailers))
            .map_err(|_| Status::unavailable("failed to send gRPC response"))
    })())
}

fn send_deadline_exceeded(send: &mut H2SendStream) -> Result<(), Status> {
    let has_pseudo = !send.has_sent_headers();
    let mut headers = if has_pseudo { response_headers() } else { HeaderBlock::new() };
    let status = Status::deadline_exceeded("request deadline exceeded");
    append_response_trailers(&mut headers, Some(&status), &MetadataMap::new());
    let block = super::encode_headers(&headers, true)?;
    match send.send_headers(SendHeaders::Encoded { block, has_pseudo }, true) {
        Ok(()) | Err(SendHeadersError::Closed(_)) => Ok(()),
        Err(SendHeadersError::Full(_)) => {
            // An expired RPC cannot wait for the peer to consume queued data.
            send.cancel_handle().cancel();
            Ok(())
        }
        Err(SendHeadersError::AlreadySent(_)) => {
            Err(Status::internal("failed to send gRPC deadline status"))
        }
    }
}

fn encode_response_headers(headers: Option<HeaderBlock>) -> Result<IoBuf, Status> {
    match headers {
        Some(headers) => super::encode_headers(&headers, true),
        None => Ok(super::copy_header_bytes(&OK_HEADERS)),
    }
}

fn encode_response_trailers(
    status: Option<&Status>,
    metadata: &MetadataMap,
) -> Result<IoBuf, Status> {
    if status.is_none() && metadata.is_empty() {
        return Ok(super::copy_header_bytes(&OK_TRAILERS));
    }
    super::encode_headers(&response_trailers(status, metadata), true)
}

fn response_headers() -> HeaderBlock {
    let mut headers = HeaderBlock::new();
    headers.pseudo.status = Some(200);
    headers.push(HeaderField {
        name: Bytes::from_static(b"content-type"),
        value: Bytes::from_static(b"application/grpc"),
        indexing: HeaderIndexing::WithoutIndexing,
    });
    headers
}

fn response_trailers(status: Option<&Status>, metadata: &MetadataMap) -> HeaderBlock {
    let mut trailers = HeaderBlock::new();
    append_response_trailers(&mut trailers, status, metadata);
    trailers
}

fn append_response_trailers(
    trailers: &mut HeaderBlock,
    status: Option<&Status>,
    metadata: &MetadataMap,
) {
    let metadata_error = status
        .map(Status::metadata)
        .map(validate_metadata)
        .transpose()
        .and_then(|_| validate_metadata(metadata))
        .err()
        .map(|error| Status::new(StatusCode::Internal, error.message().to_owned()));
    let status = status.or(metadata_error.as_ref());
    let code = status.map_or(StatusCode::Ok, Status::code);
    trailers.push(HeaderField {
        name: Bytes::from_static(b"grpc-status"),
        value: Bytes::from(code.as_i32().to_string()),
        indexing: HeaderIndexing::NeverIndexed,
    });
    if let Some(status) = status
        && !status.message().is_empty()
    {
        trailers.push(HeaderField {
            name: Bytes::from_static(b"grpc-message"),
            value: encode_grpc_message(status.message()),
            indexing: HeaderIndexing::NeverIndexed,
        });
    }
    if let Some(status) = status {
        if !status.details().is_empty() {
            trailers.push(HeaderField {
                name: Bytes::from_static(b"grpc-status-details-bin"),
                value: encode_status_details(status.details()),
                indexing: HeaderIndexing::NeverIndexed,
            });
        }
        if metadata_error.is_none() {
            append_metadata_unchecked(trailers, status.metadata());
        }
    }
    if metadata_error.is_none() {
        append_metadata_unchecked(trailers, metadata);
    }
}

async fn send_data_wait(
    send: &mut H2SendStream,
    payload: IoBuf,
    end_stream: bool,
) -> Result<(), Status> {
    let mut payload = Some(payload);
    std::future::poll_fn(|context| send.poll_send_data(context, &mut payload, end_stream))
        .await
        .map_err(|_| Status::new(StatusCode::Unavailable, "failed to send gRPC response DATA"))
}

async fn send_headers_wait(
    send: &mut H2SendStream,
    headers: SendHeaders,
    end_stream: bool,
) -> Result<(), Status> {
    let mut headers = Some(headers);
    std::future::poll_fn(|context| send.poll_send_headers(context, &mut headers, end_stream))
        .await
        .map_err(|_| Status::new(StatusCode::Unavailable, "failed to send gRPC response headers"))
}

fn header_value<'a>(headers: &'a HeaderBlock, name: &[u8]) -> Option<&'a [u8]> {
    headers.fields().find(|field| field.name.as_ref() == name).map(|field| field.value.as_ref())
}

fn parse_grpc_timeout(value: &[u8]) -> Result<std::time::Duration, Status> {
    let invalid = || Status::new(StatusCode::InvalidArgument, "invalid grpc-timeout");
    if value.len() < 2 || value.len() > 9 {
        return Err(invalid());
    }
    let (unit, digits) = value.split_last().unwrap();
    let digits = digits.strip_prefix(b"+").unwrap_or(digits);
    if digits.is_empty() {
        return Err(invalid());
    }
    let mut amount = 0u64;
    for &byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return Err(invalid());
        }
        amount = amount * 10 + u64::from(digit);
    }
    let duration = match *unit {
        b'H' => std::time::Duration::from_secs(amount * 3600),
        b'M' => std::time::Duration::from_secs(amount * 60),
        b'S' => std::time::Duration::from_secs(amount),
        b'm' => std::time::Duration::from_millis(amount),
        b'u' => std::time::Duration::from_micros(amount),
        b'n' => std::time::Duration::from_nanos(amount),
        _ => return Err(Status::new(StatusCode::InvalidArgument, "invalid grpc-timeout unit")),
    };
    Ok(duration)
}

fn parse_grpc_path(path: &str) -> Option<(&str, &str)> {
    let path = path.strip_prefix('/')?;
    let split = path.rfind('/')?;
    let (service, method) = path.split_at(split);
    let method = method.strip_prefix('/')?;
    (!service.is_empty() && !method.is_empty()).then_some((service, method))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use tokio::net::TcpStream;
    use tokio::sync::{Notify, mpsc, oneshot};

    use super::*;
    use crate::descriptor::Idempotency;
    use crate::protocol::http2::connection::{ConnectionRole, H2Connection};
    use crate::server::{
        RegisterService, RegisteredMethod, Server, ServerController, ServerStreamingProstMethod,
        ServiceRegistryBuilder, UnaryProstMethod,
    };
    use crate::transport::TcpTransport;
    use crate::transport::tcp::TcpSocket;
    use crate::{IoBufBuilder, MethodDescriptor, Request, Response, RpcProtocol, StaticResource};

    static UNARY: MethodDescriptor = MethodDescriptor::new(
        "test.Cancellation",
        "Unary",
        MethodKind::Unary,
        Idempotency::Unknown,
    );
    static STREAM: MethodDescriptor = MethodDescriptor::new(
        "test.Cancellation",
        "Stream",
        MethodKind::ServerStreaming,
        Idempotency::Unknown,
    );
    const UNARY_PATH: &[u8] = b"/test.Cancellation/Unary";

    #[derive(Clone, PartialEq, prost::Message)]
    struct Empty {}

    #[derive(Clone, PartialEq, prost::Message)]
    struct BufferedReply {
        #[prost(uint32, tag = "1")]
        sequence: u32,
    }

    struct BufferedReplies;

    impl RegisterService for BufferedReplies {
        fn register(self, registry: &mut ServiceRegistryBuilder) {
            registry.register(&STREAM, self);
        }
    }

    impl RegisteredMethod for BufferedReplies {
        fn start(&self, _controller: ServerController, request: IoBuf) -> ServerCall {
            let last = if request.is_empty() { 40 } else { 128 };
            let messages = (1..40)
                .chain([last])
                .map(|sequence| {
                    let mut payload = IoBufBuilder::new();
                    prost::Message::encode(&BufferedReply { sequence }, &mut payload).unwrap();
                    payload.finish()
                })
                .collect();
            let mut response = ServerResponse::streaming(messages);
            response.trailing_metadata.insert("test-trailer", "done".to_owned()).unwrap();
            ServerCall::new(std::future::ready(response))
        }
    }

    #[tokio::test]
    async fn buffered_responses_preserve_message_order_limits_and_trailers() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let server = Server::builder()
                .rpc_protocols([RpcProtocol::Grpc])
                .grpc_options(GrpcOptions::default().max_encoding_message_size(2))
                .add_service(BufferedReplies)
                .bind("127.0.0.1:0")
                .await
                .unwrap();
            let channel = crate::RpcChannel::grpc(server.local_addr()).build().unwrap();
            let handle = server.handle();
            let serving = tokio::spawn(server.serve());
            let mut stream = channel
                .server_streaming::<_, BufferedReply>(&STREAM, Request::new(Empty {}))
                .await
                .unwrap()
                .into_inner();

            for sequence in 1..=40 {
                assert_eq!(stream.message().await.unwrap(), Some(BufferedReply { sequence }));
            }
            assert!(stream.message().await.unwrap().is_none());
            assert_eq!(stream.trailers().unwrap().get("test-trailer"), Some(b"done".as_slice()));

            let error = channel
                .server_streaming::<_, BufferedReply>(
                    &STREAM,
                    Request::new(BufferedReply { sequence: 1 }),
                )
                .await
                .err()
                .expect("an oversized final message must fail before streaming begins");
            assert_eq!(error.remote_status().unwrap().code(), StatusCode::ResourceExhausted);

            handle.shutdown();
            serving.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }

    struct StartedUnary {
        cancelled: oneshot::Receiver<()>,
        finish: oneshot::Sender<()>,
        finished: oneshot::Receiver<()>,
    }

    struct UnaryCancellationService(mpsc::UnboundedSender<StartedUnary>);

    impl RegisterService for UnaryCancellationService {
        fn register(self, registry: &mut ServiceRegistryBuilder) {
            registry.register(
                &UNARY,
                UnaryProstMethod::new(
                    Arc::new(self.0),
                    |started: Arc<mpsc::UnboundedSender<StartedUnary>>, request: Request<Empty>| async move {
                        let (cancel, cancelled) = oneshot::channel();
                        let (finish, wait_to_finish) = oneshot::channel();
                        let (complete, finished) = oneshot::channel();
                        started.send(StartedUnary { cancelled, finish, finished }).ok();
                        request.cancelled().await;
                        cancel.send(()).ok();
                        wait_to_finish.await.ok();
                        complete.send(()).ok();
                        Ok(Response::new(Empty {}))
                    },
                ),
            );
            registry.register(
                &STREAM,
                ServerStreamingProstMethod::new(
                    Arc::new(()),
                    |_: Arc<()>, _: Request<Empty>| async {
                        Ok(Response::new(tokio_stream::pending::<Result<Empty, Status>>()))
                    },
                ),
            );
        }
    }

    struct InlineUnaryService {
        calls: AtomicUsize,
        polls: mpsc::UnboundedSender<tokio::task::Id>,
        release: Arc<Notify>,
    }

    impl RegisterService for InlineUnaryService {
        fn register(self, registry: &mut ServiceRegistryBuilder) {
            registry.register(
                &UNARY,
                UnaryProstMethod::new(
                    Arc::new(self),
                    |service: Arc<Self>, _: Request<Empty>| async move {
                        let call = service.calls.fetch_add(1, Ordering::Relaxed);
                        service.polls.send(tokio::task::id()).unwrap();
                        if call == 1 {
                            service.release.notified().await;
                            service.polls.send(tokio::task::id()).unwrap();
                        }
                        assert_ne!(call, 3, "test unary panic");
                        Ok(Response::new(Empty {}))
                    },
                ),
            );
        }
    }

    #[tokio::test]
    async fn grpc_reader_handoff_keeps_a_pending_call_on_its_original_task() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (polls, mut tasks) = mpsc::unbounded_channel();
            let release = Arc::new(Notify::new());
            let server = Server::builder()
                .rpc_protocols([RpcProtocol::Grpc])
                .add_service(InlineUnaryService {
                    calls: AtomicUsize::new(0),
                    polls,
                    release: release.clone(),
                })
                .bind("127.0.0.1:0")
                .await
                .unwrap();
            let socket = TcpStream::connect(server.local_addr()).await.unwrap();
            let handle = server.handle();
            let serving = tokio::spawn(server.serve());
            let socket = TcpSocket::resource_pool()
                .acquire_with_init(|| TcpSocket::new(TcpTransport::new(socket)))
                .unwrap();
            let connection = H2Connection::new(ConnectionRole::Client, socket);

            let (_send, mut recv) = send_test_call(&connection, UNARY_PATH, None).await;
            assert_unary_success(&mut recv).await;
            let first_task = tasks.recv().await.unwrap();

            let (_slow_send, mut slow_recv) = send_test_call(&connection, UNARY_PATH, None).await;
            let slow_task = tasks.recv().await.unwrap();
            assert_ne!(slow_task, first_task);

            let (_send, mut recv) = send_test_call(&connection, UNARY_PATH, None).await;
            assert_unary_success(&mut recv).await;
            assert_ne!(tasks.recv().await.unwrap(), slow_task);

            release.notify_one();
            assert_unary_success(&mut slow_recv).await;
            assert_eq!(tasks.recv().await.unwrap(), slow_task);

            let (_send, mut recv) = send_test_call(&connection, UNARY_PATH, None).await;
            assert!(matches!(recv.recv().await, Err(RecvStreamError::Reset(_))));
            let panicking_task = tasks.recv().await.unwrap();

            let (_send, mut recv) = send_test_call(&connection, UNARY_PATH, None).await;
            assert_unary_success(&mut recv).await;
            assert_ne!(tasks.recv().await.unwrap(), panicking_task);

            connection.close();
            handle.shutdown();
            serving.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn grpc_unary_cancellation_policy_controls_started_work() {
        tokio::time::timeout(Duration::from_secs(5), async {
            for continues in [true, false] {
                let (started, mut calls) = mpsc::unbounded_channel();
                let builder = Server::builder()
                    .rpc_protocols([RpcProtocol::Grpc])
                    .add_service(UnaryCancellationService(started));
                let builder =
                    if continues { builder } else { builder.continue_unary_on_cancel(false) };
                let server = builder.bind("127.0.0.1:0").await.unwrap();
                let socket = TcpStream::connect(server.local_addr()).await.unwrap();
                let handle = server.handle();
                let serving = tokio::spawn(server.serve());
                let socket = TcpSocket::resource_pool()
                    .acquire_with_init(|| TcpSocket::new(TcpTransport::new(socket)))
                    .unwrap();
                let connection = H2Connection::new(ConnectionRole::Client, socket);

                for timeout in [None, Some(b"250m".as_slice())] {
                    let (send, mut recv) = send_test_call(&connection, UNARY_PATH, timeout).await;
                    let StartedUnary { cancelled, finish, finished } = calls.recv().await.unwrap();
                    if timeout.is_some() {
                        // An HTTP/2 peer without a client timer sees the server's status
                        // even while the handler is still waiting to finish.
                        assert_deadline_response(&mut recv).await;
                    } else {
                        send.cancel_handle().cancel();
                    }
                    if continues {
                        cancelled.await.unwrap();
                        finish.send(()).unwrap();
                        finished.await.unwrap();
                    } else {
                        assert!(cancelled.await.is_err());
                        assert!(finished.await.is_err());
                    }
                }

                let (_send, mut recv) = send_test_call(&connection, UNARY_PATH, Some(b"0n")).await;
                assert_deadline_response(&mut recv).await;
                assert!(matches!(calls.try_recv(), Err(mpsc::error::TryRecvError::Empty)));

                let (_send, mut recv) =
                    send_test_call(&connection, b"/test.Cancellation/Stream", Some(b"250m")).await;
                assert!(matches!(
                    recv.recv().await.unwrap(),
                    Some(ReceivedEvent::Headers { end_stream: false, .. })
                ));
                assert_deadline_response(&mut recv).await;

                connection.close();
                handle.shutdown();
                serving.await.unwrap().unwrap();
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn deferred_hpack_errors_close_the_connection_on_end_or_reset() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        fn frame(wire: &mut Vec<u8>, kind: u8, flags: u8, id: u32, payload: &[u8]) {
            wire.extend_from_slice(&(payload.len() as u32).to_be_bytes()[1..]);
            wire.extend_from_slice(&[kind, flags]);
            wire.extend_from_slice(&id.to_be_bytes());
            wire.extend_from_slice(payload);
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            let (polls, mut calls) = mpsc::unbounded_channel();
            let server = Server::builder()
                .rpc_protocols([RpcProtocol::Grpc])
                .add_service(InlineUnaryService {
                    calls: AtomicUsize::new(0),
                    polls,
                    release: Arc::new(Notify::new()),
                })
                .bind("127.0.0.1:0")
                .await
                .unwrap();
            let address = server.local_addr();
            let handle = server.handle();
            let serving = tokio::spawn(server.serve());
            for reset in [false, true] {
                let mut socket = TcpStream::connect(address).await.unwrap();
                let mut wire = crate::protocol::http2::CLIENT_PREFACE.to_vec();
                frame(&mut wire, 4, 0, 0, &[]);
                let mut headers = vec![0x83, 0x86, 0x04, UNARY_PATH.len() as u8];
                headers.extend_from_slice(UNARY_PATH);
                headers.extend_from_slice(&[0x0f, 0x10, 16]);
                headers.extend_from_slice(b"application/grpc");
                headers.extend_from_slice(b"\0\x02te\x08trailers");
                // Structurally valid literal. Its value contains Huffman EOS.
                headers.extend_from_slice(&[0, 1, b'x', 0x84, 0xff, 0xff, 0xff, 0xff]);
                let split = headers.len() - 2;
                frame(&mut wire, 1, 0, 1, &headers[..split]);
                frame(&mut wire, 9, 4, 1, &headers[split..]);
                frame(&mut wire, 6, 0, 0, b"sentinel");
                socket.write_all(&wire).await.unwrap();

                loop {
                    let mut header = [0; 9];
                    socket.read_exact(&mut header).await.unwrap();
                    let len = u32::from_be_bytes([0, header[0], header[1], header[2]]);
                    let mut payload = vec![0; len as usize];
                    socket.read_exact(&mut payload).await.unwrap();
                    if header[3] == 6 && header[4] == 1 {
                        assert_eq!(payload, b"sentinel");
                        break;
                    }
                }
                wire.clear();
                if reset {
                    frame(&mut wire, 3, 0, 1, &[0, 0, 0, 8]);
                } else {
                    frame(&mut wire, 0, 1, 1, &[0; 5]);
                }
                socket.write_all(&wire).await.unwrap();
                let mut remaining = Vec::new();
                match socket.read_to_end(&mut remaining).await {
                    Ok(_) => {}
                    Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset),
                }
                assert!(calls.try_recv().is_err());
            }
            handle.shutdown();
            serving.await.unwrap().unwrap();
        })
        .await
        .unwrap();
    }

    async fn send_test_call(
        connection: &H2Connection,
        path: &'static [u8],
        timeout: Option<&'static [u8]>,
    ) -> (H2SendStream, H2RecvStream) {
        let (mut send, recv) = connection.open_stream().await.unwrap().split();
        let mut headers = HeaderBlock::new();
        headers.pseudo.method = Some(Bytes::from_static(b"POST"));
        headers.pseudo.scheme = Some(Bytes::from_static(b"http"));
        headers.pseudo.path = Some(Bytes::from_static(path));
        for (name, value) in
            [(b"content-type".as_slice(), b"application/grpc".as_slice()), (b"te", b"trailers")]
                .into_iter()
                .chain(timeout.map(|value| (b"grpc-timeout".as_slice(), value)))
        {
            headers.push(HeaderField {
                name: Bytes::from_static(name),
                value: Bytes::from_static(value),
                indexing: HeaderIndexing::WithoutIndexing,
            });
        }
        let payload = encode_message(IoBuf::new(), 0, MessageDirection::Request).unwrap();
        send.send_complete_direct(headers, Some(payload), None).unwrap();
        (send, recv)
    }

    async fn assert_deadline_response(recv: &mut H2RecvStream) {
        let Some(ReceivedEvent::Headers { headers, end_stream: true, .. }) =
            recv.recv().await.unwrap()
        else {
            panic!("expected a terminal gRPC deadline response");
        };
        assert_eq!(header_value(&headers, b"grpc-status"), Some(b"4".as_slice()));
    }

    async fn assert_unary_success(recv: &mut H2RecvStream) {
        while let Some(event) = recv.recv().await.unwrap() {
            if let ReceivedEvent::Headers { headers, end_stream: true, .. } = event {
                assert_eq!(header_value(&headers, b"grpc-status"), Some(b"0".as_slice()));
                return;
            }
        }
        panic!("expected successful unary response trailers");
    }
}
