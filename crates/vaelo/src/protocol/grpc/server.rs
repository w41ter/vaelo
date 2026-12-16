// SPDX-License-Identifier: Apache-2.0

//! gRPC server adapter over the HTTP/2 connection engine.

use std::collections::VecDeque;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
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
use crate::protocol::http2::connection::{
    AcceptedStream, FlowCredit, H2RecvStream, H2SendStream, ReceivedEvent, RecvStreamError,
    SendHeadersError,
};
use crate::protocol::http2::hpack::{HeaderBlock, HeaderField, HeaderIndexing};
use crate::runtime::TimeScheduler;
use crate::runtime::profile::h2::{Step, Timeline};
use crate::server::{MethodId, ServerCall, ServerRequestContext, ServerResponseBody};
use crate::{
    IoBuf, MetadataMap, MethodKind, RequestProtocol, Resource, ServerResponse, ServiceRegistry,
    StaticResource, Status, StatusCode,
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
                    self.credits.push(credit);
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
                    self.decoder.push_each(IoBuf::new(), true, |_| Ok(()))?;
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

pub(crate) struct PendingRequest {
    headers: HeaderBlock,
    method: MethodId,
    context: ServerRequestContext,
    send: H2SendStream,
    decoder: MessageStreamDecoder,
    terminal: bool,
    message: Option<IoBuf>,
}

pub(crate) struct ReadyRequest {
    headers: HeaderBlock,
    method: MethodId,
    context: ServerRequestContext,
    send: H2SendStream,
    message: Result<IoBuf, Status>,
}

impl PendingRequest {
    pub(crate) fn new(
        remote_addr: SocketAddr,
        services: &ServiceRegistry,
        accepted: AcceptedStream,
        config: GrpcServerOptions,
    ) -> Result<Self, AcceptedStream> {
        let Ok(method) = resolve_method(services, &accepted.headers) else { return Err(accepted) };
        if !services
            .descriptor(method)
            .is_some_and(|descriptor| descriptor.kind == MethodKind::Unary)
        {
            return Err(accepted);
        }
        let Ok(context) = request_context(remote_addr, &accepted.headers) else {
            return Err(accepted);
        };
        let AcceptedStream { stream, headers, end_stream } = accepted;
        let (send, mut recv) = stream.split();
        recv.set_cancellation(context.cancellation.clone());
        Ok(Self {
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
        })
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
                self.decoder.push_each(IoBuf::new(), true, |_| Ok(()))?;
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
            context: self.context,
            send: self.send,
            message,
        }
    }
}

impl ReadyRequest {
    pub(crate) fn trace_id(&self) -> u32 {
        self.send.trace_id()
    }
}

fn poll_unary_request(
    recv: &mut GrpcServerRecvStream,
    message: &mut Option<IoBuf>,
    cx: &mut Context<'_>,
) -> Poll<Result<IoBuf, Status>> {
    loop {
        match recv.poll_message(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(status)) => return Poll::Ready(Err(status)),
            Poll::Ready(Ok(Some(next))) => {
                if message.replace(next).is_some() {
                    return Poll::Ready(Err(Status::new(
                        StatusCode::InvalidArgument,
                        "gRPC method expects exactly one request message",
                    )));
                }
            }
            Poll::Ready(Ok(None)) => {
                return Poll::Ready(message.take().ok_or_else(|| {
                    Status::new(
                        StatusCode::InvalidArgument,
                        "gRPC method expects one request message, received none",
                    )
                }));
            }
        }
    }
}

pub(crate) async fn handle_grpc_request(
    remote_addr: SocketAddr,
    services: ServiceRegistry,
    accepted: AcceptedStream,
    config: GrpcServerOptions,
) -> Result<(), Status> {
    let AcceptedStream { stream, headers, end_stream } = accepted;
    let (mut send, mut recv) = stream.split();
    let (method, context) = match resolve_method(&services, &headers).and_then(|method| {
        let mut context = request_context(remote_addr, &headers)?;
        context.metadata = metadata_from_headers(&headers)
            .map_err(|error| Status::new(StatusCode::InvalidArgument, error.to_string()))?;
        Ok((method, context))
    }) {
        Ok(resolved) => resolved,
        Err(status) => {
            log::warn!("gRPC request rejected: remote={remote_addr}, status={status}");
            return send_response(&mut send, ServerResponse::failed(status), config.limits)
                .finish()
                .await;
        }
    };
    let kind = services
        .descriptor(method)
        .ok_or_else(|| Status::new(StatusCode::Unimplemented, "unknown RPC method"))?
        .kind;
    let deadline = context.deadline;
    let cancellation = context.cancellation.clone();
    recv.set_cancellation(cancellation.clone());
    let call_execution = move || {
        GrpcCallExecution::new(
            services,
            method,
            kind,
            context,
            recv,
            end_stream,
            config.limits.max_decoding_message_size,
        )
    };
    handle_call(send, call_execution, kind, deadline, cancellation, config).await
}

pub(crate) async fn handle_unary_request(
    services: ServiceRegistry,
    request: ReadyRequest,
    config: GrpcServerOptions,
) -> Result<(), Status> {
    let ReadyRequest { headers, method, mut context, mut send, mut message } = request;
    {
        let _time = TIMELINE.scope(Step::ReadMetadata);
        match metadata_from_headers(&headers) {
            Ok(metadata) => context.metadata = metadata,
            Err(error) => {
                message = Err(Status::new(StatusCode::InvalidArgument, error.to_string()))
            }
        }
    }
    drop(headers);
    let deadline = context.deadline;
    let cancellation = context.cancellation.clone();
    if let Err(status) = message {
        if cancellation.is_cancelled() {
            return Ok(());
        }
        if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
            return send_deadline_exceeded(&mut send);
        }
        send_response(&mut send, ServerResponse::failed(status), config.limits).finish().await?;
        // Let the writer take the error headers before endpoint cleanup can
        // reset an unfinished request body.
        return std::future::poll_fn(|cx| send.poll_flush(cx))
            .await
            .map_err(|_| Status::unavailable("failed to send gRPC error response"));
    }
    let call_execution = move || GrpcCallExecution {
        services,
        method,
        state: GrpcCallExecutionState::UnaryReady { context, message },
    };
    handle_call(send, call_execution, MethodKind::Unary, deadline, cancellation, config).await
}

async fn handle_call(
    mut send: H2SendStream,
    call_execution: impl FnOnce() -> GrpcCallExecution + Send,
    kind: MethodKind,
    deadline: Option<Instant>,
    cancellation: CancellationToken,
    config: GrpcServerOptions,
) -> Result<(), Status> {
    let trace_id = send.trace_id();
    let mut execution = None;
    let work = async {
        let execute_time = TIMELINE.scope(Step::ServiceExecute);
        let resource = GrpcCallExecution::resource_pool()
            .acquire_with_init(call_execution)
            .map_err(|_| Status::resource_exhausted("gRPC call resources exhausted"))?;
        let state = GrpcCallExecution::unique_mut(execution.insert(resource));
        let response =
            std::future::poll_fn(|cx| state.poll(cx)).await.unwrap_or_else(ServerResponse::failed);
        drop(execution.take());
        drop(execute_time);
        TIMELINE.point(trace_id, "response_ready");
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

    let started_unary = if kind == MethodKind::Unary && config.continue_unary_on_cancel {
        execution
            .as_mut()
            .and_then(|execution| GrpcCallExecution::unique_mut(execution).take_call())
    } else {
        None
    };
    drop(execution);
    let result = if expired { send_deadline_exceeded(&mut send) } else { Ok(()) };
    drop(send);
    if let Some(call) = started_unary {
        // The RPC has ended. Reuse its task to finish the handler after releasing
        // transport state.
        drop(call.finish().await);
    }
    result
}

#[derive(vaelo_derive::StaticResource)]
struct GrpcCallExecution {
    services: ServiceRegistry,
    method: MethodId,
    state: GrpcCallExecutionState,
}

// The execution resource is created and polled through one unique Resource
// handle owned by the server task. It is never published to another producer;
// Sync is required only so ResourcePool can recycle slots across workers.
unsafe impl Sync for GrpcCallExecution {}

enum GrpcCallExecutionState {
    UnaryPending {
        context: ServerRequestContext,
        recv: GrpcServerRecvStream,
        message: Option<IoBuf>,
    },
    UnaryReady {
        context: ServerRequestContext,
        message: Result<IoBuf, Status>,
    },
    Running(ServerCall),
    Complete,
}

impl GrpcCallExecution {
    fn unique_mut(resource: &mut Resource<Self>) -> &mut Self {
        // SAFETY: the server task keeps the only handle and never publishes its ID.
        unsafe { resource.get_mut_unchecked() }.expect("gRPC call execution unexpectedly shared")
    }

    fn take_call(&mut self) -> Option<ServerCall> {
        match std::mem::replace(&mut self.state, GrpcCallExecutionState::Complete) {
            GrpcCallExecutionState::Running(call) => Some(call),
            _ => None,
        }
    }

    fn new(
        services: ServiceRegistry,
        method: MethodId,
        kind: MethodKind,
        context: ServerRequestContext,
        recv: H2RecvStream,
        end_stream: bool,
        max_decoding_message_size: usize,
    ) -> Self {
        let request_stream = GrpcServerRecvStream::new(recv, end_stream, max_decoding_message_size);
        let state = match kind {
            MethodKind::Unary | MethodKind::ServerStreaming => {
                GrpcCallExecutionState::UnaryPending {
                    context,
                    recv: request_stream,
                    message: None,
                }
            }
            MethodKind::ClientStreaming | MethodKind::BidirectionalStreaming => {
                GrpcCallExecutionState::Running(services.start_stream_resolved(
                    method,
                    context,
                    crate::client::RawStreaming::server(request_stream),
                ))
            }
        };
        Self { services, method, state }
    }

    fn poll(&mut self, context: &mut Context<'_>) -> Poll<Result<ServerResponse, Status>> {
        loop {
            match &mut self.state {
                GrpcCallExecutionState::UnaryPending { recv, message, .. } => {
                    let message = match poll_unary_request(recv, message, context) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(message) => message,
                    };
                    let previous =
                        std::mem::replace(&mut self.state, GrpcCallExecutionState::Complete);
                    let GrpcCallExecutionState::UnaryPending { context, .. } = previous else {
                        unreachable!();
                    };
                    self.state = GrpcCallExecutionState::UnaryReady { context, message };
                }
                GrpcCallExecutionState::UnaryReady { .. } => {
                    let previous =
                        std::mem::replace(&mut self.state, GrpcCallExecutionState::Complete);
                    let GrpcCallExecutionState::UnaryReady { context, message } = previous else {
                        unreachable!();
                    };
                    match message {
                        Ok(message) => {
                            self.state = GrpcCallExecutionState::Running(
                                self.services.start_resolved(self.method, context, message),
                            );
                        }
                        Err(status) => return Poll::Ready(Err(status)),
                    }
                }
                GrpcCallExecutionState::Running(call) => match call.poll(context) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(response) => {
                        self.state = GrpcCallExecutionState::Complete;
                        return Poll::Ready(Ok(response));
                    }
                },
                GrpcCallExecutionState::Complete => {
                    panic!("completed gRPC call execution polled again")
                }
            }
        }
    }
}

fn resolve_method(services: &ServiceRegistry, headers: &HeaderBlock) -> Result<MethodId, Status> {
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
    let method = services
        .resolve(service, method)
        .ok_or_else(|| Status::new(StatusCode::Unimplemented, "unknown RPC method"))?;
    Ok(method)
}

fn request_context(
    remote_addr: SocketAddr,
    headers: &HeaderBlock,
) -> Result<ServerRequestContext, Status> {
    let content_type = header_value(headers, b"content-type")
        .ok_or_else(|| Status::new(StatusCode::InvalidArgument, "missing gRPC content-type"))?;
    if !content_type.starts_with(b"application/grpc") {
        return Err(Status::new(StatusCode::InvalidArgument, "invalid gRPC content-type"));
    }
    if header_value(headers, b"te") != Some(b"trailers".as_slice()) {
        return Err(Status::new(StatusCode::InvalidArgument, "gRPC requires TE: trailers"));
    }

    let deadline = header_value(headers, b"grpc-timeout")
        .map(parse_grpc_timeout)
        .transpose()?
        .map(|timeout| Instant::now() + timeout);
    Ok(ServerRequestContext {
        remote_addr,
        protocol: RequestProtocol::Grpc,
        deadline,
        cancellation: CancellationToken::new(),
        metadata: MetadataMap::new(),
        log_id: None,
        request_id: None,
        attachment: IoBuf::new(),
    })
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

fn send_response<'a>(
    send: &'a mut H2SendStream,
    response: ServerResponse,
    config: GrpcOptions,
) -> SendResponse<'a> {
    let _time = TIMELINE.scope(Step::WriteGrpcResponse);
    let ServerResponse { body, status, metadata, trailing_metadata, .. } = response;
    let mut headers = response_headers();
    let mut status = status;
    if let Err(error) = append_metadata(&mut headers, &metadata) {
        status = Some(error);
    }

    // When the service fails before producing a response body, preserve that
    // distinction on the wire. A trailers-only response lets streaming
    // clients observe the failure while awaiting the call handle instead of
    // first publishing a stream which can only fail when it is polled.
    if status.is_some() {
        append_response_trailers(&mut headers, status.as_ref(), &trailing_metadata);
        return SendResponse::Ready(send.send_headers(headers, true).map_err(|_| {
            Status::new(StatusCode::Unavailable, "failed to send gRPC trailers-only response")
        }));
    }

    let body = match body {
        ServerResponseBody::Incremental(mut stream) => {
            return SendResponse::Pending(Box::pin(async move {
                send_headers_wait(send, headers, false).await?;
                let mut terminal_status = None;
                while terminal_status.is_none() {
                    let Some(item) =
                        std::future::poll_fn(|context| stream.as_mut().poll_next(context)).await
                    else {
                        break;
                    };
                    match item {
                        Ok(payload) => {
                            let payload = encode_message(
                                payload,
                                config.max_encoding_message_size,
                                MessageDirection::Response,
                            );
                            match payload {
                                Ok(payload) => send_data_wait(send, payload, false).await?,
                                Err(status) => terminal_status = Some(status),
                            }
                        }
                        Err(status) => terminal_status = Some(status),
                    }
                }
                let trailers = response_trailers(terminal_status.as_ref(), &trailing_metadata);
                send_headers_wait(send, trailers, true).await
            }));
        }
        body => body,
    };

    let body = match body {
        ServerResponseBody::Unary(payload) => match encode_message(
            payload,
            config.max_encoding_message_size,
            MessageDirection::Response,
        ) {
            Ok(payload) => ServerResponseBody::GrpcUnary(payload),
            Err(error) => {
                append_response_trailers(&mut headers, Some(&error), &trailing_metadata);
                return SendResponse::Ready(send.send_headers(headers, true).map_err(|_| {
                    Status::unavailable("failed to send gRPC trailers-only response")
                }));
            }
        },
        body => body,
    };
    let encoded = match body {
        ServerResponseBody::GrpcUnary(payload) => {
            let size = payload.len() - super::framing::MESSAGE_PREFIX_LEN;
            let payload = if size <= config.max_encoding_message_size {
                Ok(payload)
            } else {
                Err(Status::resource_exhausted(format!(
                    "gRPC response message size {size} exceeds encoding limit {}",
                    config.max_encoding_message_size
                )))
            };
            match payload {
                Ok(payload) => {
                    let trailers = response_trailers(None, &trailing_metadata);
                    return SendResponse::Ready(super::encode_headers(&headers, true).and_then(
                        |headers| {
                            let trailers = super::encode_headers(&trailers, true)?;
                            send.send_complete_encoded(headers, Some(payload), Some(trailers))
                                .map_err(|_| {
                                    Status::new(
                                        StatusCode::Unavailable,
                                        "failed to send gRPC response",
                                    )
                                })
                        },
                    ));
                }
                Err(error) => Err(error),
            }
        }
        ServerResponseBody::Stream(messages) => messages
            .into_iter()
            .map(|payload| {
                encode_message(
                    payload,
                    config.max_encoding_message_size,
                    MessageDirection::Response,
                )
            })
            .collect::<Result<Vec<_>, _>>(),
        ServerResponseBody::Unary(_) | ServerResponseBody::Incremental(_) => unreachable!(),
    };
    let data = match encoded {
        Ok(data) => data,
        Err(error) => {
            append_response_trailers(&mut headers, Some(&error), &trailing_metadata);
            return SendResponse::Ready(send.send_headers(headers, true).map_err(|_| {
                Status::new(StatusCode::Unavailable, "failed to send gRPC trailers-only response")
            }));
        }
    };

    let trailers = response_trailers(status.as_ref(), &trailing_metadata);
    if send.can_send_complete(data.len(), true) {
        return SendResponse::Ready(
            send.send_complete(headers, data, Some(trailers))
                .map_err(|_| Status::new(StatusCode::Unavailable, "failed to send gRPC response")),
        );
    }

    SendResponse::Pending(Box::pin(async move {
        send_headers_wait(send, headers, false).await?;
        for payload in data {
            send_data_wait(send, payload, false).await?;
        }
        send_headers_wait(send, trailers, true).await
    }))
}

fn send_deadline_exceeded(send: &mut H2SendStream) -> Result<(), Status> {
    let mut headers = if send.has_sent_headers() { HeaderBlock::new() } else { response_headers() };
    let status = Status::deadline_exceeded("request deadline exceeded");
    append_response_trailers(&mut headers, Some(&status), &MetadataMap::new());
    match send.send_headers(headers, true) {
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
    headers: HeaderBlock,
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
    if value.len() < 2 || value.len() > 9 {
        return Err(Status::new(StatusCode::InvalidArgument, "invalid grpc-timeout"));
    }
    let amount = std::str::from_utf8(&value[..value.len() - 1])
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| Status::new(StatusCode::InvalidArgument, "invalid grpc-timeout"))?;
    let duration = match value[value.len() - 1] {
        b'H' => std::time::Duration::from_secs(amount.saturating_mul(3600)),
        b'M' => std::time::Duration::from_secs(amount.saturating_mul(60)),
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
        RegisterService, Server, ServerStreamingProstMethod, ServiceRegistryBuilder,
        UnaryProstMethod,
    };
    use crate::transport::TcpTransport;
    use crate::transport::tcp::TcpSocket;
    use crate::{MethodDescriptor, Request, Response, RpcProtocol};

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

    #[test]
    fn pooled_call_execution_stays_compact() {
        assert!(std::mem::size_of::<GrpcCallExecution>() <= 512);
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
