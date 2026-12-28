// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use http::Request;

use super::outbound::{BodyEncoder, Direction};
use crate::protocol::http_call::{HttpCall, HttpCompletion};
use crate::protocol::http1::BodyDecodeEvent;
use crate::transport::inflight::{CallContext, CallToken};
use crate::transport::tcp::{OnConnected, TcpConnection, TcpSocket, WriteOptions};
use crate::{Error, IoBuf, Resource, StaticResource, Status, StatusCode};

#[derive(vaelo_derive::StaticResource)]
pub(crate) struct Http1ClientSession {
    connection: Resource<TcpConnection>,
    shared: Arc<Http1ClientShared>,
    request_owner: AtomicBool,
    queued: Mutex<VecDeque<OutboundRequest>>,
}

struct Http1ClientShared {
    protocol: &'static super::Http1Protocol,
    pending: Mutex<Http1Pending>,
    close_after_response: bool,
}

/// FIFO response association for one HTTP/1 connection.
///
/// HTTP/1 responses do not carry a stream id or correlation id. The only valid
/// association rule is request order. Dropping an `HttpCall` does not cancel
/// its request, so every submitted request remains queued until its wire
/// response arrives or the connection fails.
#[derive(Default)]
struct Http1Pending {
    queue: VecDeque<Http1PendingCall>,
}

#[derive(Clone)]
struct Http1PendingCall {
    context: Resource<CallContext>,
    completion: Arc<HttpCompletion>,
}

enum RequestBody {
    Full(Request<IoBuf>),
    Streaming(http::request::Parts, crate::http::BoxBody),
}

struct OutboundRequest {
    body: RequestBody,
    call: Http1PendingCall,
}

/// After the head has been sent, a body failure leaves a partial request on
/// the wire. Transport failures already have their own connection cleanup.
enum WriteFailure {
    Body(Status),
    Transport(Status),
}

impl Http1PendingCall {
    fn can_submit(&self) -> bool {
        if !self.context.is_active() {
            return false;
        }
        if self.context.deadline().is_some_and(|deadline| deadline <= Instant::now()) {
            let _ = self.context.complete_deadline_exceeded();
            return false;
        }
        true
    }

    fn encode_failed(self, error: Error) {
        self.completion.complete(Err(error));
        let _ = self.context.complete(
            IoBuf::new(),
            IoBuf::new(),
            Some(Status::internal("HTTP request encode failed")),
        );
    }
}

impl Http1ClientSession {
    pub(crate) fn create(
        remote_addr: SocketAddr,
        connect_timeout: Option<std::time::Duration>,
        close_after_response: bool,
    ) -> crate::Result<Resource<Self>> {
        let shared = Arc::new(Http1ClientShared {
            protocol: &super::HTTP1_PROTOCOL,
            pending: Mutex::new(Http1Pending::default()),
            close_after_response,
        });
        let connection = TcpConnection::create(
            remote_addr,
            connect_timeout,
            Some(Box::new(Http1OnConnected { shared: shared.clone() })),
        )?;
        Self::resource_pool()
            .acquire_with_init(|| Self {
                connection,
                shared,
                request_owner: AtomicBool::new(false),
                queued: Mutex::new(VecDeque::new()),
            })
            .map_err(|_| Error::ResourceExhausted)
    }

    /// Issues one HTTP/1 request.
    ///
    /// The submission path:
    /// 1. encode exactly one HTTP/1 request frame;
    /// 2. allocate a `CallContext` as the completion target;
    /// 3. push a pending FIFO entry before submitting the frame;
    /// 4. submit `(CallContext, frame)` to `TcpConnection`;
    /// 5. return an `HttpCall` backed by that context.
    ///
    /// The session owns response association. `TcpConnection` can guarantee
    /// write durability/failure cleanup, but it cannot map HTTP/1 responses to
    /// calls because the wire protocol has no correlation id.
    pub(crate) fn issue_request(
        self: Resource<Self>,
        request: Request<IoBuf>,
        deadline: Option<Instant>,
    ) -> HttpCall {
        self.issue(RequestBody::Full(request), deadline)
    }

    pub(crate) fn issue_streaming_request(
        self: Resource<Self>,
        parts: http::request::Parts,
        body: crate::http::BoxBody,
        deadline: Option<Instant>,
    ) -> HttpCall {
        self.issue(RequestBody::Streaming(parts, body), deadline)
    }

    fn issue(self: Resource<Self>, body: RequestBody, deadline: Option<Instant>) -> HttpCall {
        let context = match CallContext::resource_pool()
            .acquire_with_init(|| CallContext::new(deadline, false))
        {
            Ok(context) => context,
            Err(_) => return HttpCall::ready(Err(Error::ResourceExhausted)),
        };
        let token = CallToken::new(context.clone());
        let completion = HttpCompletion::new();
        let call = Http1PendingCall { context, completion: completion.clone() };
        self.submit(OutboundRequest { body, call });
        HttpCall::pending(token, completion)
    }

    fn try_acquire_owner(&self) -> bool {
        self.request_owner
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    fn submit(self: Resource<Self>, request: OutboundRequest) {
        if self.try_acquire_owner() {
            self.drive_request_owner(request);
        } else {
            self.queued.lock().unwrap().push_back(request);
            if !self.request_owner.load(Ordering::Acquire) && self.try_acquire_owner() {
                let next = self.queued.lock().unwrap().pop_front();
                if let Some(request) = next {
                    self.drive_request_owner(request);
                } else {
                    self.request_owner.store(false, Ordering::Release);
                }
            }
        }
    }

    fn drive_request_owner(self: Resource<Self>, mut request: OutboundRequest) {
        loop {
            match request.body {
                RequestBody::Full(body) => {
                    self.submit_full(body, request.call);
                }
                RequestBody::Streaming(..) => {
                    tokio::spawn(async move {
                        self.drive_streaming_owner(request).await;
                    });
                    return;
                }
            }
            let Some(next) = self.take_next_request() else { return };
            request = next;
        }
    }

    fn take_next_request(&self) -> Option<OutboundRequest> {
        if let Some(request) = self.queued.lock().unwrap().pop_front() {
            return Some(request);
        }
        self.request_owner.store(false, Ordering::Release);
        let has_request = !self.queued.lock().unwrap().is_empty();
        if has_request && self.try_acquire_owner() {
            self.queued.lock().unwrap().pop_front()
        } else {
            None
        }
    }

    fn submit_full(&self, request: Request<IoBuf>, call: Http1PendingCall) {
        if !call.can_submit() {
            return;
        }
        let frame = match self.shared.protocol.encode_client_request(request) {
            Ok(frame) => frame,
            Err(error) => return call.encode_failed(error),
        };
        let mut pending = self.shared.pending.lock().unwrap();
        pending.queue.push_back(call.clone());
        if let Err(error) = TcpConnection::submit_write(
            self.connection.clone(),
            frame,
            WriteOptions::client(call.context),
        ) {
            pending.queue.pop_back();
            call.completion.complete(Err(error));
        }
    }

    async fn drive_streaming_owner(self: Resource<Self>, mut request: OutboundRequest) {
        loop {
            let RequestBody::Streaming(parts, body) = request.body else {
                self.drive_request_owner(request);
                return;
            };
            self.emit_streaming(parts, body, request.call).await;
            let Some(next) = self.take_next_request() else { return };
            request = next;
        }
    }

    async fn emit_streaming(
        &self,
        parts: http::request::Parts,
        body: crate::http::BoxBody,
        call: Http1PendingCall,
    ) {
        if !call.can_submit() {
            return;
        }
        let exact = body.exact_length();
        let head = match self.shared.protocol.encode_client_request_head(parts, exact) {
            Ok(head) => head,
            Err(error) => return call.encode_failed(error),
        };
        self.shared.pending.lock().unwrap().queue.push_back(call.clone());
        if let Err(failure) = self.write_body(head, body, exact, &call.context).await {
            self.fail_streaming(call, failure);
        }
    }

    async fn write_body(
        &self,
        head: IoBuf,
        mut body: crate::http::BoxBody,
        exact: Option<u64>,
        context: &Resource<CallContext>,
    ) -> Result<(), WriteFailure> {
        let last = if exact == Some(0) {
            head
        } else {
            self.write_partial(head).await?;
            let mut encoder = BodyEncoder::new(exact, Direction::Request);
            let deadline = context.deadline();
            while let Some(frame) =
                next_frame(&mut body, deadline).await.map_err(WriteFailure::Body)?
            {
                if let Some(data) = encoder.encode(frame).map_err(WriteFailure::Body)? {
                    self.write_partial(data).await?;
                }
            }
            encoder
                .finish()
                .map_err(WriteFailure::Body)?
                .expect("non-empty request must retain its final frame")
        };
        TcpConnection::submit_write(
            self.connection.clone(),
            last,
            WriteOptions::client(context.clone()),
        )
        .map_err(|error| WriteFailure::Transport(error.into()))
    }

    async fn write_partial(&self, frame: IoBuf) -> Result<(), WriteFailure> {
        TcpConnection::write_frame(self.connection.clone(), frame, false)
            .await
            .map_err(WriteFailure::Transport)
    }

    fn fail_streaming(&self, call: Http1PendingCall, failure: WriteFailure) {
        {
            let mut pending = self.shared.pending.lock().unwrap();
            if pending.queue.back().is_some_and(|pending| pending.context.id() == call.context.id())
            {
                pending.queue.pop_back();
            }
        }
        let close = matches!(failure, WriteFailure::Body(_));
        let status = match failure {
            WriteFailure::Body(status) | WriteFailure::Transport(status) => status,
        };
        call.completion.complete(Err(Error::Channel(status.to_string().into())));
        let _ = call.context.complete(IoBuf::new(), IoBuf::new(), Some(status));
        if close {
            self.connection.close();
        }
    }

    pub(crate) fn issue_short_request(
        remote_addr: SocketAddr,
        request: Request<IoBuf>,
        deadline: Option<Instant>,
    ) -> HttpCall {
        match Self::create(remote_addr, None, true) {
            Ok(session) => session.issue_request(request, deadline),
            Err(error) => HttpCall::ready(Err(error)),
        }
    }
}

async fn next_frame(
    body: &mut crate::http::BoxBody,
    deadline: Option<Instant>,
) -> Result<Option<crate::http::Frame>, Status> {
    let next = if let Some(deadline) = deadline {
        tokio::select! {
            frame = body.frame() => frame,
            _ = tokio::time::sleep_until(deadline.into()) => {
                return Err(Status::new(StatusCode::DeadlineExceeded, "deadline exceeded"));
            }
        }
    } else {
        body.frame().await
    };
    next.transpose().map_err(|e| Status::internal(e.to_string()))
}

struct Http1OnConnected {
    shared: Arc<Http1ClientShared>,
}

impl OnConnected for Http1OnConnected {
    fn on_connected(&self, connection: Resource<TcpConnection>, socket: Resource<TcpSocket>) {
        let shared = self.shared.clone();
        tokio::spawn(async move { read_loop(connection, shared, socket).await });
    }
}

/// Reads HTTP/1 responses for one socket and completes FIFO pending calls.
///
/// For every complete decoded response, the reader must pop exactly one queue
/// entry. If that entry is canceled, the response is discarded and the queue
/// still advances. Protocol errors and transport EOF invalidate the socket and
/// let `TcpConnection` fail calls it owns for the current connection cycle.
async fn read_loop(
    connection: Resource<TcpConnection>,
    shared: Arc<Http1ClientShared>,
    socket: Resource<TcpSocket>,
) {
    const INCOMING_FRAMES: usize = 16;
    let mut input = IoBuf::new();
    let failure = loop {
        match shared
            .protocol
            .decode_client_response_head(&mut input, &super::HttpClientResponseOptions::default())
        {
            Ok(Some(mut decoded)) => {
                let close_delimited = decoded.body.is_close_delimited();
                let pending = {
                    let mut queue = shared.pending.lock().unwrap();
                    queue.queue.pop_front()
                };
                let Some(pending) = pending else {
                    log::warn!(
                        "unexpected HTTP/1 response without pending request: remote={}",
                        connection.remote_addr()
                    );
                    break Status::new(
                        StatusCode::Internal,
                        "HTTP/1 response has no pending request",
                    );
                };
                let sender = if pending.context.is_active() {
                    let hint = decoded.body.size_hint();
                    let (sender, incoming) = crate::http::Incoming::channel(INCOMING_FRAMES, hint);
                    pending.completion.complete(Ok(decoded.response.map(|()| incoming)));
                    let _ = pending.context.complete(IoBuf::new(), IoBuf::new(), None);
                    Some(sender)
                } else {
                    None
                };

                let body_failure = loop {
                    match decoded.body.decode(&mut input) {
                        Ok(Some(BodyDecodeEvent::Frame(frame))) => {
                            if let Some(sender) = &sender
                                && sender.send(Ok(frame)).await.is_err()
                            {
                                break Some(Status::new(
                                    StatusCode::Canceled,
                                    "HTTP/1 response body was abandoned",
                                ));
                            }
                        }
                        Ok(Some(BodyDecodeEvent::End)) => break None,
                        Ok(None) => match socket.read_more(&mut input).await {
                            Ok(0) => {
                                if close_delimited {
                                    break None;
                                }
                                break Some(Status::new(
                                    StatusCode::Unavailable,
                                    "connection closed during HTTP/1 response body",
                                ));
                            }
                            Ok(_) => {}
                            Err(error) => {
                                break Some(Status::new(
                                    StatusCode::Unavailable,
                                    error.to_string(),
                                ));
                            }
                        },
                        Err(error) => {
                            break Some(Status::new(
                                StatusCode::Unavailable,
                                format!("HTTP/1 response body error: {}", error.status()),
                            ));
                        }
                    }
                };
                if let Some(failure) = body_failure {
                    if let Some(sender) = sender {
                        let _ = sender
                            .send(Err(crate::http::Error::Transport(failure.to_string())))
                            .await;
                    }
                    break failure;
                }
                if close_delimited {
                    break Status::new(
                        StatusCode::Unavailable,
                        "HTTP/1 close-delimited response completed",
                    );
                }
                if shared.close_after_response {
                    break Status::new(
                        StatusCode::Unavailable,
                        "HTTP/1 short connection completed",
                    );
                }
            }
            Ok(None) => match socket.read_more(&mut input).await {
                Ok(0) => {
                    log::debug!(
                        "http1 peer closed connection: remote={}",
                        connection.remote_addr()
                    );
                    break Status::new(StatusCode::Unavailable, "connection closed by peer");
                }
                Ok(_) => {}
                Err(error) => {
                    log::warn!(
                        "http1 response read failed: remote={}, socket={}, error={error}",
                        connection.remote_addr(),
                        socket.id().as_u64()
                    );
                    break Status::new(StatusCode::Unavailable, error.to_string());
                }
            },
            Err(error) => {
                log::warn!(
                    "HTTP/1 response decode failed: remote={}, status={}",
                    connection.remote_addr(),
                    error.status()
                );
                break Status::new(
                    StatusCode::Unavailable,
                    format!("HTTP/1 response error: {}", error.status()),
                );
            }
        }
    };
    let pending = {
        let mut queue = shared.pending.lock().unwrap();
        let pending = std::mem::take(&mut queue.queue);
        // Keep connection generation rollover atomic with HTTP/1 FIFO
        // publication. A submitter holds this same lock while it appends and
        // submits its frame, so it either belongs to this failed socket or to
        // the next one, never both.
        connection.invalidate(socket, failure.clone());
        pending
    };
    for call in pending {
        call.completion.complete(Err(Error::Channel(failure.to_string().into())));
        let _ = call.context.complete(IoBuf::new(), IoBuf::new(), Some(failure.clone()));
    }
}
