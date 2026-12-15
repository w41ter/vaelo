// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashMap};
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;

use super::Http2Protocol;
use super::connection::{
    AcceptedStream, H2Connection, H2ReadEvent, H2Reader, H2RecvStream, H2SendStream, H2ServerLimits,
};
use super::hpack::{HeaderBlock, HeaderField, HeaderIndexing};
use crate::error::{Error, Result};
use crate::http::{Frame as HttpFrame, Incoming, SizeHint};
use crate::protocol::grpc::server::PendingRequest;
use crate::runtime::TimeScheduler;
use crate::runtime::profile::h2::{self as timing, Scope, Step};
use crate::server::ServerSessionContext;
use crate::server::http::{HttpResponse, dispatch};
use crate::transport::tcp::TcpConnection;
use crate::{IoBuf, Resource, StaticResource};

pub(super) fn new_session(
    connection: Resource<TcpConnection>,
    protocol: &'static Http2Protocol,
    context: ServerSessionContext,
) -> Result<Resource<ServerSession>> {
    ServerSession::resource_pool()
        .acquire_with_init(|| ServerSession { connection, protocol, context })
        .map_err(|_| Error::ResourceExhausted)
}

/// HTTP/2 server session for one accepted TCP connection.
///
/// One reader advances the connection and collects unary request bodies.
/// Complete requests are dispatched to independent service tasks.
#[derive(vaelo_derive::StaticResource)]
pub(crate) struct ServerSession {
    connection: Resource<TcpConnection>,
    protocol: &'static Http2Protocol,
    context: ServerSessionContext,
}

impl ServerSession {
    /// Starts the first reader using the input from protocol probing.
    pub(crate) fn handle_read_event(self: Resource<Self>, input: IoBuf) {
        tokio::spawn(self.run_connection(input));
    }

    async fn run_connection(self: Resource<Self>, input: IoBuf) {
        let _ = self.protocol;
        let Some(socket) = self.connection.current_socket() else {
            self.connection.close();
            return;
        };
        let remote_addr = *self.connection.remote_addr();
        let limits = H2ServerLimits {
            max_header_size: self.context.http_options.max_header_size,
            max_body_size: self.context.http_options.max_body_size,
            max_concurrent_streams: self.context.http_options.max_concurrent_streams,
        };
        let connection = match H2Connection::new_server(socket, input, limits) {
            Ok(connection) => connection,
            Err(error) => {
                log::warn!(
                    "HTTP/2 server initialization failed: remote={remote_addr}, error={error:?}"
                );
                self.connection.close();
                return;
            }
        };
        self.read_and_dispatch(connection.1).await;
    }

    async fn read_and_dispatch(self: Resource<Self>, mut reader: H2Reader) {
        let remote_addr = *self.connection.remote_addr();
        let mut pending: HashMap<_, PendingRequest> = HashMap::new();
        let mut deadlines = BTreeSet::new();
        let mut deadline_wait: Option<(Instant, Pin<Box<_>>)> = None;
        let mut ready = Vec::new();
        loop {
            tokio::task::coop::consume_budget().await;
            let deadline = deadlines.first().map(|&(deadline, _)| deadline);
            if deadline != deadline_wait.as_ref().map(|(deadline, _)| *deadline) {
                deadline_wait = deadline
                    .map(|deadline| (deadline, Box::pin(TimeScheduler::wait_until(deadline))));
            }
            let mut failed_deadline = None;
            let batch = {
                let mut read = pin!(reader.read_batch());
                poll_fn(|cx| {
                    let batch = read.as_mut().poll(cx);
                    if matches!(batch, Poll::Ready(None)) {
                        return Poll::Ready(None);
                    }
                    if let Some((deadline, wait)) = deadline_wait.as_mut()
                        && let Poll::Ready(result) = wait.as_mut().poll(cx)
                    {
                        if result.is_err() {
                            failed_deadline = Some(*deadline);
                            log::warn!(
                                "gRPC pending deadline resources exhausted: remote={remote_addr}"
                            );
                        }
                        return match batch {
                            Poll::Ready(batch) => Poll::Ready(batch),
                            Poll::Pending => Poll::Ready(Some(Vec::new())),
                        };
                    }
                    batch
                })
                .await
            };
            let Some(batch) = batch else {
                self.connection.close();
                return;
            };
            let now = Instant::now();
            while let Some(&(deadline, id)) = deadlines.first() {
                if deadline > now && failed_deadline != Some(deadline) {
                    break;
                }
                deadlines.pop_first();
                let mut request = pending.remove(&id).unwrap();
                if failed_deadline != Some(deadline)
                    && let Some(Some(message)) = request.take_ready()
                {
                    ready.push(request.finish(message));
                }
            }
            for event in batch {
                match event {
                    H2ReadEvent::Accepted(accepted) => {
                        H2Reader::prepare_accepted(&accepted);
                        let id = accepted.stream.id();
                        let accepted = if is_grpc(&accepted.headers) {
                            let _time = Scope::new(true, Step::ReadRoute);
                            match PendingRequest::new(
                                remote_addr,
                                &self.context.services,
                                accepted,
                                self.context.grpc_options,
                            ) {
                                Ok(mut request) => {
                                    reader.set_direct(id);
                                    if let Some(message) = request.take_ready() {
                                        if let Some(message) = message {
                                            ready.push(request.finish(message));
                                        }
                                    } else {
                                        if let Some(deadline) = request.deadline() {
                                            deadlines.insert((deadline, id));
                                        }
                                        pending.insert(id, request);
                                    }
                                    continue;
                                }
                                Err(accepted) => accepted,
                            }
                        } else {
                            accepted
                        };
                        let session = self.clone();
                        spawn_service(
                            move || async move { session.handle_stream(remote_addr, accepted).await },
                            remote_addr,
                        );
                    }
                    H2ReadEvent::Stream { id, event } => {
                        if let Some(request) = pending.get_mut(&id) {
                            let end = match &event {
                                super::connection::ReceivedEvent::Headers {
                                    end_stream, ..
                                } => *end_stream,
                                super::connection::ReceivedEvent::Data(data) => data.end_stream,
                            };
                            let result = {
                                let _time = Scope::new(true, Step::ReadGrpcReceive);
                                request.receive(event)
                            };
                            if end {
                                reader.mark_remote_end(id);
                            }
                            let completed = match result {
                                Ok(()) => request.take_ready(),
                                Err(status) => Some(Some(Err(status))),
                            };
                            if let Some(message) = completed {
                                let request = pending.remove(&id).unwrap();
                                if let Some(deadline) = request.deadline() {
                                    deadlines.remove(&(deadline, id));
                                }
                                if let Some(message) = message {
                                    ready.push(request.finish(message));
                                }
                            }
                        } else if reader.is_direct(id) {
                            let end = match &event {
                                super::connection::ReceivedEvent::Headers {
                                    end_stream, ..
                                } => *end_stream,
                                super::connection::ReceivedEvent::Data(data) => data.end_stream,
                            };
                            if end {
                                reader.mark_remote_end(id);
                            }
                        } else {
                            reader.deliver(id, event);
                        }
                    }
                    H2ReadEvent::Failed { id, error } => {
                        reader.deliver_failure(id, error);
                        if let Some(request) = pending.remove(&id)
                            && let Some(deadline) = request.deadline()
                        {
                            deadlines.remove(&(deadline, id));
                        }
                    }
                    H2ReadEvent::Retired(id) => {
                        reader.retire(id);
                        if let Some(request) = pending.remove(&id)
                            && let Some(deadline) = request.deadline()
                        {
                            deadlines.remove(&(deadline, id));
                        }
                    }
                }
            }
            let dispatch_time = Scope::new(true, Step::ReadDispatch);
            for request in ready.drain(..) {
                let trace_id = request.trace_id();
                timing::point(true, trace_id, "handler_published");
                let session = self.clone();
                spawn_service(
                    move || async move {
                        timing::point(true, trace_id, "handler_started");
                        if let Err(error) = crate::protocol::grpc::server::handle_unary_request(
                            session.context.services.clone(),
                            request,
                            session.context.grpc_options,
                        )
                        .await
                        {
                            log::warn!(
                                "HTTP/2 gRPC stream failed: remote={remote_addr}, error={error}"
                            );
                        }
                    },
                    remote_addr,
                );
            }
            drop(dispatch_time);
        }
    }

    async fn handle_stream(&self, remote_addr: SocketAddr, accepted: AcceptedStream) {
        if is_grpc(&accepted.headers) {
            if let Err(error) = crate::protocol::grpc::server::handle_grpc_request(
                remote_addr,
                self.context.services.clone(),
                accepted,
                self.context.grpc_options,
            )
            .await
            {
                log::warn!("HTTP/2 gRPC stream failed: remote={remote_addr}, error={error}");
            }
        } else {
            let context = self.context.clone();
            let AcceptedStream { stream, headers, end_stream } = accepted;
            let (send, recv) = stream.split();
            if let Err(error) =
                handle_http_request(remote_addr, context, send, recv, headers, end_stream).await
            {
                log::warn!("HTTP/2 stream failed: remote={remote_addr}, error={error}");
            }
        }
    }
}

fn spawn_service<F>(call: impl FnOnce() -> F + Send + 'static, remote_addr: SocketAddr)
where
    F: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let mut call = Box::pin(call());
        poll_fn(|cx| poll_service(call.as_mut(), cx, remote_addr)).await;
    });
}

fn poll_service(
    call: Pin<&mut impl Future<Output = ()>>,
    cx: &mut Context<'_>,
    remote_addr: SocketAddr,
) -> Poll<()> {
    match catch_unwind(AssertUnwindSafe(|| call.poll(cx))) {
        Ok(result) => result,
        Err(_) => {
            log::warn!("HTTP/2 service panicked: remote={remote_addr}");
            Poll::Ready(())
        }
    }
}

fn is_grpc(headers: &HeaderBlock) -> bool {
    headers.fields().any(|field| {
        field.name.as_ref() == b"content-type"
            && field.value.as_ref().starts_with(b"application/grpc")
    })
}

async fn handle_http_request(
    remote_addr: SocketAddr,
    context: ServerSessionContext,
    mut send: H2SendStream,
    recv: H2RecvStream,
    headers: HeaderBlock,
    end_stream: bool,
) -> Result<()> {
    let method = headers
        .pseudo
        .method
        .as_deref()
        .and_then(|value| http::Method::from_bytes(value).ok())
        .ok_or_else(|| Error::Protocol("HTTP/2 request has invalid :method".into()))?;
    let target = headers
        .pseudo
        .path
        .as_deref()
        .and_then(|value| std::str::from_utf8(value).ok())
        .ok_or_else(|| Error::Protocol("HTTP/2 request has invalid :path".into()))?;
    let uri: http::Uri = target
        .parse()
        .map_err(|_| Error::Protocol("HTTP/2 request has invalid request target".into()))?;
    let path = uri.path().to_owned();
    let query = uri.query().map(str::to_owned);
    let mut regular = http::HeaderMap::new();
    for field in headers.fields() {
        let name = http::HeaderName::from_bytes(field.name.as_ref())
            .map_err(|_| Error::Protocol("HTTP/2 request has invalid header name".into()))?;
        let value = http::HeaderValue::from_bytes(field.value.as_ref())
            .map_err(|_| Error::Protocol("HTTP/2 request has invalid header value".into()))?;
        regular.append(name, value);
    }
    let hint = regular
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
        .map_or_else(SizeHint::unknown, SizeHint::exact);
    let request = crate::server::HttpRequest {
        method,
        version: http::Version::HTTP_2,
        path,
        query,
        headers: regular,
        body: Incoming::http2(recv, end_stream, hint),
        path_parameters: std::collections::HashMap::new(),
        remote_addr,
    };
    let response = dispatch(
        context.http_registry,
        context.builtin_registry,
        context.services,
        context.http_options,
        request,
    )
    .await;
    send_http_response(&mut send, response).await
}

async fn send_http_response(send: &mut H2SendStream, mut response: HttpResponse) -> Result<()> {
    let headers = response_headers(response.status, &response.headers)?;
    let Some(mut body) = response.streaming.take() else {
        if response.body.is_empty() {
            send.send_headers(headers, true)
                .map_err(|_| Error::Channel("failed to send HTTP/2 response headers".into()))?;
        } else {
            send.send_complete_one(headers, response.body)
                .map_err(|_| Error::Channel("failed to publish HTTP/2 response".into()))?;
        }
        return Ok(());
    };
    send_headers_wait(send, headers, false).await?;
    while let Some(frame) = poll_fn(|cx| body.as_mut().poll_frame(cx))
        .await
        .transpose()
        .map_err(|error| Error::Encode(error.to_string().into()))?
    {
        match frame {
            HttpFrame::Data(data) => send_data_wait(send, data, false).await?,
            HttpFrame::Trailers(trailers) => {
                send_headers_wait(send, regular_headers(&trailers)?, true).await?;
                return Ok(());
            }
        }
    }
    send_data_wait(send, IoBuf::new(), true).await
}

fn response_headers(status: http::StatusCode, headers: &http::HeaderMap) -> Result<HeaderBlock> {
    let mut block = regular_headers(headers)?;
    block.pseudo.status = Some(status.as_u16());
    Ok(block)
}

fn regular_headers(headers: &http::HeaderMap) -> Result<HeaderBlock> {
    let mut block = HeaderBlock::new();
    for (name, value) in headers {
        if matches!(
            name.as_str(),
            "connection" | "proxy-connection" | "keep-alive" | "transfer-encoding" | "upgrade"
        ) {
            continue;
        }
        block.push(HeaderField {
            name: Bytes::copy_from_slice(name.as_str().as_bytes()),
            value: Bytes::copy_from_slice(value.as_bytes()),
            indexing: if name == http::header::SET_COOKIE {
                HeaderIndexing::NeverIndexed
            } else {
                HeaderIndexing::WithoutIndexing
            },
        });
    }
    Ok(block)
}

async fn send_data_wait(send: &mut H2SendStream, data: IoBuf, end_stream: bool) -> Result<()> {
    let mut data = Some(data);
    poll_fn(|cx| send.poll_send_data(cx, &mut data, end_stream))
        .await
        .map_err(|_| Error::Channel("failed to send HTTP/2 response DATA".into()))
}

async fn send_headers_wait(
    send: &mut H2SendStream,
    headers: HeaderBlock,
    end_stream: bool,
) -> Result<()> {
    let mut headers = Some(headers);
    poll_fn(|cx| send.poll_send_headers(cx, &mut headers, end_stream))
        .await
        .map_err(|_| Error::Channel("failed to send HTTP/2 response HEADERS".into()))
}
