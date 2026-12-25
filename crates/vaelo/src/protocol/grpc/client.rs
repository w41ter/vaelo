// SPDX-License-Identifier: Apache-2.0

use std::cell::{RefCell, UnsafeCell};
use std::collections::VecDeque;
use std::future::Future;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use bytes::Bytes;
use tokio::net::TcpStream;

use super::framing::{MessageDirection, MessageStreamDecoder};
use super::metadata::{
    append_metadata, decode_grpc_message, decode_status_details, metadata_from_headers,
};
use super::{GrpcOptions, status_from_h2_reset};
use crate::client::recycler::{ClientActivityGuard, ClientConnectionState};
use crate::foundation::cow_hash_map::CowHashMap;
use crate::protocol::http2::connection::{
    ConnectionRole, FlowCredit, H2Connection, H2RecvStream, H2SendStream, H2Stream, H2StreamCancel,
    H2StreamDisposition, H2StreamHandoff, H2UnaryOpen, H2UnaryRequest, OpenStreamError,
    PackedUnary, PendingOpen, ReceivedEvent, RecvStreamError, RetiredH2Stream, SendHeaders,
    SendStreamError,
};
use crate::protocol::http2::hpack::{
    DeferredHeaders, HeaderBlock, HeaderField, HeaderIndexing, HeaderPrefix, HpackEncoder,
};
use crate::request_options::RequestOptions;
use crate::runtime::profile::ProfileStage;
use crate::runtime::profile::h2::{Step, Timeline};
use crate::transport::connection::ConnectionKey;
use crate::transport::inflight::CallContext;
use crate::transport::tcp::TcpSocket;
use crate::{
    Encode, Http2Options, IoBuf, IoBufBuilder, MethodDescriptor, Resource, ResourceId,
    StaticResource, Status, StatusCode, TcpTransport,
};

const NULL_ID: u64 = u64::MAX;
const UNCONNECTED_ID: u64 = u64::MAX - 1;
const CONNECTION_DISCONNECTED: u8 = 0;
const CONNECTION_CONNECTING: u8 = 1;
const CONNECTION_CONNECTED: u8 = 2;
const CONNECTION_CLOSED: u8 = 3;
const TIMELINE: Timeline = Timeline::client();

#[derive(StaticResource)]
struct GrpcConnection {
    remote: SocketAddr,
    connect_timeout: Option<std::time::Duration>,
    state: AtomicU8,
    submit_head: AtomicU64,
    h2_id: AtomicU64,
    activity: Option<Resource<ClientConnectionState>>,
    http2_options: Http2Options,
}

/// Pooled application state for one unary exchange. Stream-open initialization
/// precedes handoff to the owning H2 reader.
#[derive(vaelo_derive::StaticResource)]
struct GrpcUnaryExchange {
    next: AtomicU64,
    #[cfg(feature = "profile")]
    submitted_at: Option<Instant>,
    context: UnsafeCell<Option<Resource<CallContext>>>,
    cancel: OnceLock<H2StreamCancel>,
    state: UnsafeCell<GrpcExchangeState>,
}

// Unary state is intentionally inline on the pooled exchange hot path.
#[allow(clippy::large_enum_variant)]
enum GrpcExchangeState {
    Opening { max_message_size: usize, queued_request: Option<H2UnaryRequest> },
    Unary(GrpcUnaryState),
    Streaming(Resource<GrpcStreamingCall>),
}

struct GrpcUnaryState {
    #[cfg(feature = "profile")]
    published_at: Option<Instant>,
    decoder: MessageStreamDecoder,
    response_headers_seen: bool,
    response: Option<IoBuf>,
    metadata: crate::MetadataMap,
    trailers: crate::MetadataMap,
    deferred: Option<DeferredResponseHeaders>,
}

struct GrpcUnaryOutput {
    payload: IoBuf,
    metadata: crate::MetadataMap,
    trailers: crate::MetadataMap,
    deferred: Option<DeferredResponseHeaders>,
}

pub(crate) struct DeferredResponseHeaders(DeferredHeaderStorage);

enum DeferredHeaderStorage {
    Pooled(Resource<DeferredHeaderBlocks>),
    Heap(Box<DeferredHeaderBlocks>),
}

/// Owns validation even if completion loses the timeout race or the caller
/// drops a ready response. The connection ID does not pin a closed socket.
#[derive(vaelo_derive::StaticResource)]
struct DeferredHeaderBlocks {
    connection: ResourceId<H2Connection>,
    initial: Option<DeferredHeaders>,
    trailers: Option<DeferredHeaders>,
}

impl DeferredResponseHeaders {
    fn new(connection: ResourceId<H2Connection>) -> Self {
        let create = || DeferredHeaderBlocks { connection, initial: None, trailers: None };
        let storage = match DeferredHeaderBlocks::resource_pool().acquire_with_init(create) {
            Ok(blocks) => DeferredHeaderStorage::Pooled(blocks),
            Err(_) => DeferredHeaderStorage::Heap(Box::new(create())),
        };
        Self(storage)
    }

    fn blocks_mut(&mut self) -> &mut DeferredHeaderBlocks {
        match &mut self.0 {
            DeferredHeaderStorage::Pooled(blocks) => {
                // SAFETY: this wrapper owns the only handle; it never exposes the ID.
                unsafe { blocks.get_mut_unchecked() }.expect("unique deferred header storage")
            }
            DeferredHeaderStorage::Heap(blocks) => blocks,
        }
    }

    pub(crate) fn decode(
        &mut self,
        metadata: &mut crate::MetadataMap,
        trailers: &mut crate::MetadataMap,
    ) -> Result<(), Status> {
        self.blocks_mut().decode(metadata, trailers)
    }
}

impl DeferredHeaderBlocks {
    fn decode_block(
        connection: ResourceId<H2Connection>,
        block: DeferredHeaders,
    ) -> Result<HeaderBlock, Status> {
        let _time = TIMELINE.scope(Step::ReadHpackDeferred);
        block.decode().map_err(|error| {
            if let Some(connection) = H2Connection::resource_pool().get(connection) {
                connection.fail_compression();
            }
            Status::internal(error.to_string())
        })
    }

    fn decode(
        &mut self,
        metadata: &mut crate::MetadataMap,
        trailers: &mut crate::MetadataMap,
    ) -> Result<(), Status> {
        let initial = self.initial.take().map_or(Ok(()), |block| {
            let headers = Self::decode_block(self.connection, block)?;
            *metadata = metadata_from_headers(&headers)?;
            Ok(())
        });
        let terminal = self.trailers.take().map_or(Ok(()), |block| {
            let headers = Self::decode_block(self.connection, block)?;
            // The reader already checked the exact success code. Decode the
            // message/details as well to preserve validation of success trailers.
            let mut status = grpc_status_from_headers(&headers)?
                .ok_or_else(|| Status::internal("gRPC response missing grpc-status"))?;
            *trailers = std::mem::take(status.metadata_mut());
            Ok(())
        });
        initial.and(terminal)
    }
}

impl Drop for DeferredHeaderBlocks {
    fn drop(&mut self) {
        for block in [self.initial.take(), self.trailers.take()].into_iter().flatten() {
            let _ = Self::decode_block(self.connection, block);
        }
    }
}

// Stream-open initialization precedes publication. The H2 reader then owns
// unary access to state and context. Cancellation reads its separate handle.
unsafe impl Sync for GrpcUnaryExchange {}

#[derive(vaelo_derive::StaticResource)]
pub(crate) struct GrpcStreamingCall {
    context: Resource<CallContext>,
    open: Mutex<GrpcStreamingOpen>,
    cancel: Mutex<Option<H2StreamCancel>>,
    initial_headers: Mutex<Option<IoBuf>>,
    initial_payload: Mutex<Option<IoBuf>>,
    request_streaming: bool,
}

struct GrpcStreamingOpen {
    send: Option<Result<H2SendStream, Status>>,
    recv: Option<Result<H2RecvStream, Status>>,
    send_waker: Option<Waker>,
    recv_waker: Option<Waker>,
}

pub(crate) struct GrpcClientSendStream {
    call: Resource<GrpcStreamingCall>,
    h2: Option<H2SendStream>,
    finished: bool,
    max_encoding_message_size: usize,
}

pub(crate) struct GrpcClientRecvStream {
    call: Resource<GrpcStreamingCall>,
    h2: Option<H2RecvStream>,
    decoder: MessageStreamDecoder,
    messages: VecDeque<IoBuf>,
    credits: Vec<FlowCredit>,
    release_credits_when_empty: bool,
    response_headers_seen: bool,
    trailers: Option<crate::MetadataMap>,
    terminal: bool,
}

static GRPC_CONNECTIONS: LazyLock<CowHashMap<ConnectionKey, Resource<GrpcConnection>>> =
    LazyLock::new(CowHashMap::new);

pub(crate) fn close_cached(key: &ConnectionKey) {
    GRPC_CONNECTIONS.remove(key);
}

pub(crate) fn submit_unary(
    key: ConnectionKey,
    short_connection: bool,
    send: H2UnaryRequest,
    config: GrpcOptions,
    http2_options: Http2Options,
    context: Resource<CallContext>,
) -> Result<(), Status> {
    let lookup_time = TIMELINE.scope(Step::WriteConnectionLookup);
    let (connection, activity) = connection_for(key, short_connection, http2_options)?;
    drop(lookup_time);
    if let Some(activity) = activity {
        context.set_connection_activity(activity);
    }
    let alloc_time = TIMELINE.scope(Step::WriteExchangeAlloc);
    let exchange = GrpcUnaryExchange::resource_pool()
        .acquire_with_init(|| GrpcUnaryExchange {
            next: AtomicU64::new(UNCONNECTED_ID),
            #[cfg(feature = "profile")]
            submitted_at: TIMELINE.now(),
            context: UnsafeCell::new(Some(context)),
            cancel: OnceLock::new(),
            state: UnsafeCell::new(GrpcExchangeState::Opening {
                max_message_size: config.max_decoding_message_size,
                queued_request: None,
            }),
        })
        .map_err(|_| Status::new(StatusCode::ResourceExhausted, "gRPC call resources exhausted"))?;
    drop(alloc_time);
    GrpcConnection::submit(connection, exchange, Some(send));
    Ok(())
}

pub(crate) fn submit_streaming(
    key: ConnectionKey,
    short_connection: bool,
    method: &'static MethodDescriptor,
    options: RequestOptions,
    config: GrpcOptions,
    http2_options: Http2Options,
    context: Resource<CallContext>,
    initial_payload: Option<IoBuf>,
) -> Result<(Option<GrpcClientSendStream>, GrpcClientRecvStream), Status> {
    let prefix = request_header_prefix(key.remote, method)?;
    let headers = encode_request_headers(&prefix, &options)?;
    let (connection, activity) = connection_for(key, short_connection, http2_options)?;
    if let Some(activity) = activity {
        context.set_connection_activity(activity);
    }
    let call = GrpcStreamingCall::resource_pool()
        .acquire_with_init(|| GrpcStreamingCall {
            context: context.clone(),
            open: Mutex::new(GrpcStreamingOpen {
                send: None,
                recv: None,
                send_waker: None,
                recv_waker: None,
            }),
            cancel: Mutex::new(None),
            initial_headers: Mutex::new(Some(headers)),
            request_streaming: initial_payload.is_none(),
            initial_payload: Mutex::new(initial_payload),
        })
        .map_err(|_| {
            Status::new(StatusCode::ResourceExhausted, "gRPC streaming resources exhausted")
        })?;
    if !context.set_completion_notifier(call.id().as_u64(), GrpcStreamingCall::context_completed) {
        return Err(context
            .completed_status()
            .unwrap_or_else(|| Status::new(StatusCode::Canceled, "gRPC streaming call canceled")));
    }
    let exchange = GrpcUnaryExchange::resource_pool()
        .acquire_with_init(|| GrpcUnaryExchange {
            next: AtomicU64::new(UNCONNECTED_ID),
            #[cfg(feature = "profile")]
            submitted_at: TIMELINE.now(),
            context: UnsafeCell::new(Some(context)),
            cancel: OnceLock::new(),
            state: UnsafeCell::new(GrpcExchangeState::Streaming(call.clone())),
        })
        .map_err(|_| Status::new(StatusCode::ResourceExhausted, "gRPC call resources exhausted"))?;
    GrpcConnection::submit(connection, exchange, None);
    let sender = call.request_streaming.then(|| GrpcClientSendStream {
        call: call.clone(),
        h2: None,
        finished: false,
        max_encoding_message_size: config.max_encoding_message_size,
    });
    Ok((
        sender,
        GrpcClientRecvStream {
            call,
            h2: None,
            decoder: MessageStreamDecoder::new(
                config.max_decoding_message_size,
                MessageDirection::Response,
            ),
            messages: VecDeque::new(),
            credits: Vec::new(),
            release_credits_when_empty: false,
            response_headers_seen: false,
            trailers: None,
            terminal: false,
        },
    ))
}

fn connection_for(
    key: ConnectionKey,
    short_connection: bool,
    http2_options: Http2Options,
) -> Result<(Resource<GrpcConnection>, Option<ClientActivityGuard>), Status> {
    let create = || {
        let activity = if short_connection {
            None
        } else {
            Some(ClientConnectionState::create().map_err(Status::from)?)
        };
        GrpcConnection::resource_pool()
            .acquire_with_init(|| GrpcConnection {
                remote: key.remote,
                connect_timeout: key.connect_timeout,
                state: AtomicU8::new(CONNECTION_DISCONNECTED),
                submit_head: AtomicU64::new(NULL_ID),
                h2_id: AtomicU64::new(NULL_ID),
                activity,
                http2_options,
            })
            .map_err(|_| {
                Status::new(StatusCode::ResourceExhausted, "gRPC connection resources exhausted")
            })
    };
    if short_connection {
        return create().map(|connection| (connection, None));
    }
    loop {
        let connection = GRPC_CONNECTIONS.get_or_try_insert_with(key, create)?;
        if let Some(activity) = connection.try_acquire_activity() {
            return Ok((connection, activity));
        }
        GRPC_CONNECTIONS.remove_if(&key, |cached| cached.id() == connection.id());
    }
}

impl GrpcConnection {
    fn try_acquire_activity(&self) -> Option<Option<ClientActivityGuard>> {
        match &self.activity {
            Some(activity) => ClientConnectionState::try_acquire(activity).map(Some),
            None => Some(None),
        }
    }

    fn try_retire(&self, now_ms: u64) -> bool {
        self.activity.as_ref().is_some_and(|activity| activity.try_retire(now_ms))
    }

    fn close(&self) {
        if self.state.swap(CONNECTION_CLOSED, Ordering::AcqRel) == CONNECTION_CLOSED {
            return;
        }
        let raw = self.h2_id.swap(NULL_ID, Ordering::AcqRel);
        if raw != NULL_ID {
            let h2 =
                unsafe { H2Connection::resource_pool().reclaim_owned_id(h2_connection_id(raw)) };
            h2.close();
        }
    }

    fn submit(
        connection: Resource<Self>,
        exchange: Resource<GrpcUnaryExchange>,
        send: Option<H2UnaryRequest>,
    ) {
        let _time = TIMELINE.scope(Step::WriteSubmitQueue);
        if connection.state.load(Ordering::Acquire) == CONNECTION_CONNECTED
            && let Some(h2) = connection.current_h2()
            && h2.is_accepting_streams()
        {
            if exchange.context().is_active() {
                match h2.publish_open(GrpcUnaryExchange::into_pending_open(exchange, send)) {
                    Ok(()) => h2.drive_published(),
                    Err(error) => {
                        if matches!(
                            error,
                            OpenStreamError::ConnectionClosed | OpenStreamError::ConnectionDraining
                        ) {
                            connection.invalidate_h2(&h2);
                        }
                    }
                }
            }
            return;
        }
        if let Some(send) = send {
            // SAFETY: this exchange has not been published to the connect queue.
            let GrpcExchangeState::Opening { queued_request, .. } =
                (unsafe { &mut *exchange.state.get() })
            else {
                unreachable!()
            };
            *queued_request = Some(send);
        }
        let exchange_id = exchange.id().as_u64();
        let previous = connection.submit_head.swap(exchange_id, Ordering::AcqRel);
        if previous == NULL_ID {
            exchange.set_next_none();
            Self::ensure_connected_then_submit(connection, SubmitCursor::new(exchange));
        } else {
            exchange.set_next_raw(previous);
            std::mem::forget(exchange);
        }
    }

    fn ensure_connected_then_submit(connection: Resource<Self>, cursor: SubmitCursor) {
        loop {
            match connection.state.load(Ordering::Acquire) {
                CONNECTION_CONNECTED => {
                    let Some(h2) = connection.current_h2() else {
                        let _ = connection.state.compare_exchange(
                            CONNECTION_CONNECTED,
                            CONNECTION_DISCONNECTED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        );
                        continue;
                    };
                    if h2.is_accepting_streams() {
                        Self::drain_connected(connection, h2, cursor);
                        return;
                    }
                    connection.invalidate_h2(&h2);
                }
                CONNECTION_DISCONNECTED => {
                    if connection
                        .state
                        .compare_exchange(
                            CONNECTION_DISCONNECTED,
                            CONNECTION_CONNECTING,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        tokio::spawn(Self::connect_task(connection, cursor));
                        return;
                    }
                }
                CONNECTION_CONNECTING => {
                    debug_assert!(false, "gRPC submit owner cannot race another connect owner");
                    return;
                }
                CONNECTION_CLOSED => {
                    Self::fail_cursor_and_successors(
                        connection,
                        cursor,
                        Status::new(StatusCode::Unavailable, "gRPC connection closed"),
                    );
                    return;
                }
                _ => unreachable!(),
            }
        }
    }

    async fn connect_task(connection: Resource<Self>, cursor: SubmitCursor) {
        let result =
            connect(connection.remote, connection.connect_timeout).await.and_then(|stream| {
                let socket = TcpSocket::resource_pool()
                    .acquire_with_init(|| TcpSocket::new(TcpTransport::new(stream)))
                    .map_err(|error| {
                        Status::new(
                            StatusCode::ResourceExhausted,
                            format!("gRPC socket resource unavailable: {error:?}"),
                        )
                    })?;
                H2Connection::try_new_with_options(
                    ConnectionRole::Client,
                    socket,
                    connection.http2_options,
                )
                .map_err(recv_status)
            });
        match result {
            Ok(h2) => {
                let raw = h2.clone().into_owned_id().as_u64();
                if connection
                    .h2_id
                    .compare_exchange(NULL_ID, raw, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    drop(unsafe {
                        H2Connection::resource_pool().reclaim_owned_id(h2_connection_id(raw))
                    });
                    Self::fail_cursor_and_successors(
                        connection,
                        cursor,
                        Status::new(StatusCode::Unavailable, "gRPC connection closed"),
                    );
                    return;
                }
                if connection
                    .state
                    .compare_exchange(
                        CONNECTION_CONNECTING,
                        CONNECTION_CONNECTED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_err()
                {
                    connection.invalidate_h2(&h2);
                    Self::fail_cursor_and_successors(
                        connection,
                        cursor,
                        Status::new(StatusCode::Unavailable, "gRPC connection closed"),
                    );
                    return;
                }
                Self::drain_connected(connection, h2, cursor);
            }
            Err(status) => {
                let _ = connection.state.compare_exchange(
                    CONNECTION_CONNECTING,
                    CONNECTION_DISCONNECTED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
                Self::fail_cursor_and_successors(connection, cursor, status);
            }
        }
    }

    fn current_h2(&self) -> Option<Resource<H2Connection>> {
        let raw = self.h2_id.load(Ordering::Acquire);
        if raw == NULL_ID { None } else { H2Connection::resource_pool().get(h2_connection_id(raw)) }
    }

    fn invalidate_h2(&self, h2: &Resource<H2Connection>) {
        let raw = h2.id().as_u64();
        if self.h2_id.compare_exchange(raw, NULL_ID, Ordering::AcqRel, Ordering::Acquire).is_ok() {
            drop(unsafe { H2Connection::resource_pool().reclaim_owned_id(h2_connection_id(raw)) });
            let _ = self.state.compare_exchange(
                CONNECTION_CONNECTED,
                CONNECTION_DISCONNECTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }

    // Only connecting/reconnecting calls use this queue; connected calls publish to
    // H2 directly.
    fn drain_connected(
        connection: Resource<Self>,
        h2: Resource<H2Connection>,
        mut cursor: SubmitCursor,
    ) {
        let _time = TIMELINE.scope(Step::WriteSubmitDrain);
        let mut published = false;
        loop {
            let current_id = cursor.exchange.id().as_u64();
            let next = cursor.exchange.take_next();
            let unavailable = if cursor.exchange.context().is_active() {
                let open = GrpcUnaryExchange::into_pending_open(cursor.exchange, None);
                match h2.publish_open(open) {
                    Ok(()) => {
                        published = true;
                        false
                    }
                    Err(error) => matches!(
                        error,
                        OpenStreamError::ConnectionClosed | OpenStreamError::ConnectionDraining
                    ),
                }
            } else {
                false
            };

            let Some(next_cursor) =
                Self::advance_cursor(&connection, current_id, cursor.tail_id, next)
            else {
                if published {
                    h2.drive_published();
                }
                if unavailable {
                    connection.invalidate_h2(&h2);
                }
                return;
            };
            cursor = next_cursor;
            if unavailable {
                if published {
                    h2.drive_published();
                }
                connection.invalidate_h2(&h2);
                Self::ensure_connected_then_submit(connection.clone(), cursor);
                return;
            }
        }
    }

    fn advance_cursor(
        connection: &Self,
        current_id: u64,
        tail_id: u64,
        next: Option<Resource<GrpcUnaryExchange>>,
    ) -> Option<SubmitCursor> {
        if let Some(exchange) = next {
            return Some(SubmitCursor { exchange, tail_id });
        }
        debug_assert_eq!(current_id, tail_id);
        match connection.submit_head.compare_exchange(
            tail_id,
            NULL_ID,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => None,
            Err(actual) => Some(SubmitCursor {
                exchange: reverse_published_stack_until(actual, tail_id),
                tail_id: actual,
            }),
        }
    }

    fn fail_cursor_and_successors(
        connection: Resource<Self>,
        mut cursor: SubmitCursor,
        status: Status,
    ) {
        loop {
            let current_id = cursor.exchange.id().as_u64();
            let next = cursor.exchange.take_next();
            cursor.exchange.complete(Err(status.clone()));
            let Some(next_cursor) =
                Self::advance_cursor(&connection, current_id, cursor.tail_id, next)
            else {
                return;
            };
            cursor = next_cursor;
        }
    }
}

pub(crate) fn recycle_idle_bucket(bucket: usize, now_ms: u64) {
    let mut retired = Vec::new();
    GRPC_CONNECTIONS.visit_bucket(bucket, |key, connection| {
        if connection.try_retire(now_ms) {
            retired.push((*key, connection.clone()));
        }
    });
    for (key, connection) in retired {
        GRPC_CONNECTIONS.remove_if(&key, |cached| cached.id() == connection.id());
        connection.close();
    }
}

impl Drop for GrpcConnection {
    fn drop(&mut self) {
        self.state.store(CONNECTION_CLOSED, Ordering::Release);
        let raw = self.h2_id.swap(NULL_ID, Ordering::AcqRel);
        if raw != NULL_ID {
            drop(unsafe { H2Connection::resource_pool().reclaim_owned_id(h2_connection_id(raw)) });
        }
    }
}

struct SubmitCursor {
    exchange: Resource<GrpcUnaryExchange>,
    tail_id: u64,
}

impl SubmitCursor {
    fn new(exchange: Resource<GrpcUnaryExchange>) -> Self {
        let tail_id = exchange.id().as_u64();
        Self { exchange, tail_id }
    }
}

impl GrpcUnaryExchange {
    fn context(&self) -> &Resource<CallContext> {
        // SAFETY: only the submit owner, the unary receiver, or the streaming
        // handoff reads this field. The receiver takes it on packed completion.
        unsafe { &*self.context.get() }.as_ref().expect("active exchange has a context")
    }

    fn into_pending_open(exchange: Resource<Self>, send: Option<H2UnaryRequest>) -> PendingOpen {
        // SAFETY: the submitter owns the exchange until publication.
        let state = unsafe { &mut *exchange.state.get() };
        match state {
            GrpcExchangeState::Opening { max_message_size, queued_request } => {
                let request =
                    send.or_else(|| queued_request.take()).expect("unary request published once");
                *state = GrpcExchangeState::Unary(GrpcUnaryState::new(*max_message_size));
                PendingOpen::Unary(H2UnaryOpen { request, receiver: UnaryReceiver(exchange) })
            }
            GrpcExchangeState::Streaming(_) => PendingOpen::Handoff(Self::into_handoff(exchange)),
            GrpcExchangeState::Unary(_) => unreachable!("unary exchange already published"),
        }
    }

    fn take_next(&self) -> Option<Resource<Self>> {
        let raw = self.next.swap(NULL_ID, Ordering::AcqRel);
        if raw == NULL_ID || raw == UNCONNECTED_ID {
            return None;
        }
        Some(unsafe { Self::resource_pool().reclaim_owned_id(resource_id(raw)) })
    }

    fn take_connected_next_raw(&self) -> u64 {
        let mut spins = 0;
        let raw = loop {
            let raw = self.next.load(Ordering::Acquire);
            if raw != UNCONNECTED_ID {
                break raw;
            }
            if spins < 64 {
                std::hint::spin_loop();
                spins += 1;
            } else {
                std::thread::yield_now();
            }
        };
        let taken = self.next.swap(NULL_ID, Ordering::AcqRel);
        debug_assert_eq!(taken, raw);
        raw
    }

    fn set_next(&self, next: Resource<Self>) {
        self.next.store(next.into_owned_id().as_u64(), Ordering::Release);
    }

    fn set_next_raw(&self, raw: u64) {
        self.next.store(raw, Ordering::Release);
    }

    fn set_next_none(&self) {
        self.next.store(NULL_ID, Ordering::Release);
    }

    fn into_handoff(exchange: Resource<Self>) -> H2StreamHandoff {
        let token = exchange.into_owned_id().as_u64();
        H2StreamHandoff::new(
            token,
            Self::handoff_active,
            Self::handoff_opened,
            Self::handoff_rejected,
            Self::handoff_release,
        )
    }

    fn handoff_active(token: u64) -> bool {
        Self::get(token).is_some_and(|exchange| exchange.context().is_active())
    }

    fn handoff_opened(token: u64, stream: H2Stream) {
        let Some(exchange) = Self::get(token) else { return };
        let call = {
            // SAFETY: the H2 owner serializes the one-shot open callback.
            let state = unsafe { &*exchange.state.get() };
            let GrpcExchangeState::Streaming(call) = state else { return };
            call.clone()
        };
        call.opened(stream);
    }

    fn handoff_rejected(token: u64, error: OpenStreamError) {
        if let Some(exchange) = Self::get(token) {
            let status = open_status(error);
            // SAFETY: rejection is serialized by the connection submit owner.
            match unsafe { &*exchange.state.get() } {
                GrpcExchangeState::Opening { .. } | GrpcExchangeState::Unary(_) => {
                    exchange.complete(Err(status))
                }
                GrpcExchangeState::Streaming(call) => call.fail(status),
            }
        }
    }
}

/// Moved from the open command to the reader once a stream ID is assigned.
/// No raw reference transfer or per-frame pool lookup is needed.
pub(crate) struct UnaryReceiver(Resource<GrpcUnaryExchange>);

pub(crate) struct RetiredUnaryExchange {
    _stream: Option<RetiredH2Stream>,
    _exchange: Resource<GrpcUnaryExchange>,
}

impl UnaryReceiver {
    pub(crate) fn is_active(&self) -> bool {
        self.0.context().is_active()
    }

    pub(crate) fn bind(&mut self, cancel: H2StreamCancel) -> bool {
        let exchange = &self.0;
        let token = exchange.id().as_u64();
        #[cfg(feature = "profile")]
        {
            let id = cancel.trace_id();
            if TIMELINE.sampled(id) {
                if let Some(at) = exchange.submitted_at {
                    TIMELINE.point_at(id, "submitted", at);
                }
                exchange.context().set_h2_trace_id(id);
            }
            // SAFETY: bind runs once before the receiver is handed to the reader.
            let GrpcExchangeState::Unary(state) = (unsafe { &*exchange.state.get() }) else {
                unreachable!()
            };
            if let Some(at) = state.published_at {
                TIMELINE.point_at(id, "published", at);
            }
        }
        // The call context invokes this hook at most once. The cancellation
        // handle contains IDs only and can live until the exchange is dropped.
        assert!(exchange.cancel.set(cancel).is_ok());
        exchange.context().set_completion_notifier(token, GrpcUnaryExchange::cancel)
    }

    pub(crate) fn receive(
        &mut self,
        event: ReceivedEvent,
        end_stream: bool,
    ) -> H2StreamDisposition {
        self.receive_with(end_stream, |state| state.receive(event, end_stream))
    }

    pub(crate) fn receive_fixed_success(&mut self) -> H2StreamDisposition {
        self.receive_with(true, |state| state.finish_success().map(Some))
    }

    pub(crate) fn accepts_packed_message(&mut self, data: &[u8]) -> bool {
        // SAFETY: the receiver is the sole owner of the published unary state.
        let GrpcExchangeState::Unary(state) = (unsafe { &*self.0.state.get() }) else {
            return false;
        };
        self.is_active() && state.decoder.is_single_message(data)
    }

    pub(crate) fn receive_packed_success(
        self,
        message: IoBuf,
        retired: Option<RetiredH2Stream>,
    ) -> (bool, Option<ClientActivityGuard>) {
        let _receive_time = TIMELINE.scope(Step::ReadGrpcReceive);
        let _complete_time = TIMELINE.scope(Step::ReadComplete);
        // SAFETY: the consumed receiver exclusively owns unary access. Take
        // the context before storing the exchange in its result to avoid a cycle.
        let context = unsafe { &mut *self.0.context.get() }.take().unwrap();
        let sample = context.sample();
        let start = sample.start();
        let retired = RetiredUnaryExchange { _stream: retired, _exchange: self.0 };
        let completed = context.complete_packed_success(message, retired);
        sample.record_elapsed(ProfileStage::ClientCompleteContext, start);
        completed
    }

    fn receive_with(
        &mut self,
        end_stream: bool,
        receive: impl FnOnce(&mut GrpcUnaryState) -> Result<Option<GrpcUnaryOutput>, Status>,
    ) -> H2StreamDisposition {
        let _time = TIMELINE.scope(Step::ReadGrpcReceive);
        let exchange = &self.0;
        // SAFETY: the receiver is the sole owner of the published unary state.
        let GrpcExchangeState::Unary(state) = (unsafe { &mut *exchange.state.get() }) else {
            return H2StreamDisposition::Cancel;
        };
        if !exchange.context().is_active() {
            drop(state.deferred.take());
            return H2StreamDisposition::Cancel;
        }
        let result = receive(state);
        Self::finish_event(exchange, state, result, end_stream)
    }

    pub(crate) fn can_defer_headers(headers: &HeaderBlock, trailers: bool) -> bool {
        let pseudo = &headers.pseudo;
        if pseudo.has_request_fields() {
            return false;
        }
        if trailers {
            return pseudo.status.is_none() && header_value(headers, b"grpc-status") == Some(b"0");
        }
        pseudo.status == Some(200) && validate_grpc_content_type(headers).is_ok()
    }

    pub(crate) fn receive_deferred(
        &mut self,
        block: DeferredHeaders,
        trailers: bool,
        connection: ResourceId<H2Connection>,
    ) -> H2StreamDisposition {
        let _time = TIMELINE.scope(Step::ReadGrpcReceive);
        let exchange = &self.0;
        // SAFETY: only the owning H2 reader can deliver these header blocks.
        let GrpcExchangeState::Unary(state) = (unsafe { &mut *exchange.state.get() }) else {
            unreachable!("only unary receivers defer response headers")
        };
        let pending = state
            .deferred
            .get_or_insert_with(|| DeferredResponseHeaders::new(connection))
            .blocks_mut();
        if trailers {
            debug_assert!(pending.trailers.is_none());
            pending.trailers = Some(block);
        } else {
            debug_assert!(pending.initial.is_none());
            pending.initial = Some(block);
            state.response_headers_seen = true;
        }
        if !exchange.context().is_active() {
            drop(state.deferred.take());
            return H2StreamDisposition::Cancel;
        }
        if trailers {
            let result = state.finish_success().map(Some);
            Self::finish_event(exchange, state, result, true)
        } else {
            H2StreamDisposition::Continue
        }
    }

    fn finish_event(
        exchange: &GrpcUnaryExchange,
        state: &mut GrpcUnaryState,
        result: Result<Option<GrpcUnaryOutput>, Status>,
        end: bool,
    ) -> H2StreamDisposition {
        match result {
            Ok(Some(output)) => {
                exchange.complete(Ok(output));
                H2StreamDisposition::Complete
            }
            Ok(None) => H2StreamDisposition::Continue,
            Err(status) => {
                exchange.complete(Err(state.decode_before_error(status)));
                if end { H2StreamDisposition::Complete } else { H2StreamDisposition::Cancel }
            }
        }
    }

    pub(crate) fn fail(self, error: RecvStreamError) {
        let status = recv_status(error);
        // SAFETY: consuming the receiver ends this stream's access to its state.
        let GrpcExchangeState::Unary(state) = (unsafe { &mut *self.0.state.get() }) else {
            unreachable!("only unary receivers own the exchange")
        };
        self.0.complete(Err(state.decode_before_error(status)));
    }

    pub(crate) fn reject(self, error: OpenStreamError) {
        self.0.complete(Err(open_status(error)));
    }

    #[cfg(test)]
    pub(crate) fn for_test() -> Self {
        Self(tests::test_exchange())
    }

    #[cfg(test)]
    pub(crate) fn for_test_with_token() -> (Self, crate::transport::inflight::CallToken) {
        let exchange = tests::test_exchange();
        let token = crate::transport::inflight::CallToken::new(exchange.context().clone());
        (Self(exchange), token)
    }
}

impl GrpcUnaryExchange {
    fn cancel(token: u64) {
        let Some(exchange) = Self::get(token) else {
            return;
        };
        if let Some(cancel) = exchange.cancel.get() {
            cancel.cancel();
        }
    }

    fn handoff_release(token: u64) {
        let id = resource_id(token);
        // SAFETY: H2StreamHandoff owns exactly the reference transferred by
        // `into_handoff`, and invokes this release callback exactly once.
        drop(unsafe { Self::resource_pool().reclaim_owned_id(id) });
    }

    fn get(token: u64) -> Option<Resource<Self>> {
        Self::resource_pool().get(resource_id(token))
    }

    fn complete(&self, result: Result<GrpcUnaryOutput, Status>) {
        let _time = TIMELINE.scope(Step::ReadComplete);
        // SAFETY: completion runs before publication or on the owning H2 reader.
        if let GrpcExchangeState::Streaming(call) = unsafe { &*self.state.get() } {
            let status = match result {
                Ok(_) => Status::new(StatusCode::Internal, "invalid streaming completion"),
                Err(status) => status,
            };
            call.fail(status);
            return;
        }
        let context = self.context();
        let sample = context.sample();
        let complete_start = sample.start();
        match result {
            Ok(output) => {
                context.complete_with_headers(
                    output.payload,
                    None,
                    output.metadata,
                    output.trailers,
                    output.deferred,
                );
            }
            Err(status) => {
                let _ = context.complete_from_protocol(
                    IoBuf::new(),
                    Some(status),
                    crate::MetadataMap::new(),
                    crate::MetadataMap::new(),
                );
            }
        }
        sample.record_elapsed(ProfileStage::ClientCompleteContext, complete_start);
    }
}

impl GrpcStreamingCall {
    fn opened(self: Resource<Self>, stream: H2Stream) {
        if !self.context.is_active() {
            drop(stream);
            return;
        }
        let (mut send, recv) = stream.split();
        let Some(headers) = self.initial_headers.lock().unwrap().take() else {
            drop(send);
            drop(recv);
            return;
        };
        if send
            .send_headers(SendHeaders::Encoded { block: headers, has_pseudo: true }, false)
            .is_err()
        {
            self.fail(Status::new(StatusCode::Unavailable, "failed to send gRPC request headers"));
            return;
        }
        if let Some(payload) = self.initial_payload.lock().unwrap().take()
            && send.send_data(payload, true).is_err()
        {
            self.fail(Status::new(StatusCode::Unavailable, "failed to send gRPC request message"));
            return;
        }
        let cancel = send.cancel_handle();
        *self.cancel.lock().unwrap() = Some(cancel);
        let (send_waker, recv_waker) = {
            let mut open = self.open.lock().unwrap();
            if open.send.is_some() || open.recv.is_some() {
                drop(open);
                if let Some(cancel) = self.cancel.lock().unwrap().take() {
                    cancel.cancel();
                }
                return;
            }
            if self.request_streaming {
                open.send = Some(Ok(send));
            } else {
                drop(send);
            }
            open.recv = Some(Ok(recv));
            (open.send_waker.take(), open.recv_waker.take())
        };
        if let Some(waker) = send_waker {
            waker.wake();
        }
        if let Some(waker) = recv_waker {
            waker.wake();
        }
    }

    fn context_completed(token: u64) {
        let Some(call) = Self::resource_pool().get(resource_id_for::<Self>(token)) else {
            return;
        };
        if let Some(cancel) = call.cancel.lock().unwrap().take() {
            cancel.cancel();
        }
        let status = call
            .context
            .completed_status()
            .unwrap_or_else(|| Status::new(StatusCode::Canceled, "gRPC streaming call canceled"));
        call.publish_failure(status);
    }

    fn fail(&self, status: Status) {
        self.context.clear_completion_notifier();
        let _ = self.context.complete(IoBuf::new(), IoBuf::new(), Some(status.clone()));
        if let Some(cancel) = self.cancel.lock().unwrap().take() {
            cancel.cancel();
        }
        self.publish_failure(status);
    }

    fn publish_failure(&self, status: Status) {
        let (send_waker, recv_waker) = {
            let mut open = self.open.lock().unwrap();
            if open.send.is_none() {
                open.send = Some(Err(status.clone()));
            }
            if open.recv.is_none() {
                open.recv = Some(Err(status));
            }
            (open.send_waker.take(), open.recv_waker.take())
        };
        if let Some(waker) = send_waker {
            waker.wake();
        }
        if let Some(waker) = recv_waker {
            waker.wake();
        }
    }

    fn poll_send(&self, context: &mut Context<'_>) -> Poll<Result<H2SendStream, Status>> {
        let mut open = self.open.lock().unwrap();
        if let Some(result) = open.send.take() {
            return Poll::Ready(result);
        }
        crate::runtime::sched::register_waker(&mut open.send_waker, context.waker());
        Poll::Pending
    }

    fn poll_recv(&self, context: &mut Context<'_>) -> Poll<Result<H2RecvStream, Status>> {
        let mut open = self.open.lock().unwrap();
        if let Some(result) = open.recv.take() {
            return Poll::Ready(result);
        }
        crate::runtime::sched::register_waker(&mut open.recv_waker, context.waker());
        Poll::Pending
    }

    fn complete_ok(&self) {
        self.context.clear_completion_notifier();
        self.cancel.lock().unwrap().take();
        let _ = self.context.complete(IoBuf::new(), IoBuf::new(), None);
    }

    pub(crate) fn cancel(&self) {
        let _ = self.context.complete(
            IoBuf::new(),
            IoBuf::new(),
            Some(Status::new(StatusCode::Canceled, "gRPC streaming call canceled")),
        );
    }
}

impl GrpcClientSendStream {
    pub(crate) fn max_encoding_message_size(&self) -> usize {
        self.max_encoding_message_size
    }

    fn poll_open(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Status>> {
        if self.h2.is_some() {
            return Poll::Ready(Ok(()));
        }
        match self.call.poll_send(context) {
            Poll::Ready(Ok(send)) => {
                self.h2 = Some(send);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(status)) => Poll::Ready(Err(status)),
            Poll::Pending => Poll::Pending,
        }
    }

    pub(crate) fn poll_send(
        &mut self,
        context: &mut Context<'_>,
        payload: &mut Option<IoBuf>,
    ) -> Poll<Result<(), Status>> {
        if self.finished {
            return Poll::Ready(Err(Status::new(
                StatusCode::FailedPrecondition,
                "gRPC request stream is already finished",
            )));
        }
        match self.poll_open(context) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(status)) => return Poll::Ready(Err(status)),
            Poll::Pending => return Poll::Pending,
        }
        match self.h2.as_mut().unwrap().poll_send_data(context, payload, false) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(error)) => Poll::Ready(Err(send_stream_status(error))),
            Poll::Pending => Poll::Pending,
        }
    }

    /// Waits until the H2 stream is established.
    pub(crate) async fn open(&mut self) -> Result<(), Status> {
        std::future::poll_fn(|context| self.poll_open(context)).await
    }

    /// Queues one message without waking the connection owner. Fails with
    /// `ResourceExhausted` when the queue is full; flush and retry.
    pub(crate) fn push(&mut self, payload: IoBuf) -> Result<(), Status> {
        if self.finished {
            return Err(Status::new(
                StatusCode::FailedPrecondition,
                "gRPC request stream is already finished",
            ));
        }
        self.h2
            .as_mut()
            .expect("request stream is opened before it is handed out")
            .push_data(payload, false)
            .map_err(send_stream_status)
    }

    pub(crate) fn poll_flush(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Status>> {
        match self.poll_open(context) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(status)) => return Poll::Ready(Err(status)),
            Poll::Pending => return Poll::Pending,
        }
        match self.h2.as_mut().unwrap().poll_flush(context) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(error)) => Poll::Ready(Err(send_stream_status(error))),
            Poll::Pending => Poll::Pending,
        }
    }

    pub(crate) fn poll_finish(
        &mut self,
        context: &mut Context<'_>,
        payload: &mut Option<IoBuf>,
    ) -> Poll<Result<(), Status>> {
        if self.finished {
            return Poll::Ready(Ok(()));
        }
        match self.poll_open(context) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(status)) => return Poll::Ready(Err(status)),
            Poll::Pending => return Poll::Pending,
        }
        match self.h2.as_mut().unwrap().poll_send_data(context, payload, true) {
            Poll::Ready(Ok(())) => {
                self.finished = true;
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(error)) => Poll::Ready(Err(send_stream_status(error))),
            Poll::Pending => Poll::Pending,
        }
    }

    pub(crate) fn cancel(&self) {
        self.call.cancel();
    }
}

impl Drop for GrpcClientSendStream {
    fn drop(&mut self) {
        if !self.finished && self.call.context.is_active() {
            self.call.cancel();
        }
    }
}

impl GrpcClientRecvStream {
    fn poll_open(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Status>> {
        if self.h2.is_some() {
            return Poll::Ready(Ok(()));
        }
        match self.call.poll_recv(context) {
            Poll::Ready(Ok(recv)) => {
                self.h2 = Some(recv);
                Poll::Ready(Ok(()))
            }
            Poll::Ready(Err(status)) => Poll::Ready(Err(status)),
            Poll::Pending => Poll::Pending,
        }
    }

    pub(crate) fn poll_response_headers(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<crate::MetadataMap, Status>> {
        match self.poll_open(context) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(status)) => return Poll::Ready(Err(status)),
            Poll::Pending => return Poll::Pending,
        }
        match std::pin::pin!(self.h2.as_mut().unwrap().recv()).poll(context) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(recv_status(error))),
            Poll::Ready(Ok(None)) => Poll::Ready(Err(Status::new(
                StatusCode::Unknown,
                "gRPC response ended before initial metadata",
            ))),
            Poll::Ready(Ok(Some(ReceivedEvent::Data(_)))) => Poll::Ready(Err(Status::new(
                StatusCode::Internal,
                "gRPC DATA arrived before response headers",
            ))),
            Poll::Ready(Ok(Some(ReceivedEvent::Headers { headers, end_stream, trailers }))) => {
                if trailers {
                    return Poll::Ready(Err(Status::new(
                        StatusCode::Internal,
                        "gRPC response started with trailers",
                    )));
                }
                if headers.pseudo.status != Some(200) {
                    return Poll::Ready(Err(Status::new(
                        StatusCode::Unavailable,
                        format!("gRPC HTTP status {:?}", headers.pseudo.status),
                    )));
                }
                validate_grpc_content_type(&headers)?;
                if end_stream {
                    let status = grpc_status_from_headers(&headers)?.ok_or_else(|| {
                        Status::new(StatusCode::Unknown, "gRPC response ended without grpc-status")
                    })?;
                    self.response_headers_seen = true;
                    self.trailers = Some(status.metadata().clone());
                    self.terminal = true;
                    self.credits.clear();
                    if status.code() == StatusCode::Ok {
                        self.call.complete_ok();
                        return Poll::Ready(Ok(crate::MetadataMap::new()));
                    }
                    self.call.fail(status.clone());
                    return Poll::Ready(Err(status));
                }
                self.response_headers_seen = true;
                Poll::Ready(metadata_from_headers(&headers))
            }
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
        if !self.response_headers_seen {
            return Poll::Ready(Err(Status::new(
                StatusCode::Internal,
                "gRPC response metadata has not been consumed",
            )));
        }
        loop {
            match std::pin::pin!(self.h2.as_mut().unwrap().recv()).poll(context) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(recv_status(error))),
                Poll::Ready(Ok(None)) => {
                    return Poll::Ready(Err(Status::new(
                        StatusCode::Unknown,
                        "gRPC response ended without grpc-status",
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
                    // Once the bounded decoder owns the bytes, retaining H2
                    // credit until a whole gRPC message arrives would
                    // deadlock responses larger than the initial H2 window.
                    self.release_credits_when_empty = true;
                    self.release_credits_if_possible();
                    if end_stream {
                        return Poll::Ready(Err(Status::new(
                            StatusCode::Unknown,
                            "gRPC response DATA ended without grpc-status",
                        )));
                    }
                    if let Some(message) = self.messages.pop_front() {
                        self.release_credits_if_possible();
                        return Poll::Ready(Ok(Some(message)));
                    }
                }
                Poll::Ready(Ok(Some(ReceivedEvent::Headers { headers, end_stream, trailers }))) => {
                    if !trailers || !end_stream {
                        return Poll::Ready(Err(Status::new(
                            StatusCode::Internal,
                            "invalid gRPC response trailers",
                        )));
                    }
                    self.decoder.finish()?;
                    let status = grpc_status_from_headers(&headers)?.ok_or_else(|| {
                        Status::new(StatusCode::Unknown, "gRPC response missing grpc-status")
                    })?;
                    self.trailers = Some(metadata_from_headers(&headers)?);
                    self.terminal = true;
                    self.credits.clear();
                    if status.code() == StatusCode::Ok {
                        self.call.complete_ok();
                        return Poll::Ready(Ok(None));
                    }
                    self.call.fail(status.clone());
                    return Poll::Ready(Err(status));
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

    pub(crate) fn trailers(&self) -> Option<&crate::MetadataMap> {
        self.trailers.as_ref()
    }

    pub(crate) fn cancel(&self) {
        self.call.cancel();
    }
}

impl Drop for GrpcClientRecvStream {
    fn drop(&mut self) {
        if !self.terminal && self.call.context.is_active() {
            self.call.cancel();
        }
    }
}

fn open_status(error: OpenStreamError) -> Status {
    match error {
        OpenStreamError::Busy => {
            Status::new(StatusCode::ResourceExhausted, "gRPC connection open queue is full")
        }
        OpenStreamError::ConnectionClosed | OpenStreamError::ConnectionDraining => {
            Status::new(StatusCode::Unavailable, "gRPC connection is unavailable")
        }
    }
}

impl GrpcUnaryState {
    fn new(max_message_size: usize) -> Self {
        Self {
            #[cfg(feature = "profile")]
            published_at: TIMELINE.now(),
            decoder: MessageStreamDecoder::new(max_message_size, MessageDirection::Response),
            response_headers_seen: false,
            response: None,
            metadata: crate::MetadataMap::new(),
            trailers: crate::MetadataMap::new(),
            deferred: None,
        }
    }

    fn receive(
        &mut self,
        event: ReceivedEvent,
        end_stream: bool,
    ) -> Result<Option<GrpcUnaryOutput>, Status> {
        let status = match event {
            ReceivedEvent::Headers { headers, trailers, .. } => {
                if !trailers {
                    if headers.pseudo.status != Some(200) {
                        return Err(Status::new(
                            StatusCode::Unavailable,
                            format!("gRPC HTTP status {:?}", headers.pseudo.status),
                        ));
                    }
                    validate_grpc_content_type(&headers)?;
                    self.response_headers_seen = true;
                    self.metadata = metadata_from_headers(&headers)?;
                }
                if trailers || end_stream {
                    let mut status = grpc_status_from_headers(&headers)?;
                    self.trailers = match status.as_mut() {
                        Some(status) if status.code() == StatusCode::Ok => {
                            std::mem::take(status.metadata_mut())
                        }
                        Some(_) => crate::MetadataMap::new(),
                        None => metadata_from_headers(&headers)?,
                    };
                    status
                } else {
                    None
                }
            }
            ReceivedEvent::Data(data) => {
                if !self.response_headers_seen {
                    return Err(Status::new(
                        StatusCode::Internal,
                        "gRPC DATA arrived before response headers",
                    ));
                }
                let (payload, _) = data.into_parts();
                self.push_payload(payload, end_stream)?;
                None
            }
        };
        if !end_stream {
            return Ok(None);
        }
        let status = status
            .ok_or_else(|| Status::new(StatusCode::Unknown, "gRPC response missing grpc-status"))?;
        if status.code() != StatusCode::Ok {
            return Err(status);
        }
        self.finish_success().map(Some)
    }

    fn decode_before_error(&mut self, status: Status) -> Status {
        let Some(mut deferred) = self.deferred.take() else { return status };
        deferred.decode(&mut self.metadata, &mut self.trailers).err().unwrap_or(status)
    }

    fn finish_success(&mut self) -> Result<GrpcUnaryOutput, Status> {
        self.decoder.finish()?;
        Ok(GrpcUnaryOutput {
            payload: self.response.take().unwrap_or_default(),
            metadata: std::mem::take(&mut self.metadata),
            trailers: std::mem::take(&mut self.trailers),
            deferred: self.deferred.take(),
        })
    }

    fn push_payload(&mut self, payload: IoBuf, end_stream: bool) -> Result<(), Status> {
        let response = &mut self.response;
        self.decoder.push_each(payload, end_stream, |message| {
            if response.replace(message).is_some() {
                return Err(Status::new(
                    StatusCode::Internal,
                    "gRPC unary response contains more than one message",
                ));
            }
            Ok(())
        })
    }
}

async fn connect(
    remote: SocketAddr,
    connect_timeout: Option<std::time::Duration>,
) -> Result<TcpStream, Status> {
    let connecting = TcpStream::connect(remote);
    let stream = match connect_timeout {
        Some(timeout) => tokio::time::timeout(timeout, connecting)
            .await
            .map_err(|_| Status::new(StatusCode::DeadlineExceeded, "connect timeout"))?,
        None => connecting.await,
    }
    .map_err(|error| Status::new(StatusCode::Unavailable, error.to_string()))?;
    stream
        .set_nodelay(true)
        .map_err(|error| Status::new(StatusCode::Unavailable, error.to_string()))?;
    Ok(stream)
}

fn resource_id(raw: u64) -> ResourceId<GrpcUnaryExchange> {
    ResourceId::from_parts(raw as u32, (raw >> 32) as u32)
}

fn resource_id_for<T>(raw: u64) -> ResourceId<T> {
    ResourceId::from_parts(raw as u32, (raw >> 32) as u32)
}

fn send_stream_status(error: SendStreamError) -> Status {
    match error {
        SendStreamError::Closed(_) => {
            Status::new(StatusCode::Unavailable, "gRPC request stream is closed")
        }
        SendStreamError::HeadersRequired(_) => {
            Status::new(StatusCode::Internal, "gRPC request headers were not sent")
        }
        SendStreamError::Full(_) => {
            Status::new(StatusCode::ResourceExhausted, "gRPC request stream queue is full")
        }
    }
}

fn h2_connection_id(raw: u64) -> ResourceId<H2Connection> {
    ResourceId::from_parts(raw as u32, (raw >> 32) as u32)
}

fn reverse_published_stack_until(raw_head: u64, stop_id: u64) -> Resource<GrpcUnaryExchange> {
    debug_assert_ne!(raw_head, NULL_ID);
    debug_assert_ne!(raw_head, UNCONNECTED_ID);
    let mut current =
        unsafe { GrpcUnaryExchange::resource_pool().reclaim_owned_id(resource_id(raw_head)) };
    let mut reversed: Option<Resource<GrpcUnaryExchange>> = None;
    loop {
        let next_raw = current.take_connected_next_raw();
        if next_raw == stop_id {
            if let Some(previous) = reversed.take() {
                current.set_next(previous);
            } else {
                current.set_next_none();
            }
            return current;
        }
        if let Some(previous) = reversed.take() {
            current.set_next(previous);
        } else {
            current.set_next_none();
        }
        reversed = Some(current);
        if next_raw == NULL_ID {
            return reversed.expect("published stack must contain at least one exchange");
        }
        current =
            unsafe { GrpcUnaryExchange::resource_pool().reclaim_owned_id(resource_id(next_raw)) };
    }
}

struct RequestHeaderPrefix {
    remote: SocketAddr,
    method: &'static MethodDescriptor,
    encoded: Rc<HeaderPrefix>,
}

thread_local! {
    static LAST_REQUEST_PREFIX: RefCell<Option<RequestHeaderPrefix>> = const { RefCell::new(None) };
}

fn request_header_prefix(
    remote: SocketAddr,
    method: &'static MethodDescriptor,
) -> Result<Rc<HeaderPrefix>, Status> {
    LAST_REQUEST_PREFIX.with(|cached| {
        let mut cached = cached.borrow_mut();
        if let Some(prefix) = cached.as_ref()
            && prefix.remote == remote
            && std::ptr::eq(prefix.method, method)
        {
            return Ok(prefix.encoded.clone());
        }
        let _time = TIMELINE.scope(Step::WriteHpack);
        let encoded = Rc::new(
            HpackEncoder::encode_prefix(&grpc_request_base(remote, method))
                .map_err(|error| Status::internal(error.to_string()))?,
        );
        *cached = Some(RequestHeaderPrefix { remote, method, encoded: encoded.clone() });
        Ok(encoded)
    })
}

pub(crate) fn prepare_unary(
    remote: SocketAddr,
    method: &'static MethodDescriptor,
    options: &RequestOptions,
    request: &impl Encode,
    config: GrpcOptions,
) -> Result<H2UnaryRequest, Status> {
    let prepare_time = TIMELINE.scope(Step::WriteGrpcPrepare);
    let prefix = request_header_prefix(remote, method)?;

    let size = request.encoded_len();
    let encode = |builder: &mut IoBufBuilder| {
        let _time = TIMELINE.scope(Step::WriteProtobufEncode);
        let stage_start = options.sample.start();
        super::framing::encode_prefix(
            builder,
            size,
            config.max_encoding_message_size,
            MessageDirection::Request,
        )?;
        request.encode_to_with_len(builder, size)?;
        options.sample.record_elapsed(ProfileStage::ClientPayloadEncode, stage_start);
        Ok::<_, Status>(())
    };

    drop(prepare_time);
    let fixed = options.deadline.is_none() && options.metadata.is_empty();
    let data_len = size.saturating_add(super::framing::MESSAGE_PREFIX_LEN);
    if fixed && let Some(packed) = PackedUnary::encode(&prefix.bytes, data_len, None, encode) {
        return packed.map(H2UnaryRequest::Packed);
    }

    let mut payload = IoBufBuilder::new();
    encode(&mut payload)?;
    let _prepare_time = TIMELINE.scope(Step::WriteGrpcPrepare);
    let headers = if fixed {
        super::copy_header_bytes(&prefix.bytes)
    } else {
        encode_request_suffix(&prefix, options)?
    };
    Ok(H2UnaryRequest::Parts { headers, body: payload.finish() })
}

fn encode_request_headers(
    prefix: &HeaderPrefix,
    options: &RequestOptions,
) -> Result<IoBuf, Status> {
    if options.deadline.is_none() && options.metadata.is_empty() {
        return Ok(super::copy_header_bytes(&prefix.bytes));
    }
    encode_request_suffix(prefix, options)
}

fn encode_request_suffix(prefix: &HeaderPrefix, options: &RequestOptions) -> Result<IoBuf, Status> {
    let _time = TIMELINE.scope(Step::WriteHpack);
    let mut suffix = HeaderBlock::new();
    append_request_fields(&mut suffix, options)?;
    HpackEncoder::encode_suffix(prefix, &suffix)
        .map_err(|error| Status::internal(error.to_string()))
}

fn grpc_request_base(remote: SocketAddr, method: &MethodDescriptor) -> HeaderBlock {
    let mut headers = HeaderBlock::new();
    headers.pseudo.method = Some(Bytes::from_static(b"POST"));
    headers.pseudo.scheme = Some(Bytes::from_static(b"http"));
    headers.pseudo.authority = Some(Bytes::from(remote.to_string()));
    headers.pseudo.path =
        Some(Bytes::from(format!("/{}/{}", method.service.trim_start_matches('/'), method.method)));
    headers.push(HeaderField {
        name: Bytes::from_static(b"content-type"),
        value: Bytes::from_static(b"application/grpc"),
        indexing: HeaderIndexing::WithoutIndexing,
    });
    headers.push(HeaderField {
        name: Bytes::from_static(b"te"),
        value: Bytes::from_static(b"trailers"),
        indexing: HeaderIndexing::WithoutIndexing,
    });
    headers
}

fn append_request_fields(
    headers: &mut HeaderBlock,
    options: &RequestOptions,
) -> Result<(), Status> {
    if let Some(deadline) = options.deadline {
        headers.push(HeaderField {
            name: Bytes::from_static(b"grpc-timeout"),
            value: grpc_timeout_value(deadline),
            indexing: HeaderIndexing::NeverIndexed,
        });
    }
    append_metadata(headers, &options.metadata)
}

fn grpc_timeout_value(deadline: Instant) -> Bytes {
    const MAX_VALUE: u128 = 99_999_999;
    const UNITS: [(u128, u8); 6] = [
        (1, b'n'),
        (1_000, b'u'),
        (1_000_000, b'm'),
        (1_000_000_000, b'S'),
        (60_000_000_000, b'M'),
        (3_600_000_000_000, b'H'),
    ];
    let nanos = deadline
        .checked_duration_since(Instant::now())
        .map_or(1, |duration| duration.as_nanos().max(1));
    for (scale, suffix) in UNITS {
        let value = (nanos + scale - 1) / scale;
        if value <= MAX_VALUE {
            let mut value = value as u32;
            let mut wire = [0; 9];
            wire[8] = suffix;
            let mut start = 8;
            loop {
                start -= 1;
                wire[start] = b'0' + (value % 10) as u8;
                value /= 10;
                if value == 0 {
                    return Bytes::copy_from_slice(&wire[start..]);
                }
            }
        }
    }
    Bytes::from_static(b"99999999H")
}

fn grpc_status_from_headers(headers: &HeaderBlock) -> Result<Option<Status>, Status> {
    let (mut status, mut message, mut details) = (None, None, None);
    for field in headers.fields() {
        let value = Some(field.value.as_ref());
        match field.name.as_ref() {
            b"grpc-status" if status.is_none() => status = value,
            b"grpc-message" if message.is_none() => message = value,
            b"grpc-status-details-bin" if details.is_none() => details = value,
            _ => {}
        }
    }
    let Some(value) = status else { return Ok(None) };
    let code = if value == b"0" {
        StatusCode::Ok
    } else {
        let code = std::str::from_utf8(value)
            .map_err(|_| Status::new(StatusCode::Internal, "grpc-status is not ASCII"))?
            .parse::<i32>()
            .map_err(|_| Status::new(StatusCode::Internal, "grpc-status is not numeric"))?;
        StatusCode::from_i32(code)
            .ok_or_else(|| Status::new(StatusCode::Internal, "unknown gRPC status code"))?
    };
    let mut status = if let Some(message) = message {
        Status::new(code, decode_grpc_message(message)?)
    } else {
        Status::new(code, "")
    };
    status =
        status.with_details(details.map(decode_status_details).transpose()?.unwrap_or_default());
    *status.metadata_mut() = metadata_from_headers(headers)?;
    Ok(Some(status))
}

fn validate_grpc_content_type(headers: &HeaderBlock) -> Result<(), Status> {
    if header_value(headers, b"content-type")
        .is_some_and(|value| value.starts_with(b"application/grpc"))
    {
        Ok(())
    } else {
        Err(Status::new(StatusCode::Internal, "invalid gRPC response content-type"))
    }
}

fn header_value<'a>(headers: &'a HeaderBlock, name: &[u8]) -> Option<&'a [u8]> {
    headers.fields().find(|field| field.name.as_ref() == name).map(|field| field.value.as_ref())
}

fn recv_status(error: RecvStreamError) -> Status {
    match error {
        RecvStreamError::CompressionError => {
            Status::new(StatusCode::Internal, "HTTP/2 header compression error")
        }

        RecvStreamError::ConnectionClosed => {
            Status::new(StatusCode::Unavailable, "gRPC connection closed")
        }
        RecvStreamError::ResourceExhausted => {
            Status::new(StatusCode::ResourceExhausted, "HTTP/2 connection resources exhausted")
        }
        RecvStreamError::ProtocolError => {
            Status::new(StatusCode::Internal, "invalid HTTP/2 response")
        }
        RecvStreamError::Reset(code) => status_from_h2_reset(code),
        RecvStreamError::UnprocessedByPeer(code) => Status::new(
            StatusCode::Unavailable,
            format!("gRPC stream was not processed before GOAWAY: {code}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::foundation::cow_hash_map::DEFAULT_BUCKETS;

    pub(super) fn test_exchange() -> Resource<GrpcUnaryExchange> {
        let context = CallContext::resource_pool()
            .acquire_with_init(|| CallContext::new(None, false))
            .unwrap();
        GrpcUnaryExchange::resource_pool()
            .acquire_with_init(|| GrpcUnaryExchange {
                next: AtomicU64::new(UNCONNECTED_ID),
                #[cfg(feature = "profile")]
                submitted_at: TIMELINE.now(),
                context: UnsafeCell::new(Some(context)),
                cancel: OnceLock::new(),
                state: UnsafeCell::new(GrpcExchangeState::Unary(GrpcUnaryState::new(1024))),
            })
            .unwrap()
    }

    #[test]
    fn packed_completion_releases_the_exchange_with_or_without_a_waiter() {
        use std::task::{Context, Poll, Waker};

        use crate::transport::inflight::CallToken;

        for waiting in [false, true] {
            let exchange = test_exchange();
            let exchange_id = exchange.id();
            let context_id = exchange.context().id();
            let token = waiting.then(|| CallToken::new(exchange.context().clone()));
            let mut cx = Context::from_waker(Waker::noop());
            if let Some(token) = &token {
                assert!(token.poll(&mut cx).is_pending());
            }

            let receiver = UnaryReceiver(exchange);
            assert!(receiver.receive_packed_success(IoBuf::new(), None).0);
            if let Some(token) = token {
                assert!(GrpcUnaryExchange::resource_pool().get(exchange_id).is_some());
                let Poll::Ready(output) = token.poll(&mut cx) else {
                    panic!("packed response must be ready");
                };
                drop(output);
            }
            assert!(GrpcUnaryExchange::resource_pool().get(exchange_id).is_none());
            assert!(CallContext::resource_pool().get(context_id).is_none());
        }
    }

    #[test]
    fn deferred_response_headers_resolve_for_waiting_and_unpolled_calls() {
        use std::task::Waker;

        use crate::protocol::http2::hpack::{HpackConfig, HpackDecoder};
        use crate::transport::inflight::CallToken;

        for waiting in [false, true] {
            let exchange = test_exchange();
            let token = CallToken::new(exchange.context().clone());
            let mut receiver = UnaryReceiver(exchange);
            let mut cx = Context::from_waker(Waker::noop());
            if waiting {
                assert!(token.poll(&mut cx).is_pending());
            }
            let mut decoder = HpackDecoder::new(HpackConfig::default());
            let mut early = HeaderBlock::new();
            early.pseudo.status = Some(200);
            for (name, value) in [
                (b"content-type".as_slice(), b"application/grpc".as_slice()),
                (b"test-md", b"initial"),
            ] {
                early.push(HeaderField {
                    name: Bytes::from_static(name),
                    value: Bytes::from_static(value),
                    indexing: HeaderIndexing::WithoutIndexing,
                });
            }
            let mut terminal = HeaderBlock::new();
            for (name, value) in
                [(b"grpc-status".as_slice(), b"0".as_slice()), (b"test-md", b"terminal")]
            {
                terminal.push(HeaderField {
                    name: Bytes::from_static(name),
                    value: Bytes::from_static(value),
                    indexing: HeaderIndexing::WithoutIndexing,
                });
            }
            let mut encoder = HpackEncoder::new(HpackConfig::default());
            for (headers, trailers) in [(early, false), (terminal, true)] {
                let wire = encoder.encode(&headers).unwrap();
                let inspected = decoder.inspect(&wire).unwrap().unwrap();
                assert!(UnaryReceiver::can_defer_headers(&inspected.early, trailers));
                let deferred = decoder.try_defer(wire, inspected).unwrap();
                receiver.receive_deferred(deferred, trailers, ResourceId::from_parts(0, 0));
            }

            let Poll::Ready(mut response) = token.poll(&mut cx) else {
                panic!("response must be ready");
            };
            assert_eq!(response.metadata.get("test-md").is_none(), waiting);
            response.decode_response_headers();
            assert!(response.status.is_none());
            assert_eq!(response.metadata.get("test-md"), Some(b"initial".as_slice()));
            assert_eq!(response.trailers.get("test-md"), Some(b"terminal".as_slice()));
        }
    }

    #[tokio::test]
    async fn malformed_deferred_response_headers_close_the_client_connection() {
        use std::future::poll_fn;

        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        #[derive(Clone, Copy)]
        enum Observe {
            Await,
            Detach,
            DropReady,
        }

        fn frame(wire: &mut Vec<u8>, kind: u8, flags: u8, id: u32, payload: &[u8]) {
            wire.extend_from_slice(&(payload.len() as u32).to_be_bytes()[1..]);
            wire.extend_from_slice(&[kind, flags]);
            wire.extend_from_slice(&id.to_be_bytes());
            wire.extend_from_slice(payload);
        }

        #[derive(Clone, PartialEq, prost::Message)]
        struct Empty {}

        static METHOD: MethodDescriptor = MethodDescriptor::new(
            "test.DeferredHeaders",
            "Unary",
            crate::MethodKind::Unary,
            crate::descriptor::Idempotency::Unknown,
        );

        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for observe in [Observe::Await, Observe::Detach, Observe::DropReady] {
                let (processed, await_processed) = oneshot::channel();
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let peer = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let preface = crate::protocol::http2::CLIENT_PREFACE;
                    let mut incoming = vec![0; preface.len()];
                    socket.read_exact(&mut incoming).await.unwrap();
                    assert_eq!(incoming.as_slice(), preface);
                    let mut wire = Vec::new();
                    frame(&mut wire, 4, 0, 0, &[]);
                    socket.write_all(&wire).await.unwrap();
                    let stream_id = loop {
                        let mut h = [0; 9];
                        socket.read_exact(&mut h).await.unwrap();
                        let length = u32::from_be_bytes([0, h[0], h[1], h[2]]) as usize;
                        incoming.resize(length, 0);
                        socket.read_exact(&mut incoming).await.unwrap();
                        if h[3] == 0 && h[4] & 1 != 0 {
                            break u32::from_be_bytes(h[5..].try_into().unwrap());
                        }
                    };
                    wire.clear();
                    let mut headers = vec![0x88, 0x0f, 0x10, 16];
                    headers.extend_from_slice(b"application/grpc");
                    // Structurally valid HPACK string containing Huffman EOS.
                    headers.extend_from_slice(&[0, 1, b'x', 0x84, 0xff, 0xff, 0xff, 0xff]);
                    frame(&mut wire, 1, 4, stream_id, &headers);
                    frame(&mut wire, 0, 0, stream_id, &[0; 5]);
                    frame(
                        &mut wire,
                        1,
                        5,
                        stream_id,
                        crate::protocol::grpc::server::ok_trailers_bytes(),
                    );
                    if matches!(observe, Observe::DropReady) {
                        frame(&mut wire, 6, 0, 0, b"sentinel");
                    }
                    socket.write_all(&wire).await.unwrap();
                    if matches!(observe, Observe::DropReady) {
                        loop {
                            let mut header = [0; 9];
                            socket.read_exact(&mut header).await.unwrap();
                            let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
                            incoming.resize(length as usize, 0);
                            socket.read_exact(&mut incoming).await.unwrap();
                            if header[3] == 6 && header[4] == 1 {
                                assert_eq!(incoming, b"sentinel");
                                break;
                            }
                        }
                        processed.send(()).unwrap();
                    }
                    let mut rest = Vec::new();
                    if let Err(error) = socket.read_to_end(&mut rest).await {
                        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
                    }
                });
                let channel = crate::RpcChannel::grpc(address).build().unwrap();
                let call = channel.call::<_, Empty>(&METHOD, crate::Request::new(Empty {})).start();
                match observe {
                    Observe::Detach => call.detach(),
                    Observe::Await => {
                        let error = call.await.err().expect("malformed HPACK must fail the RPC");
                        assert_eq!(error.remote_status().unwrap().code(), StatusCode::Internal);
                        assert!(error.to_string().contains("invalid HPACK Huffman string"));
                    }
                    Observe::DropReady => {
                        let mut call = call;
                        // Register a waiter, but never poll the ready result.
                        poll_fn(|cx| {
                            assert!(std::pin::Pin::new(&mut call).poll(cx).is_pending());
                            Poll::Ready(())
                        })
                        .await;
                        await_processed.await.unwrap();
                        drop(call);
                    }
                }
                peer.await.unwrap();
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn grpc_timeout_uses_a_bounded_rounding_up_wire_value() {
        assert_eq!(grpc_timeout_value(Instant::now() - std::time::Duration::from_secs(1)), "1n");
        let value = grpc_timeout_value(Instant::now() + std::time::Duration::from_secs(200));
        assert_eq!(value.last(), Some(&b'm'));
        assert!(value.len() <= 9);
        assert!(value[..value.len() - 1].iter().all(u8::is_ascii_digit));
    }

    #[test]
    fn published_exchange_stack_is_restored_to_fifo_order() {
        let first = test_exchange();
        first.set_next_none();
        let second = test_exchange();
        let second_id = second.id().as_u64();
        second.set_next_raw(first.id().as_u64());
        std::mem::forget(second);
        let third = test_exchange();
        let third_id = third.id().as_u64();
        third.set_next_raw(second_id);
        std::mem::forget(third);

        let second = reverse_published_stack_until(third_id, first.id().as_u64());
        assert_eq!(second.id().as_u64(), second_id);
        let third = second.take_next().expect("third exchange must follow second");
        assert_eq!(third.id().as_u64(), third_id);
        assert!(third.take_next().is_none());
    }

    #[test]
    fn recycler_preserves_active_connection_then_replaces_it_when_idle() {
        let key = ConnectionKey {
            remote: "127.0.0.1:61235".parse().unwrap(),
            endpoint_id: 0,
            tag: 0,
            slot: 0,
            connect_timeout: None,
        };
        let (connection, activity) = connection_for(key, false, Http2Options::default()).unwrap();
        let original_id = connection.id();

        for bucket in 0..DEFAULT_BUCKETS {
            recycle_idle_bucket(bucket, u64::MAX);
        }
        let (same_connection, second_activity) =
            connection_for(key, false, Http2Options::default()).unwrap();
        assert_eq!(same_connection.id(), original_id);

        drop(second_activity);
        drop(activity);
        for bucket in 0..DEFAULT_BUCKETS {
            recycle_idle_bucket(bucket, u64::MAX);
        }
        let (replacement, replacement_activity) =
            connection_for(key, false, Http2Options::default()).unwrap();
        assert_ne!(replacement.id(), original_id);

        drop(replacement_activity);
        close_cached(&key);
    }

    #[test]
    fn short_connections_do_not_allocate_recycler_state() {
        let key = ConnectionKey {
            remote: "127.0.0.1:61236".parse().unwrap(),
            endpoint_id: 0,
            tag: 0,
            slot: 0,
            connect_timeout: None,
        };
        let (connection, activity) = connection_for(key, true, Http2Options::default()).unwrap();
        assert!(activity.is_none());
        assert!(connection.activity.is_none());
    }
}
