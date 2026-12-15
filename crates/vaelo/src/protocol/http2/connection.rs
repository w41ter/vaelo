// SPDX-License-Identifier: Apache-2.0

//! HTTP/2 connection and first-class stream primitives.
//!
//! Receive state belongs to one reader. Send state is advanced by one writer
//! at a time by the connection driver.
//! Producers publish immutable commands; receive metadata is published before
//! the corresponding request or response is delivered.

use std::cell::UnsafeCell;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};

use bytes::{Buf, BufMut};
use crossbeam_queue::{ArrayQueue, SegQueue};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

mod reader;
pub(crate) use reader::{H2ReadEvent, H2Reader};

use super::frame::{self, FrameFlags, FrameHeader, FrameKind, StreamId};
use super::hpack::{HeaderBlock, HpackConfig, HpackDecoder, HpackEncoder};
use super::settings::Settings;
use super::{CLIENT_PREFACE, ErrorCode, Frame};
use crate::runtime::profile::h2::{self as timing, Scope, Step};
use crate::runtime::profile::{self, ProfileEvent};
use crate::transport::tcp::TcpSocket;
use crate::{IoBuf, IoBufBuilder, Resource, ResourceId, StaticResource, Transport, UninitResource};

const NULL_ID: u64 = u64::MAX;

const CONNECTION_OPEN: u8 = 1;
const CONNECTION_DRAINING: u8 = 2;
const CONNECTION_CLOSED: u8 = 3;
const STREAM_SEND_CLOSED: u8 = 1 << 0;
const STREAM_LOCAL_CLOSED: u8 = 1 << 1;
const STREAM_REMOTE_CLOSED: u8 = 1 << 2;
const STREAM_FAILED: u8 = 1 << 3;
const STREAM_WIRE_OPEN: u8 = 1 << 4;
const STREAM_DIRECT_SEND_PENDING: u8 = 1 << 5;
const SEND_ENDPOINT_DROPPED: u8 = 1 << 0;
const RECV_ENDPOINT_DROPPED: u8 = 1 << 1;

const OUTBOUND_ITEMS: usize = 32;
const INBOUND_HEADER_ITEMS: usize = 4;
const ACCEPTED_STREAMS: usize = 1024;
// Bound buffered wire bytes so a connection yields without command/stream
// quotas.
const WRITE_BYTES: usize = 256 * 1024;
// Use the Linux syscall limit rather than splitting a send at 64 iovecs.
#[cfg(target_os = "linux")]
const WRITEV_SLICES: usize = 1024;
#[cfg(not(target_os = "linux"))]
const WRITEV_SLICES: usize = 64;
const READV_SLICES: usize = 16;
const INITIAL_WINDOW_SIZE: i64 = 65_535;
const MAX_WINDOW_SIZE: i64 = 0x7fff_ffff;
const LOCAL_STREAM_RECV_WINDOW: usize = 1024 * 1024;
const LOCAL_CONNECTION_RECV_WINDOW: usize = 16 * 1024 * 1024;
const STREAM_WINDOW_UPDATE_THRESHOLD: usize = LOCAL_STREAM_RECV_WINDOW / 2;
const CONNECTION_WINDOW_UPDATE_THRESHOLD: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectionRole {
    Client,
    Server,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct H2ServerLimits {
    pub max_header_size: usize,
    pub max_body_size: usize,
    pub max_concurrent_streams: Option<u32>,
}

/// A physical HTTP/2 connection bound to exactly one TCP socket generation.
///
/// `writer` is protected by `writer_owned`. Receive state lives in H2Reader.
/// The existing driver advances sends. Setup and shutdown may acquire the
/// writer locally; no send-state borrow is held across an await.
#[derive(StaticResource)]
pub(crate) struct H2Connection {
    id: AtomicU64,
    role: ConnectionRole,
    state: AtomicU8,
    writer_owned: AtomicBool,
    notified: AtomicBool,
    write_waiting: AtomicBool,
    driver_notify: Notify,
    commands: SegQueue<ConnectionCommand>,
    accepted_streams: ArrayQueue<AcceptedStream>,
    ready_credits: SegQueue<Resource<H2StreamShared>>,
    recv_consumed: AtomicUsize,
    credit_notified: AtomicBool,
    socket: Resource<TcpSocket>,
    writer: UnsafeCell<H2WriterCore>,
    reader_commands: SegQueue<ReaderCommand>,
    reader_notify: Notify,
    accepted_notify: Notify,
}

// Every mutation of H2WriterCore is guarded by the writer CAS. Queues and
// stream publication state provide their own synchronization.
unsafe impl Send for H2Connection {}
unsafe impl Sync for H2Connection {}

struct H2WriterCore {
    role: ConnectionRole,
    next_local_stream_id: u32,
    next_wire_stream_id: u32,
    last_peer_stream_id: u32,
    // Highest locally initiated stream whose opening headers entered the wire
    // batch. Allocating/canceling a stream alone does not leave the idle state.
    last_local_stream_id: u32,
    streams: HashMap<StreamId, Resource<H2StreamShared>>,
    ready_streams: VecDeque<Resource<H2StreamShared>>,
    terminal_streams: VecDeque<StreamId>,
    pending_opens: VecDeque<PendingOpen>,
    control_frames: VecDeque<Frame>,
    write_bytes: usize,
    write_segments: VecDeque<WriteSegment>,
    peer_settings: Settings,
    hpack_encoder: HpackEncoder,
    peer_goaway_last_stream_id: Option<StreamId>,
    connection_send_window: i64,
}

enum StreamClose {
    EndpointsDropped(StreamId),
    Cancel(StreamId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WriteClass {
    Application,
    Control,
}

struct WriteSegment {
    header: [u8; frame::FRAME_HEADER_LEN],
    header_len: u8,
    header_pos: u8,
    payload: IoBuf,
    class: WriteClass,
    terminal_stream: Option<u32>,
}

struct HeaderContinuation {
    stream_id: StreamId,
    block: IoBuf,
    end_stream: bool,
    discard: bool,
}

struct StreamSendState {
    send_window: i64,
    initial_send: Option<H2DirectSend>,
    pending_data: Option<PendingData>,
    pending_trailers: Option<SendHeaders>,
    flow_blocked: bool,
    remote_closed: bool,
    failed: bool,
}

struct PendingData {
    payload: IoBuf,
    end_stream: bool,
}

struct DataRemainder {
    pending: PendingData,
    flow_blocked: bool,
}

enum ConnectionCommand {
    OpenStream(PendingOpen),
    ReadBatch(Vec<WriterMeta>),
    SendComplete(Resource<H2StreamShared>, H2DirectSend),
    Ready(Resource<H2StreamShared>),
    CloseStream(StreamClose),
    Close,
}

enum WriterMeta {
    PeerOpen(Resource<H2StreamShared>),
    PeerEnd(StreamId),
    Incoming(Frame),
    Outgoing(Frame),
    Reset(StreamId, ErrorCode),
    Error(RecvStreamError),
}

enum ReaderCommand {
    Register(Resource<H2StreamShared>, Option<H2StreamDriver>),
    LocalOpened(u32),
    LocalEnd(StreamId),
    Retire(StreamId),
    Fail(StreamId, RecvStreamError),
    Close(RecvStreamError),
}

enum PendingOpen {
    #[cfg_attr(not(test), allow(dead_code))]
    Future(Arc<OpenCompletion>),
    Driven(H2StreamDriver),
    Handoff(H2StreamHandoff),
}

/// One-shot stream-open callback used by streaming RPCs. Unlike
/// `H2StreamDriver`, ownership of the complete stream is transferred to the
/// application and subsequent inbound events use the stream's bounded queue.
pub(crate) struct H2StreamHandoff {
    token: u64,
    active: fn(u64) -> bool,
    opened: fn(u64, H2Stream),
    rejected: fn(u64, OpenStreamError),
    release: fn(u64),
}

/// Type-erased application state driven directly by the HTTP/2 connection
/// reader after stream-open initialization. The token owns one reference;
/// `release` releases it exactly once when the stream or queued open is
/// destroyed.
///
/// Stream-open callbacks run once on the writer before handoff. Receive and
/// failure callbacks then run only on the reader. Callbacks never await.
pub(crate) struct H2StreamDriver {
    token: u64,
    active: fn(u64) -> bool,
    opened: fn(u64, H2StreamCancel) -> Option<H2DirectSend>,
    event: fn(u64, ReceivedEvent) -> H2StreamDisposition,
    rejected: fn(u64, OpenStreamError),
    failed: fn(u64, RecvStreamError),
    release: fn(u64),
}

/// The complete request side of an owner-driven unary stream. The H2 owner
/// consumes it directly, so unary calls do not allocate a streaming mailbox.
enum SendHeaders {
    Fields(HeaderBlock),
    Encoded(IoBuf),
}

impl SendHeaders {
    fn encode(self, encoder: &mut HpackEncoder) -> Result<IoBuf, super::H2Error> {
        match self {
            Self::Fields(headers) => encoder.encode(&headers),
            Self::Encoded(block) => Ok(encoder.prepend_updates(block)),
        }
    }
}

pub(crate) struct H2DirectSend {
    headers: SendHeaders,
    payload: Option<IoBuf>,
    trailers: Option<SendHeaders>,
}

impl H2DirectSend {
    #[cfg(test)]
    pub(crate) fn complete(headers: HeaderBlock, payload: IoBuf) -> Self {
        Self { headers: SendHeaders::Fields(headers), payload: Some(payload), trailers: None }
    }

    pub(crate) fn complete_encoded(headers: IoBuf, payload: IoBuf) -> Self {
        Self { headers: SendHeaders::Encoded(headers), payload: Some(payload), trailers: None }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum H2StreamDisposition {
    Continue,
    Complete,
    Cancel,
}

// Keeping headers inline avoids a heap allocation on every stream open.
#[allow(clippy::large_enum_variant)]
enum OutboundItem {
    Headers { headers: HeaderBlock, end_stream: bool },
    Data { payload: IoBuf, end_stream: bool },
}

pub(crate) struct ReceivedData {
    pub payload: IoBuf,
    pub end_stream: bool,
    _credit: FlowCredit,
}

impl ReceivedData {
    pub(crate) fn into_parts(self) -> (IoBuf, bool) {
        (self.payload, self.end_stream)
    }

    pub(crate) fn into_parts_with_credit(self) -> (IoBuf, bool, FlowCredit) {
        (self.payload, self.end_stream, self._credit)
    }
}

pub(crate) struct FlowCredit {
    connection: ResourceId<H2Connection>,
    stream: ResourceId<H2StreamShared>,
    bytes: usize,
}

// Keeping headers inline avoids a heap allocation on every received header
// block.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ReceivedEvent {
    Headers { headers: HeaderBlock, end_stream: bool, trailers: bool },
    Data(ReceivedData),
}

struct ReceivedHeader {
    headers: HeaderBlock,
    end_stream: bool,
}

#[derive(Default)]
struct InboundSlots {
    header: Option<ReceivedHeader>,
    data: Option<ReceivedData>,
    trailers: Option<ReceivedHeader>,
}

#[derive(StaticResource)]
struct H2StreamShared {
    id: StreamId,
    connection: ResourceId<H2Connection>,
    state: AtomicU8,
    dropped_endpoints: AtomicU8,
    headers_sent: AtomicBool,
    write_ready: AtomicBool,
    // `write_ready` says the stream has producer or writer-local work. Keep
    // queue membership separate so owner-side wakeups cannot publish the
    // same stream repeatedly before its first queue entry is consumed.
    ready_queued: AtomicBool,
    send_waiting: AtomicBool,
    send_waker: Mutex<Option<Waker>>,
    outbound: OnceLock<Box<ArrayQueue<OutboundItem>>>,
    inbound_slots: Mutex<InboundSlots>,
    inbound_headers: OnceLock<Box<ArrayQueue<ReceivedHeader>>>,
    recv_failure: Mutex<Option<RecvStreamError>>,
    cancellation: Mutex<Option<CancellationToken>>,
    recv_waker: Mutex<Option<Waker>>,
    recv_consumed: AtomicUsize,
    credit_ready: AtomicBool,
    send: UnsafeCell<StreamSendState>,
}

// `send` is accessed only while the parent writer CAS is held.
// Producers interact exclusively through atomics and concurrent queues.
unsafe impl Send for H2StreamShared {}
unsafe impl Sync for H2StreamShared {}

/// First-class HTTP/2 stream. Splitting it produces exactly one send half and
/// one receive half; neither half is cloneable.
pub(crate) struct H2Stream {
    shared: Resource<H2StreamShared>,
    connection: Resource<H2Connection>,
    split: bool,
}

/// A peer-initiated server stream together with the initial request headers.
///
/// Initial headers are decoded by the reader before publication so
/// the server can classify HTTP and gRPC synchronously.
pub(crate) struct AcceptedStream {
    pub(crate) stream: H2Stream,
    pub(crate) headers: HeaderBlock,
    pub(crate) end_stream: bool,
}

pub(crate) struct H2SendStream {
    shared: Resource<H2StreamShared>,
    connection: Resource<H2Connection>,
}

#[derive(Clone, Copy)]
pub(crate) struct H2StreamCancel {
    connection: ResourceId<H2Connection>,
    stream_id: StreamId,
}

pub(crate) struct H2RecvStream {
    shared: Resource<H2StreamShared>,
    // Keeps the parent connection alive for the lifetime of the receive half.
    _connection: Resource<H2Connection>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum OpenStreamError {
    ConnectionClosed,
    ConnectionDraining,
    Busy,
}

// Error values retain the unsent payload so future retrying callers do not
// clone it.
#[allow(dead_code)]
pub(crate) enum SendStreamError {
    Closed(IoBuf),
    HeadersRequired(IoBuf),
    Full(IoBuf),
}

// Errors return ownership so callers can retry without cloning a header block.
#[allow(clippy::large_enum_variant)]
#[allow(dead_code)]
pub(crate) enum SendHeadersError {
    Closed(HeaderBlock),
    AlreadySent(HeaderBlock),
    Full(HeaderBlock),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum SendBatchError {
    Closed,
    HeadersAlreadySent,
    Full,
    InvalidTrailers,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum RecvStreamError {
    ConnectionClosed,
    ResourceExhausted,
    ProtocolError,
    Reset(u32),
    UnprocessedByPeer(u32),
}

pub(crate) struct RecvEventFuture<'a> {
    stream: &'a mut H2RecvStream,
}

#[cfg_attr(not(test), allow(dead_code))]
struct OpenCompletion {
    result: Mutex<Option<Result<H2Stream, OpenStreamError>>>,
    waker: Mutex<Option<Waker>>,
    canceled: AtomicBool,
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct OpenStreamFuture {
    completion: Arc<OpenCompletion>,
}

impl H2StreamDriver {
    pub(crate) fn new(
        token: u64,
        active: fn(u64) -> bool,
        opened: fn(u64, H2StreamCancel) -> Option<H2DirectSend>,
        event: fn(u64, ReceivedEvent) -> H2StreamDisposition,
        rejected: fn(u64, OpenStreamError),
        failed: fn(u64, RecvStreamError),
        release: fn(u64),
    ) -> Self {
        Self { token, active, opened, event, rejected, failed, release }
    }

    fn is_active(&self) -> bool {
        (self.active)(self.token)
    }

    fn opened(&self, cancel: H2StreamCancel) -> Option<H2DirectSend> {
        (self.opened)(self.token, cancel)
    }

    fn event(&self, event: ReceivedEvent) -> H2StreamDisposition {
        (self.event)(self.token, event)
    }

    fn fail(&self, error: RecvStreamError) {
        (self.failed)(self.token, error);
    }

    pub(crate) fn reject(self, error: OpenStreamError) {
        (self.rejected)(self.token, error);
    }
}

impl H2StreamHandoff {
    pub(crate) fn new(
        token: u64,
        active: fn(u64) -> bool,
        opened: fn(u64, H2Stream),
        rejected: fn(u64, OpenStreamError),
        release: fn(u64),
    ) -> Self {
        Self { token, active, opened, rejected, release }
    }

    fn is_active(&self) -> bool {
        (self.active)(self.token)
    }

    fn opened(self, stream: H2Stream) {
        (self.opened)(self.token, stream);
    }

    pub(crate) fn reject(self, error: OpenStreamError) {
        (self.rejected)(self.token, error);
    }
}

impl Drop for H2StreamHandoff {
    fn drop(&mut self) {
        (self.release)(self.token);
    }
}

impl Drop for H2StreamDriver {
    fn drop(&mut self) {
        (self.release)(self.token);
    }
}

impl PendingOpen {
    fn is_active(&self) -> bool {
        match self {
            Self::Future(completion) => !completion.is_canceled(),
            Self::Driven(driver) => driver.is_active(),
            Self::Handoff(handoff) => handoff.is_active(),
        }
    }

    fn fail(self, error: OpenStreamError) {
        match self {
            Self::Future(completion) => completion.complete(Err(error)),
            Self::Driven(driver) => driver.reject(error),
            Self::Handoff(handoff) => handoff.reject(error),
        }
    }
}

enum DriveOutcome {
    Idle,
    More,
    WriteBlocked,
    Closed,
}

impl H2Connection {
    #[cfg(test)]
    pub(crate) fn new(role: ConnectionRole, socket: Resource<TcpSocket>) -> Resource<Self> {
        Self::try_new(role, socket).expect("test HTTP/2 connection allocation must succeed")
    }

    pub(crate) fn try_new(
        role: ConnectionRole,
        socket: Resource<TcpSocket>,
    ) -> Result<Resource<Self>, RecvStreamError> {
        let (connection, reader) = Self::with_input(role, socket, IoBuf::new(), None)?;
        Self::start_reader(reader);
        Ok(connection)
    }

    fn resource(&self) -> Option<Resource<Self>> {
        Self::resource_pool().get(h2_connection_id(self.id.load(Ordering::Acquire)))
    }

    fn resource_id(&self) -> ResourceId<Self> {
        h2_connection_id(self.id.load(Ordering::Acquire))
    }

    fn mark_work(&self) {
        self.notified.store(true, Ordering::Release);
    }

    // Producers wake the existing driver; they do not create writer tasks.
    fn wake_driver(&self) {
        self.driver_notify.notify_one();
    }

    fn notify_driver(&self) {
        self.mark_work();
        self.wake_driver();
    }

    /// The server session supplies the reader for this connection.
    pub(crate) fn new_server(
        socket: Resource<TcpSocket>,
        input: IoBuf,
        limits: H2ServerLimits,
    ) -> Result<(Resource<Self>, H2Reader), RecvStreamError> {
        Self::with_input(ConnectionRole::Server, socket, input, Some(limits))
    }

    fn with_input(
        role: ConnectionRole,
        socket: Resource<TcpSocket>,
        mut input: IoBuf,
        server_limits: Option<H2ServerLimits>,
    ) -> Result<(Resource<Self>, H2Reader), RecvStreamError> {
        let next_local_stream_id = match role {
            ConnectionRole::Client => 1,
            ConnectionRole::Server => 2,
        };
        if role == ConnectionRole::Server {
            if input.len() < CLIENT_PREFACE.len()
                || !input
                    .chunks()
                    .flatten()
                    .take(CLIENT_PREFACE.len())
                    .copied()
                    .eq(CLIENT_PREFACE.iter().copied())
            {
                return Err(RecvStreamError::ProtocolError);
            }
            input.consume(CLIENT_PREFACE.len());
        }
        let mut write_bytes = 0;
        let mut write_segments = VecDeque::new();
        if role == ConnectionRole::Client {
            let mut builder = IoBufBuilder::new();
            builder.put_slice(CLIENT_PREFACE);
            let payload = builder.finish();
            write_bytes = payload.len();
            write_segments.push_back(WriteSegment {
                header: [0; frame::FRAME_HEADER_LEN],
                header_len: 0,
                header_pos: 0,
                payload,
                class: WriteClass::Control,
                terminal_stream: None,
            });
        }
        let mut local_settings = Settings {
            initial_window_size: LOCAL_STREAM_RECV_WINDOW as u32,
            ..Settings::default()
        };
        let mut hpack_config = HpackConfig::default();
        if let Some(limits) = server_limits {
            local_settings.max_concurrent_streams = limits.max_concurrent_streams;
            local_settings.max_header_list_size =
                Some(limits.max_header_size.min(u32::MAX as usize) as u32);
            hpack_config.max_header_block_size = limits.max_header_size;
            hpack_config.max_header_list_size = limits.max_header_size;
        }
        let mut control_frames = VecDeque::new();
        // RFC 9113 permits SETTINGS_ENABLE_PUSH only from a client. We send
        // zero explicitly because PUSH_PROMISE is intentionally unsupported.
        control_frames.push_back(local_settings.frame(role == ConnectionRole::Client));
        control_frames.push_back(Self::window_update_frame(
            StreamId::CONNECTION,
            (LOCAL_CONNECTION_RECV_WINDOW - INITIAL_WINDOW_SIZE as usize) as u32,
        ));
        let connection = Self::resource_pool()
            .acquire_with_init(|| Self {
                id: AtomicU64::new(NULL_ID),
                role,
                state: AtomicU8::new(CONNECTION_OPEN),
                writer_owned: AtomicBool::new(false),
                notified: AtomicBool::new(true),
                write_waiting: AtomicBool::new(false),
                driver_notify: Notify::new(),
                commands: SegQueue::new(),
                accepted_streams: ArrayQueue::new(ACCEPTED_STREAMS),
                ready_credits: SegQueue::new(),
                recv_consumed: AtomicUsize::new(0),
                credit_notified: AtomicBool::new(false),
                socket,
                writer: UnsafeCell::new(H2WriterCore {
                    role,
                    next_local_stream_id,
                    next_wire_stream_id: next_local_stream_id,
                    last_peer_stream_id: 0,
                    last_local_stream_id: 0,
                    streams: HashMap::new(),
                    ready_streams: VecDeque::new(),
                    terminal_streams: VecDeque::new(),
                    pending_opens: VecDeque::new(),
                    control_frames,
                    write_bytes,
                    write_segments,
                    peer_settings: Settings::default(),
                    hpack_encoder: HpackEncoder::new(HpackConfig::default()),
                    peer_goaway_last_stream_id: None,
                    connection_send_window: INITIAL_WINDOW_SIZE,
                }),
                reader_commands: SegQueue::new(),
                reader_notify: Notify::new(),
                accepted_notify: Notify::new(),
            })
            .map_err(|_| RecvStreamError::ResourceExhausted)?;
        connection.id.store(connection.id().as_u64(), Ordering::Release);
        log::debug!(
            "HTTP/2 connection opened: socket={}, role={role:?}",
            connection.socket.id().as_u64()
        );
        Self::try_drive(connection.clone());
        let reader = H2Reader::new(connection.clone(), role, input, hpack_config, server_limits);
        Self::start_driver(connection.clone());
        Ok((connection, reader))
    }

    #[cfg(test)]
    pub(crate) fn try_accept_stream(&self) -> Option<AcceptedStream> {
        if self.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return None;
        }
        self.accepted_streams.pop()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn open_stream(&self) -> OpenStreamFuture {
        let completion = Arc::new(OpenCompletion {
            result: Mutex::new(None),
            waker: Mutex::new(None),
            canceled: AtomicBool::new(false),
        });
        match self.state.load(Ordering::Acquire) {
            CONNECTION_OPEN => {}
            CONNECTION_DRAINING => {
                completion.complete(Err(OpenStreamError::ConnectionDraining));
                return OpenStreamFuture { completion };
            }
            _ => {
                completion.complete(Err(OpenStreamError::ConnectionClosed));
                return OpenStreamFuture { completion };
            }
        }
        self.commands.push(ConnectionCommand::OpenStream(PendingOpen::Future(completion.clone())));
        self.mark_work();
        if let Some(connection) = self.resource() {
            Self::try_drive(connection);
        }
        OpenStreamFuture { completion }
    }

    /// Publishes a driven stream without a per-stream Future. The connection
    /// driver opens the stream and writes the prepared data after notification.
    pub(crate) fn publish_stream(
        &self,
        driver: H2StreamDriver,
    ) -> Result<(), (OpenStreamError, H2StreamDriver)> {
        match self.state.load(Ordering::Acquire) {
            CONNECTION_OPEN => {}
            CONNECTION_DRAINING => {
                return Err((OpenStreamError::ConnectionDraining, driver));
            }
            _ => return Err((OpenStreamError::ConnectionClosed, driver)),
        }
        self.commands.push(ConnectionCommand::OpenStream(PendingOpen::Driven(driver)));
        self.mark_work();
        Ok(())
    }

    pub(crate) fn publish_handoff(
        &self,
        handoff: H2StreamHandoff,
    ) -> Result<(), (OpenStreamError, H2StreamHandoff)> {
        match self.state.load(Ordering::Acquire) {
            CONNECTION_OPEN => {}
            CONNECTION_DRAINING => {
                return Err((OpenStreamError::ConnectionDraining, handoff));
            }
            _ => return Err((OpenStreamError::ConnectionClosed, handoff)),
        }
        self.commands.push(ConnectionCommand::OpenStream(PendingOpen::Handoff(handoff)));
        self.mark_work();
        Ok(())
    }

    pub(crate) fn drive_published(&self) {
        self.notify_driver();
    }

    pub(crate) fn is_accepting_streams(&self) -> bool {
        self.state.load(Ordering::Acquire) == CONNECTION_OPEN
    }

    pub(crate) fn close(&self) {
        if self.state.swap(CONNECTION_CLOSED, Ordering::AcqRel) == CONNECTION_CLOSED {
            return;
        }
        self.commands.push(ConnectionCommand::Close);
        self.notify_driver();
        self.reader_notify.notify_one();
        self.shutdown_socket();
        if let Some(connection) = self.resource() {
            Self::try_drive(connection);
        }
    }

    fn request_stream_close(connection: Resource<Self>, close: StreamClose) {
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return;
        }
        connection.commands.push(ConnectionCommand::CloseStream(close));
        connection.drive_published();
    }

    fn publish_ready(&self, stream: Resource<H2StreamShared>) {
        if stream.ready_queued.swap(true, Ordering::AcqRel) {
            return;
        }
        self.commands.push(ConnectionCommand::Ready(stream));
        self.drive_published();
    }

    fn queue_ready(core: &mut H2WriterCore, stream: Resource<H2StreamShared>) {
        if !stream.ready_queued.swap(true, Ordering::AcqRel) {
            core.ready_streams.push_back(stream);
        }
    }

    fn notify_reader(&self, command: ReaderCommand) {
        self.reader_commands.push(command);
        self.reader_notify.notify_one();
    }

    fn publish_read_batch(&self, batch: Vec<WriterMeta>) {
        if !batch.is_empty() {
            self.commands.push(ConnectionCommand::ReadBatch(batch));
            self.notify_driver();
        }
    }

    fn try_drive(connection: Resource<Self>) -> bool {
        let acquire_time =
            Scope::new(connection.role == ConnectionRole::Server, Step::WriteOwnerAcquire);
        if connection
            .writer_owned
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        drop(acquire_time);
        Self::drive_owned(connection);
        true
    }

    fn drive_owned(connection: Resource<Self>) {
        let outcome = {
            // SAFETY: this invocation owns the connection baton until it
            // releases `owner` below and never awaits while borrowing core.
            let core = unsafe { &mut *connection.writer.get() };
            connection.drive_core(core)
        };

        connection.writer_owned.store(false, Ordering::Release);
        match outcome {
            DriveOutcome::Idle => {
                if connection.has_immediate_work() {
                    Self::try_drive(connection.clone());
                }
            }
            DriveOutcome::More => {
                // `More` may be caused solely by bytes left in the wire segments,
                // which is owner-private and therefore invisible to
                // has_immediate_work(). Publish an explicit drive signal.
                connection.notify_driver();
            }
            DriveOutcome::WriteBlocked => {
                connection.write_waiting.store(true, Ordering::Release);
                connection.driver_notify.notify_one();
            }
            DriveOutcome::Closed => {
                connection.fail_queued_commands();
                while connection.accepted_streams.pop().is_some() {}
                connection.notify_reader(ReaderCommand::Close(RecvStreamError::ConnectionClosed));
                connection.accepted_notify.notify_waiters();
            }
        }
    }

    fn drive_core(&self, core: &mut H2WriterCore) -> DriveOutcome {
        let server = core.role == ConnectionRole::Server;
        let _turn = Scope::new(server, Step::WriteOwnerTurn);
        if self.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            self.close_core(core, RecvStreamError::ConnectionClosed);
            return DriveOutcome::Closed;
        }
        self.notified.store(false, Ordering::Release);

        core.pending_opens.retain(PendingOpen::is_active);

        let command_time = Scope::new(server, Step::WriteCommands);
        while let Some(command) = self.commands.pop() {
            match command {
                ConnectionCommand::OpenStream(open) => {
                    if !open.is_active() {
                        continue;
                    }
                    if self.state.load(Ordering::Acquire) != CONNECTION_OPEN {
                        open.fail(OpenStreamError::ConnectionDraining);
                    } else {
                        core.pending_opens.push_back(open);
                    }
                }
                ConnectionCommand::ReadBatch(batch) => {
                    for meta in batch {
                        if let Err(error) = self.apply_read_meta(core, meta) {
                            self.state.store(CONNECTION_CLOSED, Ordering::Release);
                            self.shutdown_socket();
                            self.close_core(core, error);
                            return DriveOutcome::Closed;
                        }
                    }
                }
                ConnectionCommand::SendComplete(stream, direct) => {
                    if core.streams.contains_key(&stream.id)
                        && stream.state.load(Ordering::Acquire) & STREAM_FAILED == 0
                    {
                        unsafe { &mut *stream.send.get() }.initial_send = Some(direct);
                        stream.write_ready.store(true, Ordering::Release);
                        Self::queue_ready(core, stream);
                    } else {
                        stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
                        stream.wake_sender();
                    }
                }
                ConnectionCommand::Ready(stream) => {
                    core.ready_streams.push_back(stream);
                }
                ConnectionCommand::CloseStream(close) => {
                    self.close_stream(core, close);
                }
                ConnectionCommand::Close => {
                    self.state.store(CONNECTION_CLOSED, Ordering::Release);
                    self.shutdown_socket();
                    self.close_core(core, RecvStreamError::ConnectionClosed);
                    return DriveOutcome::Closed;
                }
            }
        }
        drop(command_time);
        self.service_pending_opens(core);

        // Opening a stream is local bookkeeping and must stay cheap even
        // while the kernel send buffer is full. Do not, however, keep
        // rebuilding batches or retrying the same non-writable socket.
        if self.write_waiting.load(Ordering::Acquire) {
            return DriveOutcome::WriteBlocked;
        }

        let control_time = Scope::new(server, Step::WriteControlFrames);
        if let Err(error) = Self::fill_control_frames(core) {
            log::error!(
                "HTTP/2 control frame encode failed: socket={}, error={error:?}",
                self.socket.id().as_u64()
            );
            self.state.store(CONNECTION_CLOSED, Ordering::Release);
            self.shutdown_socket();
            self.close_core(core, RecvStreamError::ProtocolError);
            return DriveOutcome::Closed;
        }
        drop(control_time);
        let ready_time = Scope::new(server, Step::WriteReadyStreams);
        let mut streams = 0;
        while core.write_bytes < WRITE_BYTES {
            let Some(stream) = core.ready_streams.pop_front() else { break };
            stream.ready_queued.store(false, Ordering::Release);
            if !core.streams.contains_key(&stream.id) {
                stream.write_ready.store(false, Ordering::Release);
                stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
                stream.wake_sender();
                continue;
            }
            let stream_id = stream.id;
            let batch_len = core.write_bytes;
            if let Err(error) = self.drain_stream(core, stream) {
                log::error!(
                    "HTTP/2 outbound stream encode failed: socket={}, stream={stream_id:?}, error={error:?}",
                    self.socket.id().as_u64()
                );
                self.state.store(CONNECTION_CLOSED, Ordering::Release);
                self.shutdown_socket();
                self.close_core(core, RecvStreamError::ProtocolError);
                return DriveOutcome::Closed;
            }
            if core.write_bytes == batch_len && profile::enabled() {
                profile::record_event(ProfileEvent::H2ReadyDrainNoOutput, 1);
            }
            streams += 1;
        }
        if streams != 0 && profile::enabled() {
            profile::record_event(ProfileEvent::H2DriveReadyStreams, streams as u64);
            profile::record_event(
                match core.role {
                    ConnectionRole::Client => ProfileEvent::H2ClientDriveReadyStreams,
                    ConnectionRole::Server => ProfileEvent::H2ServerDriveReadyStreams,
                },
                streams as u64,
            );
        }
        drop(ready_time);
        {
            let _time = Scope::new(server, Step::WriteReapStreams);
            self.reap_terminal_streams(core);
        }
        self.service_pending_opens(core);

        match self.flush(core, WRITE_BYTES) {
            Ok(true) => {}
            Ok(false) => return DriveOutcome::WriteBlocked,
            Err(error) => {
                log::warn!(
                    "HTTP/2 write failed: socket={}, error={error}",
                    self.socket.id().as_u64()
                );
                self.state.store(CONNECTION_CLOSED, Ordering::Release);
                self.shutdown_socket();
                self.close_core(core, RecvStreamError::ConnectionClosed);
                return DriveOutcome::Closed;
            }
        }

        if self.has_immediate_work()
            || !core.control_frames.is_empty()
            || core.write_bytes != 0
            || !core.ready_streams.is_empty()
        {
            DriveOutcome::More
        } else {
            DriveOutcome::Idle
        }
    }

    fn apply_read_meta(
        &self,
        core: &mut H2WriterCore,
        meta: WriterMeta,
    ) -> Result<(), RecvStreamError> {
        match meta {
            WriterMeta::Error(error) => return Err(error),
            WriterMeta::PeerOpen(stream) => {
                unsafe { &mut *stream.send.get() }.send_window =
                    i64::from(core.peer_settings.initial_window_size);
                core.last_peer_stream_id = core.last_peer_stream_id.max(stream.id.as_u32());
                core.streams.insert(stream.id, stream);
            }
            WriterMeta::PeerEnd(id) => {
                if let Some(stream) = core.streams.get(&id) {
                    unsafe { &mut *stream.send.get() }.remote_closed = true;
                    if stream.state.load(Ordering::Acquire) & STREAM_LOCAL_CLOSED != 0 {
                        core.terminal_streams.push_back(id);
                    }
                }
            }
            WriterMeta::Outgoing(frame) => {
                core.control_frames.push_back(frame);
            }
            WriterMeta::Reset(id, code) => {
                if let Some(stream) = core.streams.remove(&id) {
                    if stream.state.load(Ordering::Acquire) & STREAM_WIRE_OPEN != 0 {
                        core.control_frames.push_back(Self::reset_frame(id, code));
                    }
                    self.notify_reader(ReaderCommand::Retire(id));
                }
            }
            WriterMeta::Incoming(frame) => match frame.header.kind {
                FrameKind::Settings => {
                    let previous_window = i64::from(core.peer_settings.initial_window_size);
                    let previous_table = core.peer_settings.header_table_size;
                    core.peer_settings
                        .apply_payload(&frame.payload)
                        .map_err(|_| RecvStreamError::ProtocolError)?;
                    if previous_table != core.peer_settings.header_table_size {
                        core.hpack_encoder.set_max_dynamic_table_size(
                            core.peer_settings.header_table_size as usize,
                        );
                    }
                    let delta = i64::from(core.peer_settings.initial_window_size) - previous_window;
                    for stream in core.streams.values() {
                        let send = unsafe { &mut *stream.send.get() };
                        send.send_window = send
                            .send_window
                            .checked_add(delta)
                            .filter(|w| *w <= MAX_WINDOW_SIZE)
                            .ok_or(RecvStreamError::ProtocolError)?;
                        if delta > 0 {
                            Self::resume_flow_blocked(stream, core.connection_send_window);
                        }
                    }
                    core.control_frames.push_back(super::settings::ack_frame());
                }
                FrameKind::WindowUpdate => {
                    Self::handle_window_update(core, frame)?;
                }
                FrameKind::GoAway => {
                    self.handle_goaway(core, frame)?;
                }
                FrameKind::RstStream => {
                    Self::handle_reset(core, frame)?;
                }
                _ => unreachable!(),
            },
        }
        Ok(())
    }

    fn handle_goaway(&self, core: &mut H2WriterCore, frame: Frame) -> Result<(), RecvStreamError> {
        if !frame.header.stream_id.is_connection() || frame.payload.len() < 8 {
            return Err(RecvStreamError::ProtocolError);
        }
        let mut prefix = [0_u8; 8];
        for (target, source) in prefix.iter_mut().zip(frame.payload.chunks().flatten()) {
            *target = *source;
        }
        let last_stream_id =
            StreamId::new(u32::from_be_bytes(prefix[..4].try_into().unwrap()) & 0x7fff_ffff)
                .expect("masked stream id is valid");
        let error_code = u32::from_be_bytes(prefix[4..].try_into().unwrap());
        if core.peer_goaway_last_stream_id.is_some_and(|previous| last_stream_id > previous) {
            return Err(RecvStreamError::ProtocolError);
        }
        log::debug!(
            "HTTP/2 GOAWAY received: socket={}, last_stream={last_stream_id:?}, error_code={error_code}",
            self.socket.id().as_u64()
        );
        if error_code != 0 {
            log::warn!(
                "HTTP/2 peer reported GOAWAY error: socket={}, error_code={error_code}",
                self.socket.id().as_u64()
            );
        }
        core.peer_goaway_last_stream_id = Some(last_stream_id);
        let _ = self.state.compare_exchange(
            CONNECTION_OPEN,
            CONNECTION_DRAINING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );

        for stream in core.streams.values() {
            if stream.id > last_stream_id
                && stream.state.load(Ordering::Acquire) & STREAM_FAILED == 0
            {
                unsafe { &mut *stream.send.get() }.failed = true;
                stream.fail_receiver(RecvStreamError::UnprocessedByPeer(error_code));
                core.terminal_streams.push_back(stream.id);
            }
        }
        Ok(())
    }

    fn handle_reset(core: &mut H2WriterCore, frame: Frame) -> Result<(), RecvStreamError> {
        if frame.header.stream_id.is_connection() || frame.payload.len() != 4 {
            return Err(RecvStreamError::ProtocolError);
        }
        let mut bytes = [0_u8; 4];
        let mut copied = 0;
        for chunk in frame.payload.chunks() {
            let count = (bytes.len() - copied).min(chunk.len());
            bytes[copied..copied + count].copy_from_slice(&chunk[..count]);
            copied += count;
            if copied == bytes.len() {
                break;
            }
        }
        let Some(stream) = core.streams.get(&frame.header.stream_id) else {
            let local = frame.header.stream_id.is_client_initiated()
                == (core.role == ConnectionRole::Client);
            let last_opened =
                if local { core.last_local_stream_id } else { core.last_peer_stream_id };
            return if frame.header.stream_id.as_u32() <= last_opened {
                Ok(())
            } else {
                Err(RecvStreamError::ProtocolError)
            };
        };
        let error_code = u32::from_be_bytes(bytes);
        // DATA/HEADERS carrying END_STREAM may already be queued for the
        // application when a peer sends RST_STREAM solely to stop the opposite
        // request direction.  The completed receive direction wins: clearing
        // its queue here would turn a valid early response into a cancellation.
        if unsafe { &*stream.send.get() }.remote_closed {
            return Ok(());
        }
        log::debug!("HTTP/2 stream reset by peer: stream={:?}, error_code={error_code}", stream.id);
        if error_code != 0 && error_code != 8 {
            log::warn!(
                "HTTP/2 peer reset stream with error: stream={:?}, error_code={error_code}",
                stream.id
            );
        }
        unsafe { &mut *stream.send.get() }.failed = true;
        stream.fail_receiver(RecvStreamError::Reset(error_code));
        core.terminal_streams.push_back(stream.id);
        Ok(())
    }

    fn handle_window_update(core: &mut H2WriterCore, frame: Frame) -> Result<(), RecvStreamError> {
        if frame.payload.len() != 4 {
            return Err(RecvStreamError::ProtocolError);
        }
        let mut bytes = [0_u8; 4];
        let mut copied = 0;
        for chunk in frame.payload.chunks() {
            let count = (bytes.len() - copied).min(chunk.len());
            bytes[copied..copied + count].copy_from_slice(&chunk[..count]);
            copied += count;
            if copied == bytes.len() {
                break;
            }
        }
        let increment = i64::from(u32::from_be_bytes(bytes) & 0x7fff_ffff);
        if increment == 0 {
            return Err(RecvStreamError::ProtocolError);
        }
        if frame.header.stream_id.is_connection() {
            core.connection_send_window = core
                .connection_send_window
                .checked_add(increment)
                .filter(|window| *window <= MAX_WINDOW_SIZE)
                .ok_or(RecvStreamError::ProtocolError)?;
            for stream in core.streams.values() {
                Self::resume_flow_blocked(stream, core.connection_send_window);
            }
            return Ok(());
        }

        let Some(stream) = core.streams.get(&frame.header.stream_id) else {
            // RFC 9113 sections 5.1 and 6.9: late WINDOW_UPDATE on a closed
            // stream is permitted. Distinguish retired/skipped IDs from idle
            // IDs without retaining every closed stream in the map.
            let local = frame.header.stream_id.is_client_initiated()
                == (core.role == ConnectionRole::Client);
            let last_opened =
                if local { core.last_local_stream_id } else { core.last_peer_stream_id };
            return if frame.header.stream_id.as_u32() <= last_opened {
                Ok(())
            } else {
                Err(RecvStreamError::ProtocolError)
            };
        };
        if stream.state.load(Ordering::Acquire) & (STREAM_LOCAL_CLOSED | STREAM_FAILED) != 0 {
            return Ok(());
        }
        if stream.state.load(Ordering::Acquire) & STREAM_WIRE_OPEN == 0 {
            return Err(RecvStreamError::ProtocolError);
        }
        // SAFETY: inbound frame handling runs under the connection owner.
        let owner = unsafe { &mut *stream.send.get() };
        owner.send_window = owner
            .send_window
            .checked_add(increment)
            .filter(|window| *window <= MAX_WINDOW_SIZE)
            .ok_or(RecvStreamError::ProtocolError)?;
        Self::resume_flow_blocked(stream, core.connection_send_window);
        Ok(())
    }

    fn resume_flow_blocked(stream: &Resource<H2StreamShared>, connection_window: i64) {
        // SAFETY: callers hold the parent connection owner.
        let owner = unsafe { &mut *stream.send.get() };
        if !owner.flow_blocked || owner.send_window <= 0 || connection_window <= 0 {
            return;
        }
        owner.flow_blocked = false;
        if profile::enabled() {
            profile::record_event(ProfileEvent::H2FlowResumed, 1);
        }
        if let Some(connection) = H2Connection::resource_pool().get(stream.connection) {
            connection.publish_ready(stream.clone());
        }
    }

    fn service_pending_opens(&self, core: &mut H2WriterCore) {
        let _time = Scope::new(core.role == ConnectionRole::Server, Step::WriteOpenStreams);
        if self.state.load(Ordering::Acquire) != CONNECTION_OPEN {
            while let Some(open) = core.pending_opens.pop_front() {
                open.fail(OpenStreamError::ConnectionDraining);
            }
            return;
        }
        let limit = core.peer_settings.max_concurrent_streams.unwrap_or(u32::MAX) as usize;
        while core.streams.len() < limit {
            let Some(open) = core.pending_opens.pop_front() else { break };
            if !open.is_active() {
                continue;
            }
            let Some(id) = StreamId::new(core.next_local_stream_id) else {
                let _ = self.state.compare_exchange(
                    CONNECTION_OPEN,
                    CONNECTION_DRAINING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
                open.fail(OpenStreamError::ConnectionDraining);
                while let Some(open) = core.pending_opens.pop_front() {
                    open.fail(OpenStreamError::ConnectionDraining);
                }
                return;
            };
            core.next_local_stream_id = core.next_local_stream_id.saturating_add(2);
            let slot = match unsafe { H2StreamShared::resource_pool().acquire_uninit() } {
                Ok(slot) => slot,
                Err(_) => {
                    open.fail(OpenStreamError::Busy);
                    return;
                }
            };
            let (driver, completion, handoff) = match open {
                PendingOpen::Future(completion) => (None, Some(completion), None),
                PendingOpen::Driven(driver) => (Some(driver), None, None),
                PendingOpen::Handoff(handoff) => (None, None, Some(handoff)),
            };
            let stream = Self::init_stream_shared(
                slot,
                id,
                self.resource_id(),
                core.peer_settings.initial_window_size,
            );
            core.streams.insert(id, stream.clone());
            let Some(connection) = self.resource() else {
                return;
            };
            if let Some(driver) = driver {
                let cancel = H2StreamCancel { connection: stream.connection, stream_id: id };
                timing::point(false, id.as_u32(), "opened");
                let direct = driver.opened(cancel);
                if let Some(direct) = direct {
                    unsafe { &mut *stream.send.get() }.initial_send = Some(direct);
                    self.notify_reader(ReaderCommand::Register(stream.clone(), Some(driver)));
                    stream.write_ready.store(true, Ordering::Release);
                    Self::queue_ready(core, stream);
                } else {
                    core.streams.remove(&id);
                    drop(driver);
                }
            } else {
                self.notify_reader(ReaderCommand::Register(stream.clone(), None));
                if let Some(completion) = completion {
                    completion.complete(Ok(H2Stream { shared: stream, connection, split: false }));
                } else if let Some(handoff) = handoff {
                    handoff.opened(H2Stream { shared: stream, connection, split: false });
                }
            }
        }
    }

    fn new_stream_shared(
        id: StreamId,
        connection: ResourceId<H2Connection>,
        initial_send_window: u32,
    ) -> Result<Resource<H2StreamShared>, RecvStreamError> {
        H2StreamShared::resource_pool()
            .acquire_with_init(|| Self::stream_shared(id, connection, initial_send_window))
            .map_err(|_| RecvStreamError::ResourceExhausted)
    }

    fn init_stream_shared(
        slot: UninitResource<H2StreamShared>,
        id: StreamId,
        connection: ResourceId<H2Connection>,
        initial_send_window: u32,
    ) -> Resource<H2StreamShared> {
        slot.write(Self::stream_shared(id, connection, initial_send_window))
    }

    fn stream_shared(
        id: StreamId,
        connection: ResourceId<H2Connection>,
        initial_send_window: u32,
    ) -> H2StreamShared {
        H2StreamShared {
            id,
            connection,
            state: AtomicU8::new(0),
            dropped_endpoints: AtomicU8::new(0),
            headers_sent: AtomicBool::new(false),
            write_ready: AtomicBool::new(false),
            ready_queued: AtomicBool::new(false),
            send_waiting: AtomicBool::new(false),
            send_waker: Mutex::new(None),
            outbound: OnceLock::new(),
            inbound_slots: Mutex::new(InboundSlots::default()),
            inbound_headers: OnceLock::new(),
            recv_failure: Mutex::new(None),
            cancellation: Mutex::new(None),
            recv_waker: Mutex::new(None),
            recv_consumed: AtomicUsize::new(0),
            credit_ready: AtomicBool::new(false),
            send: UnsafeCell::new(StreamSendState {
                send_window: i64::from(initial_send_window),
                initial_send: None,
                pending_data: None,
                pending_trailers: None,
                flow_blocked: false,
                remote_closed: false,
                failed: false,
            }),
        }
    }

    fn close_stream(&self, core: &mut H2WriterCore, close: StreamClose) {
        let (id, endpoints) = match close {
            StreamClose::EndpointsDropped(id) => (id, true),
            StreamClose::Cancel(id) => (id, false),
        };
        let Entry::Occupied(entry) = core.streams.entry(id) else {
            return;
        };
        if endpoints {
            let state = entry.get().state.load(Ordering::Acquire);
            if !should_abandon_stream(state)
                || state & (STREAM_SEND_CLOSED | STREAM_LOCAL_CLOSED) == STREAM_SEND_CLOSED
            {
                // Preserve the queued END_STREAM; mark_local_end finishes cleanup.
                return;
            }
        }
        let stream = entry.remove();
        let state = stream.state.load(Ordering::Acquire);
        if state & (STREAM_FAILED | STREAM_WIRE_OPEN) == STREAM_WIRE_OPEN
            && state & (STREAM_LOCAL_CLOSED | STREAM_REMOTE_CLOSED)
                != STREAM_LOCAL_CLOSED | STREAM_REMOTE_CLOSED
        {
            core.control_frames.push_back(Self::reset_frame(id, ErrorCode::Cancel));
        }
        self.fail_stream(&stream, RecvStreamError::Reset(ErrorCode::Cancel as u32));
        self.release_next_wire_stream(core);
    }

    fn fail_stream(&self, stream: &Resource<H2StreamShared>, error: RecvStreamError) {
        let send = unsafe { &mut *stream.send.get() };
        send.initial_send = None;
        send.pending_data = None;
        send.pending_trailers = None;
        send.failed = true;
        stream.fail_receiver(error);
        self.notify_reader(ReaderCommand::Fail(stream.id, error));
    }

    fn mark_local_end(&self, core: &mut H2WriterCore, stream: &Resource<H2StreamShared>) {
        let state =
            stream.state.fetch_or(STREAM_LOCAL_CLOSED, Ordering::AcqRel) | STREAM_LOCAL_CLOSED;
        self.notify_reader(ReaderCommand::LocalEnd(stream.id));
        if unsafe { &*stream.send.get() }.remote_closed {
            core.terminal_streams.push_back(stream.id);
        } else if stream.dropped_endpoints.load(Ordering::Acquire)
            == SEND_ENDPOINT_DROPPED | RECV_ENDPOINT_DROPPED
            && should_abandon_stream(state)
        {
            self.close_stream(core, StreamClose::EndpointsDropped(stream.id));
        }
    }

    fn reap_terminal_streams(&self, core: &mut H2WriterCore) {
        while let Some(id) = core.terminal_streams.pop_front() {
            let Some(stream) = core.streams.get(&id) else { continue };
            let state = stream.state.load(Ordering::Acquire);
            let closed = unsafe { &*stream.send.get() }.failed
                || state & STREAM_LOCAL_CLOSED != 0 && unsafe { &*stream.send.get() }.remote_closed;
            if closed {
                core.streams.remove(&id);
                self.notify_reader(ReaderCommand::Retire(id));
            }
        }
        self.release_next_wire_stream(core);
    }

    fn release_next_wire_stream(&self, core: &mut H2WriterCore) {
        while core.next_wire_stream_id < core.next_local_stream_id {
            let Some(id) = StreamId::new(core.next_wire_stream_id) else { return };
            if let Some(stream) = core.streams.get(&id) {
                if stream.write_ready.load(Ordering::Acquire) {
                    let stream = stream.clone();
                    Self::queue_ready(core, stream);
                }
                return;
            }
            core.next_wire_stream_id = core.next_wire_stream_id.saturating_add(2);
        }
    }

    fn reset_frame(stream_id: StreamId, error: ErrorCode) -> Frame {
        let mut builder = IoBufBuilder::new();
        builder.put_u32(error as u32);
        Frame {
            header: FrameHeader {
                length: 4,
                kind: FrameKind::RstStream,
                flags: FrameFlags::default(),
                stream_id,
            },
            payload: builder.finish(),
        }
    }

    fn fill_control_frames(core: &mut H2WriterCore) -> Result<(), super::error::H2Error> {
        while let Some(frame) = core.control_frames.pop_front() {
            Self::append_frame(core, frame)?;
        }
        Ok(())
    }

    fn append_frame(core: &mut H2WriterCore, frame: Frame) -> Result<(), super::error::H2Error> {
        let _time = Scope::new(core.role == ConnectionRole::Server, Step::WriteFrameEncode);
        let terminal_stream = (frame.header.flags.contains(FrameFlags::END_STREAM)
            && timing::sampled(frame.header.stream_id.as_u32()))
        .then_some(frame.header.stream_id.as_u32());
        let kind = frame.header.kind;
        let class = match kind {
            FrameKind::Data | FrameKind::Headers | FrameKind::Continuation => {
                WriteClass::Application
            }
            _ => WriteClass::Control,
        };
        if frame.header.length != frame.payload.len() as u32
            || frame.header.length > super::frame::MAX_FRAME_SIZE
        {
            return Err(super::H2Error::Connection(super::ConnectionError::new(
                ErrorCode::FrameSizeError,
                "outbound frame length is invalid",
            )));
        }
        let mut header = [0; frame::FRAME_HEADER_LEN];
        frame.header.encode_into(&mut header);
        let encoded_len = frame::FRAME_HEADER_LEN + frame.payload.len();
        if profile::enabled() {
            let event = match kind {
                FrameKind::Data => ProfileEvent::H2DataEncodedBytes,
                FrameKind::Headers | FrameKind::Continuation => ProfileEvent::H2HeadersEncodedBytes,
                FrameKind::WindowUpdate => ProfileEvent::H2WindowUpdateEncodedBytes,
                _ => ProfileEvent::H2ControlEncodedBytes,
            };
            profile::record_event(event, encoded_len as u64);
        }
        core.write_bytes += encoded_len;
        core.write_segments.push_back(WriteSegment {
            header,
            header_len: frame::FRAME_HEADER_LEN as u8,
            header_pos: 0,
            payload: frame.payload,
            class,
            terminal_stream,
        });
        if let Some(stream) = terminal_stream {
            timing::point(core.role == ConnectionRole::Server, stream, "encoded");
        }
        Ok(())
    }

    fn window_update_frame(stream_id: StreamId, increment: u32) -> Frame {
        let mut builder = IoBufBuilder::new();
        builder.put_u32(increment);
        Frame {
            header: FrameHeader {
                length: 4,
                kind: FrameKind::WindowUpdate,
                flags: FrameFlags::default(),
                stream_id,
            },
            payload: builder.finish(),
        }
    }

    fn drain_stream(
        &self,
        core: &mut H2WriterCore,
        stream: Resource<H2StreamShared>,
    ) -> Result<(), ()> {
        if stream.state.load(Ordering::Acquire) & STREAM_FAILED != 0 {
            if let Some(outbound) = stream.outbound.get() {
                while outbound.pop().is_some() {}
            }
            unsafe { &mut *stream.send.get() }.initial_send = None;
            stream.wake_sender();
            // SAFETY: stream draining runs under the connection owner.
            let owner = unsafe { &mut *stream.send.get() };
            owner.initial_send = None;
            owner.pending_data = None;
            owner.pending_trailers = None;
            stream.write_ready.store(false, Ordering::Release);
            return Ok(());
        }
        if stream.state.load(Ordering::Acquire) & STREAM_WIRE_OPEN == 0
            && stream.id.as_u32() != core.next_wire_stream_id
        {
            return Ok(());
        }
        // Complete unary sends use one inline slot instead of allocating and
        // traversing a streaming outbound queue.
        let direct = unsafe { &mut *stream.send.get() }.initial_send.take();
        timing::point(core.role == ConnectionRole::Server, stream.id.as_u32(), "drain");
        if let Some(direct) = direct {
            let headers_end_stream = direct.payload.is_none() && direct.trailers.is_none();
            let encoded = {
                let _time = Scope::new(core.role == ConnectionRole::Server, Step::WriteHpack);
                direct.headers.encode(&mut core.hpack_encoder).map_err(|_| ())?
            };
            Self::append_header_frames(core, stream.id, encoded, headers_end_stream)?;
            stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
            stream.wake_sender();
            stream.headers_sent.store(true, Ordering::Release);
            if stream.state.load(Ordering::Acquire) & STREAM_WIRE_OPEN == 0 {
                core.last_local_stream_id = stream.id.as_u32();
                self.notify_reader(ReaderCommand::LocalOpened(core.last_local_stream_id));
            }
            stream.state.fetch_or(STREAM_WIRE_OPEN, Ordering::AcqRel);
            if stream.id.as_u32() == core.next_wire_stream_id {
                core.next_wire_stream_id = core.next_wire_stream_id.saturating_add(2);
                self.release_next_wire_stream(core);
            }
            if headers_end_stream {
                self.mark_local_end(core, &stream);
            } else {
                // SAFETY: stream draining runs under the connection owner.
                unsafe { &mut *stream.send.get() }.pending_trailers = direct.trailers;
                if let Some(payload) = direct.payload {
                    let end_stream = unsafe { &*stream.send.get() }.pending_trailers.is_none();
                    let pending = PendingData { payload, end_stream };
                    if let Some(remainder) = Self::append_data_frames(core, &stream, pending)? {
                        self.park_data_remainder(core, &stream, remainder);
                        return Ok(());
                    }
                    if end_stream {
                        self.mark_local_end(core, &stream);
                    }
                }
            }
        }
        // SAFETY: stream draining runs under the connection owner.
        let pending = unsafe { &mut *stream.send.get() }.pending_data.take();
        if let Some(pending) = pending {
            let closes_local = pending.end_stream;
            if let Some(remainder) = Self::append_data_frames(core, &stream, pending)? {
                self.park_data_remainder(core, &stream, remainder);
                return Ok(());
            }
            if closes_local {
                self.mark_local_end(core, &stream);
            }
        }
        // A trailer stays owner-local while a preceding DATA item is flow
        // controlled, then follows it without another producer handoff.
        let trailers = unsafe { &mut *stream.send.get() }.pending_trailers.take();
        if let Some(trailers) = trailers {
            let encoded = {
                let _time = Scope::new(core.role == ConnectionRole::Server, Step::WriteHpack);
                trailers.encode(&mut core.hpack_encoder).map_err(|_| ())?
            };
            Self::append_header_frames(core, stream.id, encoded, true)?;
            self.mark_local_end(core, &stream);
        }
        while core.write_bytes < WRITE_BYTES {
            let Some(item) = stream.outbound.get().and_then(|queue| queue.pop()) else { break };
            stream.wake_sender();
            match item {
                OutboundItem::Headers { headers, end_stream } => {
                    let encoded = {
                        let _time =
                            Scope::new(core.role == ConnectionRole::Server, Step::WriteHpack);
                        core.hpack_encoder.encode(&headers).map_err(|_| ())?
                    };
                    Self::append_header_frames(core, stream.id, encoded, end_stream)?;
                    if stream.state.load(Ordering::Acquire) & STREAM_WIRE_OPEN == 0 {
                        core.last_local_stream_id = stream.id.as_u32();
                        self.notify_reader(ReaderCommand::LocalOpened(core.last_local_stream_id));
                    }
                    stream.state.fetch_or(STREAM_WIRE_OPEN, Ordering::AcqRel);
                    if stream.id.as_u32() == core.next_wire_stream_id {
                        core.next_wire_stream_id = core.next_wire_stream_id.saturating_add(2);
                        self.release_next_wire_stream(core);
                    }
                    if end_stream {
                        self.mark_local_end(core, &stream);
                    }
                }
                OutboundItem::Data { payload, end_stream } => {
                    let pending = PendingData { payload, end_stream };
                    if let Some(remainder) = Self::append_data_frames(core, &stream, pending)? {
                        self.park_data_remainder(core, &stream, remainder);
                        return Ok(());
                    }
                    if end_stream {
                        self.mark_local_end(core, &stream);
                    }
                }
            }
        }

        // SAFETY: stream draining runs under the connection owner.
        unsafe { &mut *stream.send.get() }.flow_blocked = false;
        stream.write_ready.store(false, Ordering::Release);
        let Some(outbound) = stream.outbound.get() else { return Ok(()) };
        if outbound.is_empty() || stream.write_ready.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        Self::queue_ready(core, stream);
        Ok(())
    }

    fn park_data_remainder(
        &self,
        core: &mut H2WriterCore,
        stream: &Resource<H2StreamShared>,
        remainder: DataRemainder,
    ) {
        // SAFETY: this helper is called only by the connection owner.
        let owner = unsafe { &mut *stream.send.get() };
        owner.pending_data = Some(remainder.pending);
        owner.flow_blocked = remainder.flow_blocked;
        if remainder.flow_blocked {
            return;
        }
        Self::queue_ready(core, stream.clone());
    }

    fn append_header_frames(
        core: &mut H2WriterCore,
        stream_id: StreamId,
        mut block: IoBuf,
        end_stream: bool,
    ) -> Result<(), ()> {
        let _time = Scope::new(core.role == ConnectionRole::Server, Step::WriteHeaderFrames);
        let max_frame_size = core.peer_settings.max_frame_size as usize;
        let mut first = true;
        loop {
            let payload = block.split_to(max_frame_size);
            let last = block.is_empty();
            let mut flags = if last { FrameFlags::END_HEADERS } else { 0 };
            if first && end_stream {
                flags |= FrameFlags::END_STREAM;
            }
            let frame = Frame {
                header: FrameHeader {
                    length: payload.len() as u32,
                    kind: if first { FrameKind::Headers } else { FrameKind::Continuation },
                    flags: FrameFlags::new(flags),
                    stream_id,
                },
                payload,
            };
            Self::append_frame(core, frame).map_err(|_| ())?;
            if last {
                return Ok(());
            }
            first = false;
        }
    }

    fn append_data_frames(
        core: &mut H2WriterCore,
        stream: &Resource<H2StreamShared>,
        mut pending: PendingData,
    ) -> Result<Option<DataRemainder>, ()> {
        let _time = Scope::new(core.role == ConnectionRole::Server, Step::WriteDataFrames);
        // SAFETY: DATA framing runs under the connection owner.
        let owner = unsafe { &mut *stream.send.get() };
        if pending.payload.is_empty() {
            let frame = Frame {
                header: FrameHeader {
                    length: 0,
                    kind: FrameKind::Data,
                    flags: FrameFlags::new(if pending.end_stream {
                        FrameFlags::END_STREAM
                    } else {
                        0
                    }),
                    stream_id: stream.id,
                },
                payload: IoBuf::new(),
            };
            Self::append_frame(core, frame).map_err(|_| ())?;
            return Ok(None);
        }

        let available = core.connection_send_window.min(owner.send_window).max(0) as usize;
        if available == 0 {
            if profile::enabled() {
                profile::record_event(ProfileEvent::H2FlowBlocked, 1);
            }
            return Ok(Some(DataRemainder { pending, flow_blocked: true }));
        }
        let send_len =
            available.min(pending.payload.len()).min(core.peer_settings.max_frame_size as usize);
        let mut data = pending.payload.split_to(send_len);
        core.connection_send_window -= send_len as i64;
        owner.send_window -= send_len as i64;
        let max_frame_size = core.peer_settings.max_frame_size as usize;
        loop {
            let payload = data.split_to(max_frame_size);
            let last = data.is_empty();
            let frame = Frame {
                header: FrameHeader {
                    length: payload.len() as u32,
                    kind: FrameKind::Data,
                    flags: FrameFlags::new(
                        if last && pending.payload.is_empty() && pending.end_stream {
                            FrameFlags::END_STREAM
                        } else {
                            0
                        },
                    ),
                    stream_id: stream.id,
                },
                payload,
            };
            Self::append_frame(core, frame).map_err(|_| ())?;
            if last {
                if pending.payload.is_empty() {
                    return Ok(None);
                }
                let flow_blocked = core.connection_send_window <= 0 || owner.send_window <= 0;
                if flow_blocked && profile::enabled() {
                    profile::record_event(ProfileEvent::H2FlowBlocked, 1);
                }
                return Ok(Some(DataRemainder { pending, flow_blocked }));
            }
        }
    }

    fn flush(&self, core: &mut H2WriterCore, budget: usize) -> io::Result<bool> {
        let server = core.role == ConnectionRole::Server;
        let _time = Scope::new(server, Step::WriteFlush);
        let mut written = 0;
        while core.write_bytes != 0 && written < budget {
            let iov_time = Scope::new(server, Step::WriteIovBuild);
            let mut slots = [const { MaybeUninit::<IoSlice<'_>>::uninit() }; WRITEV_SLICES];
            let mut count = 0;
            for segment in &core.write_segments {
                if segment.header_pos != segment.header_len {
                    slots[count].write(IoSlice::new(
                        &segment.header[segment.header_pos as usize..segment.header_len as usize],
                    ));
                    count += 1;
                    if count == slots.len() {
                        break;
                    }
                }
                for chunk in segment.payload.chunks() {
                    slots[count].write(IoSlice::new(chunk));
                    count += 1;
                    if count == slots.len() {
                        break;
                    }
                }
                if count == slots.len() {
                    break;
                }
            }
            // SAFETY: exactly the first `count` slots are initialized, and their
            // segment storage remains borrowed until the syscall returns.
            let slices =
                unsafe { std::slice::from_raw_parts(slots.as_ptr().cast::<IoSlice<'_>>(), count) };
            if profile::enabled() {
                profile::record_event(ProfileEvent::H2WriteIovCount, count as u64);
                profile::record_event(
                    ProfileEvent::H2WriteAttemptBytes,
                    slices[..count].iter().map(|slice| slice.len() as u64).sum(),
                );
            }
            drop(iov_time);
            let syscall_time = Scope::new(server, Step::WriteSyscall);
            let result = self.socket.transport().try_write_vectored(&slices[..count]);
            let written_at = timing::active().then(std::time::Instant::now);
            drop(syscall_time);
            match result {
                Ok(0) => return Ok(false),
                Ok(count) => {
                    let consume_time = Scope::new(server, Step::WriteConsume);
                    let (application, control) =
                        Self::consume_write_segments(core, count, written_at);
                    drop(consume_time);
                    written += count;
                    if profile::enabled() {
                        profile::record_event(ProfileEvent::H2WriteOk, 1);
                        profile::record_event(ProfileEvent::H2WriteOkBytes, count as u64);
                        profile::record_event(
                            match core.role {
                                ConnectionRole::Client => ProfileEvent::H2ClientWriteOk,
                                ConnectionRole::Server => ProfileEvent::H2ServerWriteOk,
                            },
                            1,
                        );
                        if application != 0 {
                            profile::record_event(
                                ProfileEvent::H2AppWriteBytes,
                                application as u64,
                            );
                        }
                        if control != 0 {
                            profile::record_event(
                                ProfileEvent::H2ControlWriteBytes,
                                control as u64,
                            );
                        }
                        profile::record_event(
                            match (application != 0, control != 0) {
                                (true, false) => ProfileEvent::H2AppOnlyWrite,
                                (false, true) => ProfileEvent::H2ControlOnlyWrite,
                                (true, true) => ProfileEvent::H2MixedWrite,
                                (false, false) => {
                                    unreachable!("positive write consumed no segment")
                                }
                            },
                            1,
                        );
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if profile::enabled() {
                        profile::record_event(ProfileEvent::H2WriteWouldBlock, 1);
                    }
                    return Ok(false);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(true)
    }

    fn consume_write_segments(
        core: &mut H2WriterCore,
        mut bytes: usize,
        written_at: Option<std::time::Instant>,
    ) -> (usize, usize) {
        let mut application = 0;
        let mut control = 0;
        while bytes != 0 {
            let segment = core
                .write_segments
                .front_mut()
                .expect("HTTP/2 write batch and segment ledger diverged");
            let head = bytes.min((segment.header_len - segment.header_pos) as usize);
            segment.header_pos += head as u8;
            bytes -= head;
            let body = bytes.min(segment.payload.len());
            segment.payload.consume(body);
            bytes -= body;
            let consumed = head + body;
            core.write_bytes -= consumed;
            match segment.class {
                WriteClass::Application => application += consumed,
                WriteClass::Control => control += consumed,
            }
            if segment.header_pos == segment.header_len && segment.payload.is_empty() {
                if let (Some(stream), Some(at)) = (segment.terminal_stream, written_at) {
                    timing::point_at(core.role == ConnectionRole::Server, stream, "written", at);
                }
                core.write_segments.pop_front();
            }
        }
        (application, control)
    }

    fn has_immediate_work(&self) -> bool {
        self.notified.load(Ordering::Acquire) || !self.commands.is_empty()
    }

    fn has_runnable_work(&self) -> bool {
        !self.commands.is_empty()
            || self.notified.load(Ordering::Acquire) && !self.write_waiting.load(Ordering::Acquire)
    }

    fn start_driver(connection: Resource<Self>) {
        tokio::spawn(async move {
            Self::run_driver(&connection).await;
        });
    }

    fn start_reader(reader: H2Reader) {
        tokio::spawn(reader.run());
    }

    #[cfg(test)]
    pub(crate) async fn read_server_stream(connection: &Resource<Self>) -> Option<AcceptedStream> {
        loop {
            if let Some(stream) = connection.try_accept_stream() {
                return Some(stream);
            }
            if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
                return None;
            }
            connection.accepted_notify.notified().await;
        }
    }

    async fn run_driver(connection: &Resource<Self>) {
        loop {
            tokio::task::coop::consume_budget().await;
            if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
                if Self::try_drive(connection.clone()) {
                    return;
                }
                tokio::task::yield_now().await;
                continue;
            }
            if connection.has_runnable_work() {
                if !Self::try_drive(connection.clone()) {
                    tokio::task::yield_now().await;
                }
                continue;
            }
            let _wait =
                Scope::new(connection.role == ConnectionRole::Server, Step::WriteDriverWait);
            tokio::select! {
                _ = connection.driver_notify.notified() => {},
                result = async {
                    let _time = Scope::new(connection.role == ConnectionRole::Server, Step::WriteWritableWait);
                    connection.socket.transport().writable().await
                }, if connection.write_waiting.load(Ordering::Acquire) => {
                    connection.write_waiting.store(false, Ordering::Release);
                    if result.is_err() { connection.close(); }
                    connection.mark_work();
                }
            }
        }
    }

    fn shutdown_socket(&self) {
        if let Err(error) = self.socket.transport().shutdown() {
            log::warn!(
                "HTTP/2 socket shutdown failed: socket={}, error={error}",
                self.socket.id().as_u64()
            );
        }
    }

    fn close_core(&self, core: &mut H2WriterCore, error: RecvStreamError) {
        log::debug!(
            "HTTP/2 connection closed: socket={}, reason={error:?}, streams={}",
            self.socket.id().as_u64(),
            core.streams.len()
        );
        for stream in core.streams.values() {
            self.fail_stream(stream, error);
        }
        core.streams.clear();
        core.ready_streams.clear();
        core.terminal_streams.clear();
        core.control_frames.clear();
        core.write_bytes = 0;
        core.write_segments.clear();

        while let Some(open) = core.pending_opens.pop_front() {
            open.fail(OpenStreamError::ConnectionClosed);
        }
    }

    fn fail_queued_commands(&self) {
        while let Some(command) = self.commands.pop() {
            match command {
                ConnectionCommand::OpenStream(open) => open.fail(OpenStreamError::ConnectionClosed),
                ConnectionCommand::SendComplete(stream, _) | ConnectionCommand::Ready(stream) => {
                    stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
                    stream.fail_receiver(RecvStreamError::ConnectionClosed);
                    self.notify_reader(ReaderCommand::Fail(
                        stream.id,
                        RecvStreamError::ConnectionClosed,
                    ));
                }
                _ => {}
            }
        }
    }
}

impl H2Stream {
    pub(crate) fn id(&self) -> StreamId {
        self.shared.id
    }

    pub(crate) fn split(mut self) -> (H2SendStream, H2RecvStream) {
        self.split = true;
        let send =
            H2SendStream { shared: self.shared.clone(), connection: self.connection.clone() };
        let recv =
            H2RecvStream { shared: self.shared.clone(), _connection: self.connection.clone() };
        (send, recv)
    }
}

impl Drop for H2Stream {
    fn drop(&mut self) {
        if !self.split {
            self.shared.drop_endpoints(SEND_ENDPOINT_DROPPED | RECV_ENDPOINT_DROPPED);
        }
    }
}

impl Drop for FlowCredit {
    fn drop(&mut self) {
        if self.bytes == 0 {
            return;
        }
        let Some(connection) = H2Connection::resource_pool().get(self.connection) else { return };
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return;
        }

        let connection_consumed =
            connection.recv_consumed.fetch_add(self.bytes, Ordering::AcqRel) + self.bytes;
        let mut published = false;
        if let Some(stream) = H2StreamShared::resource_pool().get(self.stream) {
            let stream_consumed =
                stream.recv_consumed.fetch_add(self.bytes, Ordering::AcqRel) + self.bytes;
            if stream_consumed >= STREAM_WINDOW_UPDATE_THRESHOLD
                && !stream.credit_ready.swap(true, Ordering::AcqRel)
            {
                connection.ready_credits.push(stream);
                published = true;
            }
        }
        if connection_consumed >= CONNECTION_WINDOW_UPDATE_THRESHOLD
            && !connection.credit_notified.swap(true, Ordering::AcqRel)
        {
            published = true;
        }
        if published {
            connection.reader_notify.notify_one();
            // Receive-credit publication is control-plane work. Let the
            // stable driver aggregate credits from multiple streams instead
            // of turning an application buffer drop into a tiny inline
            // WINDOW_UPDATE write.
            connection.reader_notify.notify_one();
        }
    }
}

impl H2StreamShared {
    fn outbound(&self) -> &ArrayQueue<OutboundItem> {
        self.outbound.get_or_init(|| Box::new(ArrayQueue::new(OUTBOUND_ITEMS)))
    }

    fn push_inbound(&self, event: ReceivedEvent) -> Result<(), ReceivedEvent> {
        let mut slots = self.inbound_slots.lock().unwrap();
        match event {
            ReceivedEvent::Headers { headers, end_stream, trailers: true } => {
                if slots.trailers.is_some() {
                    return Err(ReceivedEvent::Headers { headers, end_stream, trailers: true });
                }
                slots.trailers = Some(ReceivedHeader { headers, end_stream });
                Ok(())
            }
            ReceivedEvent::Headers { headers, end_stream, trailers: false } => {
                if let Some(queue) = self.inbound_headers.get() {
                    return queue.push(ReceivedHeader { headers, end_stream }).map_err(|header| {
                        ReceivedEvent::Headers {
                            headers: header.headers,
                            end_stream: header.end_stream,
                            trailers: false,
                        }
                    });
                }
                if slots.header.is_none() {
                    slots.header = Some(ReceivedHeader { headers, end_stream });
                    return Ok(());
                }
                let queue = self
                    .inbound_headers
                    .get_or_init(|| Box::new(ArrayQueue::new(INBOUND_HEADER_ITEMS)));
                queue.push(ReceivedHeader { headers, end_stream }).map_err(|header| {
                    ReceivedEvent::Headers {
                        headers: header.headers,
                        end_stream: header.end_stream,
                        trailers: false,
                    }
                })
            }
            ReceivedEvent::Data(data) => {
                if let Some(buffered) = slots.data.as_mut() {
                    let ReceivedData { mut payload, end_stream, mut _credit } = data;
                    debug_assert_eq!(buffered._credit.connection, _credit.connection);
                    debug_assert_eq!(buffered._credit.stream, _credit.stream);
                    buffered.payload.append_movable(&mut payload);
                    buffered.end_stream |= end_stream;
                    buffered._credit.bytes = buffered
                        ._credit
                        .bytes
                        .checked_add(_credit.bytes)
                        .expect("inbound flow credit overflow");
                    // Transfer ownership of the credit to the coalesced DATA
                    // event instead of returning it while bytes are buffered.
                    _credit.bytes = 0;
                } else {
                    slots.data = Some(data);
                }
                Ok(())
            }
        }
    }

    fn pop_inbound(&self) -> Option<ReceivedEvent> {
        let mut slots = self.inbound_slots.lock().unwrap();
        if let Some(header) = slots.header.take() {
            return Some(ReceivedEvent::Headers {
                headers: header.headers,
                end_stream: header.end_stream,
                trailers: false,
            });
        }
        if let Some(queue) = self.inbound_headers.get()
            && let Some(header) = queue.pop()
        {
            return Some(ReceivedEvent::Headers {
                headers: header.headers,
                end_stream: header.end_stream,
                trailers: false,
            });
        }
        if let Some(data) = slots.data.take() {
            return Some(ReceivedEvent::Data(data));
        }
        slots.trailers.take().map(|header| ReceivedEvent::Headers {
            headers: header.headers,
            end_stream: header.end_stream,
            trailers: true,
        })
    }

    fn cancel_observer(&self) {
        if let Some(cancellation) = self.cancellation.lock().unwrap().take() {
            cancellation.cancel();
        }
    }

    fn wake_receiver(&self) {
        let waker = self.recv_waker.lock().unwrap().take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn wake_sender(&self) {
        if self.send_waiting.swap(false, Ordering::AcqRel)
            && let Some(waker) = self.send_waker.lock().unwrap().take()
        {
            waker.wake();
        }
    }

    fn fail_receiver(&self, error: RecvStreamError) {
        if self.state.fetch_or(STREAM_FAILED, Ordering::AcqRel) & STREAM_FAILED != 0 {
            return;
        }
        self.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
        self.cancel_observer();
        let mut failure = self.recv_failure.lock().unwrap();
        if failure.is_none() {
            *failure = Some(error);
        }
        drop(failure);
        if let Some(outbound) = self.outbound.get() {
            while outbound.pop().is_some() {}
        }
        self.wake_sender();
        let mut slots = self.inbound_slots.lock().unwrap();
        slots.header = None;
        slots.data = None;
        slots.trailers = None;
        if let Some(headers) = self.inbound_headers.get() {
            while headers.pop().is_some() {}
        }
        drop(slots);
        self.wake_receiver();
    }

    fn drop_endpoints(&self, endpoints: u8) {
        let dropped = self.dropped_endpoints.fetch_or(endpoints, Ordering::AcqRel) | endpoints;
        if dropped != SEND_ENDPOINT_DROPPED | RECV_ENDPOINT_DROPPED {
            return;
        }
        if !should_abandon_stream(self.state.load(Ordering::Acquire)) {
            return;
        }
        let Some(connection) = H2Connection::resource_pool().get(self.connection) else { return };
        H2Connection::request_stream_close(connection, StreamClose::EndpointsDropped(self.id));
    }
}

impl Drop for H2SendStream {
    fn drop(&mut self) {
        self.shared.drop_endpoints(SEND_ENDPOINT_DROPPED);
    }
}

impl Drop for H2RecvStream {
    fn drop(&mut self) {
        self.shared.drop_endpoints(RECV_ENDPOINT_DROPPED);
    }
}

impl H2SendStream {
    pub(crate) fn trace_id(&self) -> u32 {
        self.shared.id.as_u32()
    }

    pub(crate) fn has_sent_headers(&self) -> bool {
        self.shared.headers_sent.load(Ordering::Acquire)
    }

    pub(crate) fn cancel_handle(&self) -> H2StreamCancel {
        H2StreamCancel { connection: self.shared.connection, stream_id: self.shared.id }
    }

    pub(crate) fn can_send_complete(&self, data_items: usize, has_trailers: bool) -> bool {
        if data_items <= 1 {
            return self.shared.state.load(Ordering::Acquire) & STREAM_DIRECT_SEND_PENDING == 0;
        }
        1usize.saturating_add(data_items).saturating_add(usize::from(has_trailers))
            <= self.shared.outbound().capacity().saturating_sub(self.shared.outbound().len())
    }

    /// Allocation-free fast path for the common request shape: one HEADERS
    /// block followed by one end-of-stream DATA item.
    pub(crate) fn send_complete_one(
        &mut self,
        headers: HeaderBlock,
        payload: IoBuf,
    ) -> Result<(), SendBatchError> {
        self.send_complete_direct(headers, Some(payload), None)
    }

    /// Allocation-free publication for the common unary shape. The caller
    /// retains the single-writer guarantee and checks capacity before using a
    /// fallback that needs to recover ownership of the batch.
    pub(crate) fn send_complete_direct(
        &mut self,
        headers: HeaderBlock,
        payload: Option<IoBuf>,
        trailers: Option<HeaderBlock>,
    ) -> Result<(), SendBatchError> {
        self.send_direct(H2DirectSend {
            headers: SendHeaders::Fields(headers),
            payload,
            trailers: trailers.map(SendHeaders::Fields),
        })
    }

    pub(crate) fn send_complete_encoded(
        &mut self,
        headers: IoBuf,
        payload: Option<IoBuf>,
        trailers: Option<IoBuf>,
    ) -> Result<(), SendBatchError> {
        self.send_direct(H2DirectSend {
            headers: SendHeaders::Encoded(headers),
            payload,
            trailers: trailers.map(SendHeaders::Encoded),
        })
    }

    fn send_direct(&mut self, direct: H2DirectSend) -> Result<(), SendBatchError> {
        if self.shared.state.load(Ordering::Acquire) & (STREAM_SEND_CLOSED | STREAM_FAILED) != 0 {
            return Err(SendBatchError::Closed);
        }
        let connection = &self.connection;
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return Err(SendBatchError::Closed);
        }
        if direct.trailers.as_ref().is_some_and(|trailers| {
            let SendHeaders::Fields(trailers) = trailers else {
                return false;
            };
            trailers.pseudo.method.is_some()
                || trailers.pseudo.scheme.is_some()
                || trailers.pseudo.authority.is_some()
                || trailers.pseudo.path.is_some()
                || trailers.pseudo.status.is_some()
                || trailers.pseudo.protocol.is_some()
        }) {
            return Err(SendBatchError::InvalidTrailers);
        }
        if self
            .shared
            .headers_sent
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(SendBatchError::HeadersAlreadySent);
        }
        self.shared
            .state
            .fetch_or(STREAM_SEND_CLOSED | STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
        timing::point(
            connection.role == ConnectionRole::Server,
            self.shared.id.as_u32(),
            "published",
        );
        connection.commands.push(ConnectionCommand::SendComplete(self.shared.clone(), direct));
        connection.drive_published();
        Ok(())
    }

    /// Publishes a complete HTTP/2 message as one unit of connection work.
    ///
    /// A logical RPC commonly consists of initial HEADERS, one or more DATA
    /// frames, and optional trailers. Publishing those parts independently
    /// lets an idle caller acquire and release the connection owner once per
    /// part, forcing an otherwise avoidable flush each time. This fast path
    /// fills the per-stream queue first and publishes it exactly once.
    pub(crate) fn send_complete(
        &mut self,
        headers: HeaderBlock,
        mut data: Vec<IoBuf>,
        trailers: Option<HeaderBlock>,
    ) -> Result<(), SendBatchError> {
        if self.shared.state.load(Ordering::Acquire) & (STREAM_SEND_CLOSED | STREAM_FAILED) != 0 {
            return Err(SendBatchError::Closed);
        }
        let connection = &self.connection;
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return Err(SendBatchError::Closed);
        }
        if trailers.as_ref().is_some_and(|trailers| {
            trailers.pseudo.method.is_some()
                || trailers.pseudo.scheme.is_some()
                || trailers.pseudo.authority.is_some()
                || trailers.pseudo.path.is_some()
                || trailers.pseudo.status.is_some()
                || trailers.pseudo.protocol.is_some()
        }) {
            return Err(SendBatchError::InvalidTrailers);
        }
        if data.len() <= 1 {
            return self.send_complete_direct(headers, data.pop(), trailers);
        }

        if self
            .shared
            .headers_sent
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(SendBatchError::HeadersAlreadySent);
        }

        if !self.can_send_complete(data.len(), trailers.is_some()) {
            self.shared.headers_sent.store(false, Ordering::Release);
            return Err(SendBatchError::Full);
        }

        let headers_end_stream = data.is_empty() && trailers.is_none();
        // The send half has a single writer and has not published initial
        // headers yet, so the capacity check above reserves this whole batch.
        let mut enqueue_failed = self
            .shared
            .outbound()
            .push(OutboundItem::Headers { headers, end_stream: headers_end_stream })
            .is_err();
        let last_data = data.len().saturating_sub(1);
        for (index, payload) in data.into_iter().enumerate() {
            let end_stream = trailers.is_none() && index == last_data;
            enqueue_failed |=
                self.shared.outbound().push(OutboundItem::Data { payload, end_stream }).is_err();
        }
        if let Some(headers) = trailers {
            enqueue_failed |= self
                .shared
                .outbound()
                .push(OutboundItem::Headers { headers, end_stream: true })
                .is_err();
        }
        if enqueue_failed {
            while self.shared.outbound().pop().is_some() {}
            self.shared.headers_sent.store(false, Ordering::Release);
            return Err(SendBatchError::Full);
        }

        self.shared.state.fetch_or(STREAM_SEND_CLOSED, Ordering::AcqRel);
        if !self.shared.write_ready.swap(true, Ordering::AcqRel) {
            connection.publish_ready(self.shared.clone());
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn send_headers(
        &mut self,
        headers: HeaderBlock,
        end_stream: bool,
    ) -> Result<(), SendHeadersError> {
        if self.shared.state.load(Ordering::Acquire) & (STREAM_SEND_CLOSED | STREAM_FAILED) != 0 {
            return Err(SendHeadersError::Closed(headers));
        }
        let connection = &self.connection;
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return Err(SendHeadersError::Closed(headers));
        }
        let initial = self
            .shared
            .headers_sent
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok();
        if !initial {
            let has_pseudo = headers.pseudo.method.is_some()
                || headers.pseudo.scheme.is_some()
                || headers.pseudo.authority.is_some()
                || headers.pseudo.path.is_some()
                || headers.pseudo.status.is_some()
                || headers.pseudo.protocol.is_some();
            if !end_stream || has_pseudo {
                return Err(SendHeadersError::AlreadySent(headers));
            }
        }
        if let Err(OutboundItem::Headers { headers, .. }) =
            self.shared.outbound().push(OutboundItem::Headers { headers, end_stream })
        {
            if initial {
                self.shared.headers_sent.store(false, Ordering::Release);
            }
            return Err(SendHeadersError::Full(headers));
        }
        if end_stream {
            self.shared.state.fetch_or(STREAM_SEND_CLOSED, Ordering::AcqRel);
        }
        if !self.shared.write_ready.swap(true, Ordering::AcqRel) {
            connection.publish_ready(self.shared.clone());
        }
        Ok(())
    }

    pub(crate) fn send_data(
        &mut self,
        payload: IoBuf,
        end_stream: bool,
    ) -> Result<(), SendStreamError> {
        self.push_data(payload, end_stream)?;
        self.publish();
        Ok(())
    }

    /// Queues DATA without handing the stream to the connection owner. A
    /// later `publish` or `poll_flush` makes all queued items visible as one
    /// unit of connection work. The owner may still drain them earlier if the
    /// stream is already scheduled.
    pub(crate) fn push_data(
        &mut self,
        payload: IoBuf,
        end_stream: bool,
    ) -> Result<(), SendStreamError> {
        if self.shared.state.load(Ordering::Acquire) & (STREAM_SEND_CLOSED | STREAM_FAILED) != 0 {
            return Err(SendStreamError::Closed(payload));
        }
        let connection = &self.connection;
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return Err(SendStreamError::Closed(payload));
        }
        if !self.shared.headers_sent.load(Ordering::Acquire) {
            return Err(SendStreamError::HeadersRequired(payload));
        }
        self.shared.outbound().push(OutboundItem::Data { payload, end_stream }).map_err(
            |item| match item {
                OutboundItem::Data { payload, .. } => SendStreamError::Full(payload),
                OutboundItem::Headers { .. } => unreachable!("DATA enqueue returned HEADERS"),
            },
        )?;
        if end_stream {
            self.shared.state.fetch_or(STREAM_SEND_CLOSED, Ordering::AcqRel);
        }
        Ok(())
    }

    /// Publishes queued items to the connection owner. No-op when empty.
    pub(crate) fn publish(&self) {
        if !self.shared.outbound().is_empty()
            && !self.shared.write_ready.swap(true, Ordering::AcqRel)
        {
            self.connection.publish_ready(self.shared.clone());
        }
    }

    /// Publishes queued items and completes once the connection owner has
    /// taken all of them, which is the backpressure point for `push_data`.
    pub(crate) fn poll_flush(
        &mut self,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), SendStreamError>> {
        loop {
            if self.shared.state.load(Ordering::Acquire) & STREAM_FAILED != 0
                || self.connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED
            {
                return Poll::Ready(Err(SendStreamError::Closed(IoBuf::new())));
            }
            self.publish();
            if self.shared.outbound().is_empty()
                && self.shared.state.load(Ordering::Acquire) & STREAM_DIRECT_SEND_PENDING == 0
            {
                return Poll::Ready(Ok(()));
            }
            *self.shared.send_waker.lock().unwrap() = Some(context.waker().clone());
            self.shared.send_waiting.store(true, Ordering::Release);
            if self.shared.outbound().is_empty()
                && self.shared.state.load(Ordering::Acquire) & STREAM_DIRECT_SEND_PENDING == 0
            {
                self.shared.send_waiting.store(false, Ordering::Release);
                self.shared.send_waker.lock().unwrap().take();
                continue;
            }
            return Poll::Pending;
        }
    }

    pub(crate) fn poll_send_data(
        &mut self,
        context: &mut Context<'_>,
        payload: &mut Option<IoBuf>,
        end_stream: bool,
    ) -> Poll<Result<(), SendStreamError>> {
        loop {
            let data = payload.take().expect("pending H2 DATA must retain its payload");
            match self.send_data(data, end_stream) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(SendStreamError::Full(data)) => *payload = Some(data),
                Err(error) => return Poll::Ready(Err(error)),
            }

            *self.shared.send_waker.lock().unwrap() = Some(context.waker().clone());
            self.shared.send_waiting.store(true, Ordering::Release);

            // The consumer may have freed capacity immediately before waiter
            // publication. Recheck after publishing to avoid a lost wakeup.
            if !self.shared.outbound().is_full() {
                self.shared.send_waiting.store(false, Ordering::Release);
                self.shared.send_waker.lock().unwrap().take();
                continue;
            }
            return Poll::Pending;
        }
    }

    pub(crate) fn poll_send_headers(
        &mut self,
        context: &mut Context<'_>,
        headers: &mut Option<HeaderBlock>,
        end_stream: bool,
    ) -> Poll<Result<(), SendHeadersError>> {
        loop {
            let block = headers.take().expect("pending H2 HEADERS must retain its block");
            match self.send_headers(block, end_stream) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(SendHeadersError::Full(block)) => *headers = Some(block),
                Err(error) => return Poll::Ready(Err(error)),
            }

            *self.shared.send_waker.lock().unwrap() = Some(context.waker().clone());
            self.shared.send_waiting.store(true, Ordering::Release);
            if !self.shared.outbound().is_full() {
                self.shared.send_waiting.store(false, Ordering::Release);
                self.shared.send_waker.lock().unwrap().take();
                continue;
            }
            return Poll::Pending;
        }
    }
}

impl H2StreamCancel {
    pub(crate) fn trace_id(&self) -> u32 {
        self.stream_id.as_u32()
    }

    pub(crate) fn cancel(&self) {
        let Some(connection) = H2Connection::resource_pool().get(self.connection) else {
            return;
        };
        H2Connection::request_stream_close(connection, StreamClose::Cancel(self.stream_id));
    }
}

fn should_abandon_stream(state: u8) -> bool {
    state & STREAM_FAILED == 0
        && (state & STREAM_REMOTE_CLOSED == 0
            || state & (STREAM_SEND_CLOSED | STREAM_LOCAL_CLOSED) == 0)
}

impl H2RecvStream {
    #[cfg(test)]
    pub(crate) fn id(&self) -> StreamId {
        self.shared.id
    }

    pub(crate) fn recv(&mut self) -> RecvEventFuture<'_> {
        RecvEventFuture { stream: self }
    }

    pub(crate) fn set_cancellation(&mut self, cancellation: CancellationToken) {
        let failed = self.shared.state.load(Ordering::Acquire) & STREAM_FAILED != 0;
        if failed {
            cancellation.cancel();
            return;
        }
        *self.shared.cancellation.lock().unwrap() = Some(cancellation.clone());
        if self.shared.state.load(Ordering::Acquire) & STREAM_FAILED != 0 {
            self.shared.cancellation.lock().unwrap().take();
            cancellation.cancel();
        }
    }
}

impl Future for RecvEventFuture<'_> {
    type Output = Result<Option<ReceivedEvent>, RecvStreamError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let shared = &self.stream.shared;
        if let Some(event) = shared.pop_inbound() {
            return Poll::Ready(Ok(Some(event)));
        }
        let state = shared.state.load(Ordering::Acquire);
        if state & STREAM_FAILED != 0 {
            return Poll::Ready(Err(shared
                .recv_failure
                .lock()
                .unwrap()
                .unwrap_or(RecvStreamError::ConnectionClosed)));
        }
        if state & STREAM_REMOTE_CLOSED != 0 {
            if let Some(event) = shared.pop_inbound() {
                return Poll::Ready(Ok(Some(event)));
            }
            return Poll::Ready(Ok(None));
        }

        *shared.recv_waker.lock().unwrap() = Some(context.waker().clone());
        if let Some(event) = shared.pop_inbound() {
            shared.recv_waker.lock().unwrap().take();
            return Poll::Ready(Ok(Some(event)));
        }
        let state = shared.state.load(Ordering::Acquire);
        if state & STREAM_FAILED != 0 {
            shared.recv_waker.lock().unwrap().take();
            Poll::Ready(Err(shared
                .recv_failure
                .lock()
                .unwrap()
                .unwrap_or(RecvStreamError::ConnectionClosed)))
        } else if state & STREAM_REMOTE_CLOSED != 0 {
            shared.recv_waker.lock().unwrap().take();
            match shared.pop_inbound() {
                Some(event) => Poll::Ready(Ok(Some(event))),
                None => Poll::Ready(Ok(None)),
            }
        } else {
            Poll::Pending
        }
    }
}

impl OpenCompletion {
    fn complete(&self, result: Result<H2Stream, OpenStreamError>) {
        if self.is_canceled() {
            return;
        }
        *self.result.lock().unwrap() = Some(result);
        if let Some(waker) = self.waker.lock().unwrap().take() {
            waker.wake();
        }
    }

    fn is_canceled(&self) -> bool {
        self.canceled.load(Ordering::Acquire)
    }
}

impl Drop for OpenStreamFuture {
    fn drop(&mut self) {
        self.completion.canceled.store(true, Ordering::Release);
    }
}

impl Future for OpenStreamFuture {
    type Output = Result<H2Stream, OpenStreamError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(result) = self.completion.result.lock().unwrap().take() {
            return Poll::Ready(result);
        }
        *self.completion.waker.lock().unwrap() = Some(context.waker().clone());
        match self.completion.result.lock().unwrap().take() {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    }
}

fn h2_connection_id(raw: u64) -> ResourceId<H2Connection> {
    ResourceId::from_parts(raw as u32, (raw >> 32) as u32)
}

#[cfg(test)]
mod tests;
