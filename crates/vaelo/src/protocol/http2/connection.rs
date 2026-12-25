// SPDX-License-Identifier: Apache-2.0

//! HTTP/2 connection and first-class stream primitives.
//!
//! One reader, one protocol owner and one socket writer per connection.
//! The protocol owner may prepare the next batch while a socket write is in
//! flight. Producers publish immutable commands; receive metadata is published
//! before the corresponding request or response is delivered.

use std::cell::UnsafeCell;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::io::{self, IoSlice};
use std::mem::MaybeUninit;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};

use bytes::{Buf, BufMut};
use crossbeam_queue::{ArrayQueue, SegQueue};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

mod reader;
mod send;
pub(crate) use reader::H2Reader;
use send::{SocketQueue, WriteBatch};

use super::frame::{self, FrameFlags, FrameHeader, FrameKind, StreamId};
use super::hpack::{HeaderBlock, HpackConfig, HpackDecoder, HpackEncoder};
use super::settings::Settings;
use super::{CLIENT_PREFACE, ErrorCode, Frame};
use crate::buffer::UnpublishedIoBuf;
use crate::protocol::grpc::client::UnaryReceiver;
use crate::runtime::profile::h2::{Step, Timeline};
use crate::runtime::profile::{self, ProfileEvent};
use crate::runtime::sched::register_waker;
use crate::transport::tcp::TcpSocket;
use crate::{IoBuf, IoBufBuilder, Resource, ResourceId, StaticResource, Transport};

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
const STREAM_CAN_DETACH: u8 = 1 << 6;
const STREAM_DETACHED: u8 = 1 << 7;
const SEND_ENDPOINT_DROPPED: u8 = 1 << 0;
const RECV_ENDPOINT_DROPPED: u8 = 1 << 1;

const OUTBOUND_ITEMS: usize = 32;
const INBOUND_HEADER_ITEMS: usize = 4;
#[cfg(test)]
const ACCEPTED_STREAMS: usize = 1024;
// Bound buffered wire bytes so a connection yields without command/stream
// quotas.
const WRITE_BYTES: usize = 256 * 1024;
const RETIRE_BATCH_QUEUE_LIMIT: usize = 8;
const RETIRE_BATCH_STREAM_LIMIT: usize = 128;
// Bound the extra copy for compact direct sends, including all frame headers.
const MAX_PACKED_BYTES: usize = 8 * 1024;
// Both platforms accept up to 1024 iovecs in one writev.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const WRITEV_SLICES: usize = 1024;
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
const WRITEV_SLICES: usize = 64;
const READV_SLICES: usize = 16;
const INITIAL_WINDOW_SIZE: i64 = 65_535;
const MAX_WINDOW_SIZE: i64 = 0x7fff_ffff;
const DEFAULT_LOCAL_MAX_FRAME_SIZE: u32 = 64 * 1024;
const DEFAULT_LOCAL_STREAM_WINDOW: u32 = 4 * 1024 * 1024;
const DEFAULT_LOCAL_CONNECTION_WINDOW: u32 = 64 * 1024 * 1024;
#[cfg(test)]
const LOCAL_CONNECTION_RECV_WINDOW: usize = DEFAULT_LOCAL_CONNECTION_WINDOW as usize;
#[cfg(test)]
const CONNECTION_WINDOW_UPDATE_THRESHOLD: usize = LOCAL_CONNECTION_RECV_WINDOW / 2;
#[cfg(test)]
const STREAM_WINDOW_UPDATE_THRESHOLD: usize = DEFAULT_LOCAL_STREAM_WINDOW as usize / 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Http2Options {
    max_frame_size: u32,
    stream_window_size: u32,
    connection_window_size: u32,
}

impl Default for Http2Options {
    fn default() -> Self {
        Self {
            max_frame_size: DEFAULT_LOCAL_MAX_FRAME_SIZE,
            stream_window_size: DEFAULT_LOCAL_STREAM_WINDOW,
            connection_window_size: DEFAULT_LOCAL_CONNECTION_WINDOW,
        }
    }
}

impl Http2Options {
    pub fn max_frame_size(mut self, size: u32) -> Self {
        assert!((frame::DEFAULT_MAX_FRAME_SIZE..=frame::MAX_FRAME_SIZE).contains(&size));
        self.max_frame_size = size;
        self
    }

    pub fn stream_window_size(mut self, size: u32) -> Self {
        assert!(size <= MAX_WINDOW_SIZE as u32);
        self.stream_window_size = size;
        self
    }

    pub fn connection_window_size(mut self, size: u32) -> Self {
        assert!(size <= MAX_WINDOW_SIZE as u32);
        self.connection_window_size = size;
        self
    }

    pub(crate) fn max_frame_size_value(self) -> u32 {
        self.max_frame_size
    }

    pub(crate) fn stream_window_size_value(self) -> u32 {
        self.stream_window_size
    }

    pub(crate) fn connection_window_size_value(self) -> u32 {
        self.connection_window_size
    }
}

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
    pub http2: Http2Options,
}

/// A physical HTTP/2 connection bound to exactly one TCP socket generation.
///
/// `writer` is protected by `writer_owned`. Receive state lives in H2Reader.
/// The first submitter advances the protocol. The socket owner takes
/// its batch by value, outside both the protocol owner and the queue mutex.
#[derive(StaticResource)]
pub(crate) struct H2Connection {
    id: AtomicU64,
    role: ConnectionRole,
    timeline: Timeline,
    state: AtomicU8,
    writer_owned: AtomicBool,
    multiplexed: AtomicBool,
    detached_unary: AtomicUsize,
    wait_open_credit: AtomicBool,
    socket_queue: Mutex<SocketQueue>,
    runtime: tokio::runtime::Handle,
    notified: AtomicBool,
    waiting_peer_batch: AtomicBool,
    packed_resets: OnceLock<Mutex<HashSet<StreamId>>>,
    commands: SegQueue<ConnectionCommand>,
    registered_peer_high: AtomicU32,
    packed_outbound: OnceLock<Box<SegQueue<PackedResponse>>>,
    #[cfg(test)]
    accepted_streams: ArrayQueue<AcceptedStream>,
    ready_credits: OnceLock<Box<SegQueue<Resource<H2StreamShared>>>>,
    recv_consumed: AtomicUsize,
    stream_window_update_threshold: usize,
    connection_window_update_threshold: usize,
    credit_notified: AtomicBool,
    socket: Resource<TcpSocket>,
    writer: UnsafeCell<H2WriterCore>,
    reader_commands: SegQueue<ReaderCommand>,
    reader_notify: Notify,
    #[cfg(test)]
    accepted_notify: Notify,
}

// Every mutation of H2WriterCore is guarded by the writer ownership flag.
// Queues and stream publication state provide their own synchronization.
unsafe impl Send for H2Connection {}
unsafe impl Sync for H2Connection {}

struct H2WriterCore {
    role: ConnectionRole,
    timeline: Timeline,
    next_local_stream_id: u32,
    next_wire_stream_id: u32,
    last_peer_stream_id: u32,
    // Highest locally initiated stream whose opening headers entered the wire
    // batch. Allocating/canceling a stream alone does not leave the idle state.
    last_local_stream_id: u32,
    streams: HashMap<StreamId, Resource<H2StreamShared>>,
    ready_streams: VecDeque<Resource<H2StreamShared>>,
    ready_packed: VecDeque<PackedResponse>,
    packed_retired: smallvec::SmallVec<[StreamId; 4]>,
    terminal_streams: VecDeque<StreamId>,
    pending_opens: VecDeque<PendingOpen>,
    pending_peer_batch: Option<Arc<PeerBatch>>,
    control_frames: VecDeque<Frame>,
    batch: WriteBatch,
    write_limit: usize,
    peer_settings: Settings,
    hpack_encoder: HpackEncoder,
    peer_goaway_last_stream_id: Option<StreamId>,
    connection_send_window: i64,
}

enum StreamClose {
    EndpointsDropped(StreamId),
    Cancel(StreamId, Option<ResourceId<H2StreamShared>>),
    CancelPacked(StreamId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg(any(test, feature = "profile"))]
enum WriteClass {
    Application,
    Control,
}

struct WriteSegment {
    header: Option<WriteHeader>,
    payload: IoBuf,
    _retired_stream: Option<Resource<H2StreamShared>>,
    #[cfg(any(test, feature = "profile"))]
    class: WriteClass,
    #[cfg(feature = "profile")]
    terminal_stream: Option<u32>,
}

struct WriteHeader {
    bytes: [u8; frame::FRAME_HEADER_LEN],
    pos: u8,
}

struct HeaderContinuation {
    stream_id: StreamId,
    block: IoBuf,
    end_stream: bool,
    discard: bool,
}

struct StreamSendState {
    send_window: i64,
    progress: SendProgress,
    remote_closed: bool,
    failed: bool,
    packed_send_completed: bool,
}

#[derive(Default)]
enum SendProgress {
    #[default]
    Idle,
    Initial(H2DirectSend),
    Remainder {
        data: DataRemainder,
        trailers: Option<SendHeaders>,
    },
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
    PreparePeers(Arc<PeerBatch>),
    Read(WriterMeta),
    SendComplete(Resource<H2StreamShared>, H2DirectSend),
    Ready(Resource<H2StreamShared>),
    CloseStream(StreamClose),
    Close,
}

type PackedResponse = (Resource<H2StreamShared>, PackedUnary);

enum WriterMeta {
    PeerOpen(Resource<H2StreamShared>),
    PeerOpenBatch(Vec<Resource<H2StreamShared>>),
    CancelPackedPeer(StreamId),
    PeerEnd(StreamId),
    Incoming(Frame),
    Outgoing(Frame),
    Reset(StreamId, ErrorCode),
    ResetDetached(Resource<H2StreamShared>),
    Error(RecvStreamError),
}

type PreparedPeers = Vec<(StreamId, Option<Resource<H2StreamShared>>)>;

#[derive(Default)]
struct PeerBatch {
    state: Mutex<PeerBatchState>,
}

#[derive(Default)]
enum PeerBatchState {
    #[default]
    Preparing,
    Ready(PreparedPeers),
    Canceled,
}

impl PeerBatch {
    fn publish(&self, peers: PreparedPeers) -> bool {
        let mut state = self.state.lock().unwrap();
        if matches!(*state, PeerBatchState::Canceled) {
            return false;
        }
        *state = PeerBatchState::Ready(peers);
        true
    }

    fn take(&self) -> Option<PreparedPeers> {
        let mut state = self.state.lock().unwrap();
        if matches!(*state, PeerBatchState::Ready(_))
            && let PeerBatchState::Ready(peers) = std::mem::take(&mut *state)
        {
            return Some(peers);
        }
        None
    }

    fn cancel(&self, error: RecvStreamError) {
        let state = std::mem::replace(&mut *self.state.lock().unwrap(), PeerBatchState::Canceled);
        if let PeerBatchState::Ready(peers) = state {
            for (_, stream) in peers {
                if let Some(stream) = stream {
                    stream.fail_receiver(error);
                }
            }
        }
    }
}

enum ReaderCommand {
    Register(Resource<H2StreamShared>, Option<UnaryReceiver>),
    RegisterPackedBatch(Vec<(StreamId, UnaryReceiver)>),
    CancelPacked(StreamId),
    LocalOpened(u32),
    Retire(StreamId),
    RetireBatch(smallvec::SmallVec<[StreamId; 4]>),
    Fail(StreamId, RecvStreamError),
    Close(RecvStreamError),
}

pub(crate) enum PendingOpen {
    #[cfg(test)]
    Future(Arc<OpenCompletion>),
    Unary(H2UnaryOpen),
    Handoff(H2StreamHandoff),
}

/// One-shot stream-open callback used by streaming RPCs. Unlike
/// `H2UnaryOpen`, ownership of the complete stream is transferred to the
/// application and subsequent inbound events use the stream's bounded queue.
pub(crate) struct H2StreamHandoff {
    token: u64,
    active: fn(u64) -> bool,
    opened: fn(u64, H2Stream),
    rejected: fn(u64, OpenStreamError),
    release: fn(u64),
}

pub(crate) struct H2UnaryOpen {
    pub(crate) request: H2UnaryRequest,
    pub(crate) receiver: UnaryReceiver,
}

/// The client open queue needs no space for response trailers.
pub(crate) enum H2UnaryRequest {
    Parts { headers: IoBuf, body: IoBuf },
    Packed(PackedUnary),
}

impl H2UnaryRequest {
    fn into_send(self) -> H2DirectSend {
        match self {
            Self::Parts { headers, body } => H2DirectSend::encoded(headers, Some(body), None),
            Self::Packed(packed) => H2DirectSend::packed(packed),
        }
    }
}

pub(crate) enum SendHeaders {
    Fields(HeaderBlock),
    /// A block prepared without connection dynamic-table references or updates.
    Encoded {
        block: IoBuf,
        has_pseudo: bool,
    },
}

impl From<HeaderBlock> for SendHeaders {
    fn from(headers: HeaderBlock) -> Self {
        Self::Fields(headers)
    }
}

impl SendHeaders {
    fn has_pseudo(&self) -> bool {
        match self {
            Self::Fields(headers) => headers.pseudo.has_fields(),
            Self::Encoded { has_pseudo, .. } => *has_pseudo,
        }
    }

    fn encode(self, encoder: &mut HpackEncoder) -> Result<IoBuf, super::H2Error> {
        match self {
            Self::Fields(headers) => encoder.encode(&headers),
            Self::Encoded { block, .. } => Ok(encoder.prepend_updates(block)),
        }
    }
}

/// The H2 owner consumes a complete send directly, without a streaming mailbox.
pub(crate) struct H2DirectSend(DirectSend);

enum DirectSend {
    Packed(PackedUnary),
    Encoded {
        blocks: IoBuf,
        payload: Option<IoBuf>,
        // The writer separates the encoded blocks at this range boundary.
        trailers_at: Option<usize>,
    },
    Fields {
        headers: HeaderBlock,
        payload: Option<IoBuf>,
        trailers: Option<HeaderBlock>,
    },
}

struct DirectParts {
    headers: SendHeaders,
    payload: Option<IoBuf>,
    trailers: Option<SendHeaders>,
}

impl H2DirectSend {
    pub(crate) fn encoded(
        mut headers: IoBuf,
        payload: Option<IoBuf>,
        trailers: Option<IoBuf>,
    ) -> Self {
        let trailers_at = trailers.map(|mut trailers| {
            let offset = headers.len();
            headers.append_movable(&mut trailers);
            offset
        });
        Self(DirectSend::Encoded { blocks: headers, payload, trailers_at })
    }

    pub(crate) fn packed(unary: PackedUnary) -> Self {
        Self(DirectSend::Packed(unary))
    }
}

/// A small complete send whose payloads already occupy their wire positions.
/// The frame header slots remain private until stream ID assignment.
pub(crate) struct PackedUnary {
    wire: UnpublishedIoBuf,
    headers_len: usize,
    pub(crate) data_len: usize,
    trailers: Option<usize>,
    wire_stream_id: StreamId,
}

impl PackedUnary {
    fn fits(&self, core: &H2WriterCore, stream_window: i64) -> bool {
        let window = stream_window.min(core.connection_send_window).max(0) as usize;
        self.data_len <= window
            && self.wire.len() <= MAX_PACKED_BYTES
            && (!self.wire_stream_id.is_connection() || self.wire.is_contiguous())
            && !core.hpack_encoder.has_pending_update()
    }

    pub(crate) fn encode<E>(
        headers: &[u8],
        data_len: usize,
        trailers: Option<&[u8]>,
        write_data: impl FnOnce(&mut IoBufBuilder) -> Result<(), E>,
    ) -> Option<Result<Self, E>> {
        const ZERO_HEADER: [u8; frame::FRAME_HEADER_LEN] = [0; frame::FRAME_HEADER_LEN];
        let overhead = 2 * frame::FRAME_HEADER_LEN
            + headers.len()
            + trailers.map_or(0, |block| frame::FRAME_HEADER_LEN + block.len());
        if overhead.saturating_add(data_len) > MAX_PACKED_BYTES {
            return None;
        }
        let mut wire = IoBufBuilder::with_contiguous_prefix(overhead + data_len);
        wire.put_slice(&ZERO_HEADER);
        wire.put_slice(headers);
        wire.put_slice(&ZERO_HEADER);
        let data_start = wire.len();
        if let Err(error) = write_data(&mut wire) {
            return Some(Err(error));
        }
        let data_len = wire.len() - data_start;
        if let Some(trailers) = trailers {
            wire.put_slice(&ZERO_HEADER);
            wire.put_slice(trailers);
        }
        Some(Ok(Self {
            wire: wire.finish_unpublished(),
            headers_len: headers.len(),
            data_len,
            trailers: trailers.map(<[u8]>::len),
            wire_stream_id: StreamId::CONNECTION,
        }))
    }

    pub(crate) fn into_payload(self) -> IoBuf {
        let mut wire = self.wire.into_iobuf();
        wire.consume(2 * frame::FRAME_HEADER_LEN + self.headers_len);
        wire.split_to(self.data_len)
    }

    fn into_parts(self) -> DirectParts {
        let mut wire = self.wire.into_iobuf();
        wire.consume(frame::FRAME_HEADER_LEN);
        let headers =
            SendHeaders::Encoded { block: wire.split_to(self.headers_len), has_pseudo: true };
        wire.consume(frame::FRAME_HEADER_LEN);
        let payload = Some(wire.split_to(self.data_len));
        let trailers = self.trailers.map(|_| {
            wire.consume(frame::FRAME_HEADER_LEN);
            SendHeaders::Encoded { block: wire, has_pseudo: false }
        });
        DirectParts { headers, payload, trailers }
    }

    fn stamp(&mut self, id: StreamId) {
        let mut offset = 0;
        let wire = self.wire.contiguous_bytes_mut();
        let mut patch = |length: usize, kind, flags| {
            let header = wire[offset..].first_chunk_mut().expect("reserved HTTP/2 frame header");
            FrameHeader {
                length: length as u32,
                kind,
                flags: FrameFlags::new(flags),
                stream_id: id,
            }
            .encode_into(header);
            offset += frame::FRAME_HEADER_LEN + length;
        };
        patch(self.headers_len, FrameKind::Headers, FrameFlags::END_HEADERS);
        patch(
            self.data_len,
            FrameKind::Data,
            if self.trailers.is_some() { 0 } else { FrameFlags::END_STREAM },
        );
        if let Some(trailers) = self.trailers {
            patch(trailers, FrameKind::Headers, FrameFlags::END_HEADERS | FrameFlags::END_STREAM);
        }
        self.wire_stream_id = id;
    }

    fn finish(mut self, id: StreamId) -> IoBuf {
        if self.wire_stream_id.is_connection() {
            self.stamp(id);
        }
        debug_assert_eq!(self.wire_stream_id, id);
        self.wire.into_iobuf()
    }
}

fn pack_contiguous(
    headers: &IoBuf,
    payload: &IoBuf,
    trailers: Option<&SendHeaders>,
) -> Option<PackedUnary> {
    let trailers = match trailers {
        None => None,
        Some(SendHeaders::Encoded { block, .. }) if block.chunk().len() == block.len() => {
            Some(block.chunk())
        }
        Some(_) => return None,
    };
    if headers.chunk().len() != headers.len() {
        return None;
    }
    PackedUnary::encode(headers.chunk(), payload.len(), trailers, |wire| {
        for chunk in payload.chunks() {
            wire.put_slice(chunk);
        }
        Ok::<_, std::convert::Infallible>(())
    })
    .map(Result::unwrap)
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
    Headers { headers: SendHeaders, end_stream: bool },
    Data { payload: IoBuf, end_stream: bool },
}

pub(crate) struct ReceivedData {
    pub payload: IoBuf,
    pub end_stream: bool,
    credit: Option<FlowCredit>,
}

impl ReceivedData {
    pub(crate) fn into_parts(self) -> (IoBuf, bool) {
        (self.payload, self.end_stream)
    }

    pub(crate) fn into_parts_with_credit(self) -> (IoBuf, bool, Option<FlowCredit>) {
        (self.payload, self.end_stream, self.credit)
    }
}

pub(crate) struct FlowCredit {
    connection: ResourceId<H2Connection>,
    stream: ResourceId<H2StreamShared>,
    bytes: NonZeroUsize,
}

impl FlowCredit {
    fn new(
        connection: ResourceId<H2Connection>,
        stream: ResourceId<H2StreamShared>,
        bytes: usize,
    ) -> Option<Self> {
        Some(Self { connection, stream, bytes: NonZeroUsize::new(bytes)? })
    }

    fn merge(&mut self, other: Self) {
        debug_assert_eq!(self.connection, other.connection);
        debug_assert_eq!(self.stream, other.stream);
        self.bytes =
            self.bytes.checked_add(other.bytes.get()).expect("inbound flow credit overflow");
        // The other token's bytes are now returned by this token's destructor.
        std::mem::forget(other);
    }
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
    io: OnceLock<Box<StreamIo>>,
    recv_failure: Mutex<Option<RecvStreamError>>,
    cancellation: Mutex<StreamCancellation>,
    recv_consumed: AtomicUsize,
    credit_ready: AtomicBool,
    send: UnsafeCell<StreamSendState>,
}

enum StreamCancellation {
    Unbound,
    Bound(CancellationToken),
    Canceled,
}

struct StreamIo {
    send_waiting: AtomicBool,
    send_waker: Mutex<Option<Waker>>,
    outbound: OnceLock<Box<ArrayQueue<OutboundItem>>>,
    inbound_slots: Mutex<InboundSlots>,
    inbound_headers: OnceLock<Box<ArrayQueue<ReceivedHeader>>>,
    recv_waker: Mutex<Option<Waker>>,
}

// `send` is accessed only while the parent writer ownership flag is held.
// Producers interact exclusively through atomics and concurrent queues.
unsafe impl Send for H2StreamShared {}
unsafe impl Sync for H2StreamShared {}

/// First-class HTTP/2 stream. Splitting it produces exactly one send half and
/// one receive half; neither half is cloneable.
pub(crate) struct H2Stream {
    endpoints: Option<(Resource<H2StreamShared>, Resource<H2Connection>)>,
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
    target: StreamCancelTarget,
}

#[derive(Clone, Copy)]
enum StreamCancelTarget {
    Stream,
    Detachable(ResourceId<H2StreamShared>),
    // Packed client opens register with the reader before they reach the wire.
    // Cancellation for those opens follows the same reader command queue.
    Packed,
}

pub(crate) struct H2RecvStream {
    shared: Resource<H2StreamShared>,
    // Keeps the parent connection alive for the lifetime of the receive half.
    _connection: Resource<H2Connection>,
}

pub(crate) struct RetiredH2Stream {
    _stream: Resource<H2StreamShared>,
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
    Closed(SendHeaders),
    AlreadySent(SendHeaders),
    Full(SendHeaders),
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum SendBatchError {
    Closed,
    HeadersAlreadySent,
    InvalidTrailers,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum RecvStreamError {
    ConnectionClosed,
    ResourceExhausted,
    ProtocolError,
    CompressionError,
    Reset(u32),
    UnprocessedByPeer(u32),
}

pub(crate) struct RecvEventFuture<'a> {
    stream: &'a mut H2RecvStream,
}

#[cfg(test)]
pub(crate) struct OpenCompletion {
    result: Mutex<Option<Result<H2Stream, OpenStreamError>>>,
    waker: Mutex<Option<Waker>>,
    canceled: AtomicBool,
}

#[cfg(test)]
pub(crate) struct OpenStreamFuture {
    completion: Arc<OpenCompletion>,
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

impl PendingOpen {
    fn is_active(&self) -> bool {
        match self {
            #[cfg(test)]
            Self::Future(completion) => !completion.is_canceled(),
            Self::Unary(open) => open.receiver.is_active(),
            Self::Handoff(handoff) => handoff.is_active(),
        }
    }

    fn fail(self, error: OpenStreamError) {
        match self {
            #[cfg(test)]
            Self::Future(completion) => completion.complete(Err(error)),
            Self::Unary(open) => open.receiver.reject(error),
            Self::Handoff(handoff) => handoff.reject(error),
        }
    }
}

enum DriveOutcome {
    Idle,
    More,

    Closed,
}

impl H2Connection {
    #[cfg(test)]
    pub(crate) fn new(role: ConnectionRole, socket: Resource<TcpSocket>) -> Resource<Self> {
        Self::try_new_with_options(role, socket, Http2Options::default())
            .expect("test HTTP/2 connection allocation must succeed")
    }

    #[cfg(test)]
    pub(crate) fn new_with_options(
        role: ConnectionRole,
        socket: Resource<TcpSocket>,
        http2: Http2Options,
    ) -> Resource<Self> {
        Self::try_new_with_options(role, socket, http2)
            .expect("test HTTP/2 connection allocation must succeed")
    }

    pub(crate) fn try_new_with_options(
        role: ConnectionRole,
        socket: Resource<TcpSocket>,
        http2: Http2Options,
    ) -> Result<Resource<Self>, RecvStreamError> {
        let (connection, reader) = Self::with_input(role, socket, IoBuf::new(), None, http2)?;
        Self::start_reader(reader);
        Ok(connection)
    }

    fn resource(&self) -> Option<Resource<Self>> {
        Self::resource_pool().get(h2_connection_id(self.id.load(Ordering::Acquire)))
    }

    fn resource_id(&self) -> ResourceId<Self> {
        h2_connection_id(self.id.load(Ordering::Acquire))
    }

    pub(crate) fn fail_compression(&self) {
        self.commands
            .push(ConnectionCommand::Read(WriterMeta::Error(RecvStreamError::CompressionError)));
        self.defer_writer();
    }

    fn mark_work(&self) {
        self.notified.store(true, Ordering::SeqCst);
    }

    /// The server session supplies the reader for this connection.
    pub(crate) fn new_server(
        socket: Resource<TcpSocket>,
        input: IoBuf,
        limits: H2ServerLimits,
    ) -> Result<(Resource<Self>, H2Reader), RecvStreamError> {
        let http2 = limits.http2;
        Self::with_input(ConnectionRole::Server, socket, input, Some(limits), http2)
    }

    fn with_input(
        role: ConnectionRole,
        socket: Resource<TcpSocket>,
        mut input: IoBuf,
        server_limits: Option<H2ServerLimits>,
        http2: Http2Options,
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
                _retired_stream: None,
                header: None,
                payload,
                #[cfg(any(test, feature = "profile"))]
                class: WriteClass::Control,
                #[cfg(feature = "profile")]
                terminal_stream: None,
            });
        }
        let mut local_settings = Settings {
            initial_window_size: http2.stream_window_size_value(),
            max_frame_size: http2.max_frame_size_value(),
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
            http2.connection_window_size_value().saturating_sub(INITIAL_WINDOW_SIZE as u32),
        ));
        let connection = Self::resource_pool()
            .acquire_with_init(|| Self {
                id: AtomicU64::new(NULL_ID),
                role,
                timeline: Timeline::new(role == ConnectionRole::Server),
                state: AtomicU8::new(CONNECTION_OPEN),
                writer_owned: AtomicBool::new(false),
                multiplexed: AtomicBool::new(false),
                detached_unary: AtomicUsize::new(0),
                wait_open_credit: AtomicBool::new(false),
                socket_queue: Mutex::new(SocketQueue::new(WRITE_BYTES)),
                runtime: tokio::runtime::Handle::current(),
                notified: AtomicBool::new(false),
                waiting_peer_batch: AtomicBool::new(false),
                packed_resets: OnceLock::new(),
                commands: SegQueue::new(),
                registered_peer_high: AtomicU32::new(0),
                packed_outbound: OnceLock::new(),
                #[cfg(test)]
                accepted_streams: ArrayQueue::new(ACCEPTED_STREAMS),
                ready_credits: OnceLock::new(),
                recv_consumed: AtomicUsize::new(0),
                stream_window_update_threshold: (http2.stream_window_size_value() as usize / 2)
                    .max(1),
                connection_window_update_threshold: (http2.connection_window_size_value() as usize
                    / 2)
                .max(1),
                credit_notified: AtomicBool::new(false),
                socket,
                writer: UnsafeCell::new(H2WriterCore {
                    role,
                    timeline: Timeline::new(role == ConnectionRole::Server),
                    next_local_stream_id,
                    next_wire_stream_id: next_local_stream_id,
                    last_peer_stream_id: 0,
                    last_local_stream_id: 0,
                    streams: HashMap::new(),
                    ready_streams: VecDeque::new(),
                    ready_packed: VecDeque::new(),
                    packed_retired: smallvec::SmallVec::new(),
                    terminal_streams: VecDeque::new(),
                    pending_opens: VecDeque::new(),
                    pending_peer_batch: None,
                    control_frames,
                    batch: WriteBatch { bytes: write_bytes, segments: write_segments },
                    write_limit: WRITE_BYTES,
                    peer_settings: Settings::default(),
                    hpack_encoder: HpackEncoder::new(HpackConfig::default()),
                    peer_goaway_last_stream_id: None,
                    connection_send_window: INITIAL_WINDOW_SIZE,
                }),
                reader_commands: SegQueue::new(),
                reader_notify: Notify::new(),
                #[cfg(test)]
                accepted_notify: Notify::new(),
            })
            .map_err(|_| RecvStreamError::ResourceExhausted)?;
        connection.id.store(connection.id().as_u64(), Ordering::Release);
        log::debug!(
            "HTTP/2 connection opened: socket={}, role={role:?}",
            connection.socket.id().as_u64()
        );
        Self::try_drive(connection.clone());
        let reader =
            H2Reader::new(connection.clone(), role, input, hpack_config, server_limits, http2);

        Ok((connection, reader))
    }

    #[cfg(test)]
    pub(crate) fn try_accept_stream(&self) -> Option<AcceptedStream> {
        if self.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return None;
        }
        self.accepted_streams.pop()
    }

    #[cfg(test)]
    pub(crate) fn open_stream(&self) -> OpenStreamFuture {
        let completion = Arc::new(OpenCompletion {
            result: Mutex::new(None),
            waker: Mutex::new(None),
            canceled: AtomicBool::new(false),
        });
        if self.publish_open(PendingOpen::Future(completion.clone())).is_ok()
            && let Some(connection) = self.resource()
        {
            Self::try_drive(connection);
        }
        OpenStreamFuture { completion }
    }

    pub(crate) fn publish_open(&self, open: PendingOpen) -> Result<(), OpenStreamError> {
        let error = match self.state.load(Ordering::Acquire) {
            CONNECTION_OPEN => {
                self.commands.push(ConnectionCommand::OpenStream(open));
                return Ok(());
            }
            CONNECTION_DRAINING => OpenStreamError::ConnectionDraining,
            _ => OpenStreamError::ConnectionClosed,
        };
        open.fail(error);
        Err(error)
    }

    pub(crate) fn drive_published(&self) {
        if self.multiplexed.load(Ordering::Relaxed) {
            self.defer_writer();
            return;
        }
        if let Some(connection) = self.resource() {
            Self::try_drive(connection);
        }
    }

    // Never run arbitrary write work on the reader or from a TCP callback.
    fn defer_writer(&self) {
        // Command publication (SegQueue's tail update) and explicit work
        // notification precede this SC load. If it sees the active owner,
        // that owner's SC release and work check follow the publication.
        if !self.writer_owned.load(Ordering::SeqCst)
            && self
                .writer_owned
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            let connection = self.resource().expect("live connection");
            self.runtime.spawn(async move {
                // Give a small multiplexed batch a turn for other producers to
                // join it. An existing backlog is enough work to start now.
                if connection.multiplexed.load(Ordering::Relaxed) && connection.commands.len() < 16
                {
                    tokio::task::yield_now().await;
                }
                Self::drive_owned(connection)
            });
        }
    }

    pub(crate) fn is_accepting_streams(&self) -> bool {
        self.state.load(Ordering::Acquire) == CONNECTION_OPEN
    }

    pub(crate) fn close(&self) {
        if self.state.swap(CONNECTION_CLOSED, Ordering::AcqRel) == CONNECTION_CLOSED {
            return;
        }
        self.commands.push(ConnectionCommand::Close);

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

    fn try_drive(connection: Resource<Self>) -> bool {
        let acquire_time = connection.timeline.scope(Step::WriteOwnerAcquire);
        // The losing RMW publishes the preceding enqueue to the releasing
        // owner. A producer arriving after release becomes the next owner.
        if connection.writer_owned.swap(true, Ordering::SeqCst) {
            return false;
        }
        drop(acquire_time);
        Self::drive_owned(connection);
        true
    }

    fn drive_owned(connection: Resource<Self>) {
        let (outcome, send) = {
            // SAFETY: the protocol owner uniquely owns core until the release below.
            let core = unsafe { &mut *connection.writer.get() };
            let outcome = connection.drive_core(core);
            let send = match outcome {
                DriveOutcome::Closed => None,
                _ => {
                    connection.publish_batch(&mut core.batch, matches!(outcome, DriveOutcome::More))
                }
            };
            connection.multiplexed.store(connection.active_streams(core) > 1, Ordering::Relaxed);
            (outcome, send)
        };

        connection.writer_owned.store(false, Ordering::SeqCst);
        match outcome {
            DriveOutcome::Idle | DriveOutcome::More => {
                if connection.has_immediate_work() {
                    connection.defer_writer();
                }
                if let Some(batch) = send {
                    connection.write_batches(batch);
                }
            }
            DriveOutcome::Closed => {
                connection.fail_queued_commands();
                #[cfg(test)]
                while connection.accepted_streams.pop().is_some() {}
                connection.notify_reader(ReaderCommand::Close(RecvStreamError::ConnectionClosed));
                #[cfg(test)]
                connection.accepted_notify.notify_waiters();
            }
        }
    }

    fn drive_core(&self, core: &mut H2WriterCore) -> DriveOutcome {
        let _turn = core.timeline.scope(Step::WriteOwnerTurn);
        if self.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            self.close_core(core, RecvStreamError::ConnectionClosed);
            return DriveOutcome::Closed;
        }
        self.notified.store(false, Ordering::Release);

        core.pending_opens.retain(PendingOpen::is_active);

        let command_time = core.timeline.scope(Step::WriteCommands);
        while self.register_prepared_peers(core)
            && let Some(command) = self.commands.pop()
        {
            match command {
                ConnectionCommand::PreparePeers(batch) => {
                    core.pending_peer_batch = Some(batch);
                }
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
                ConnectionCommand::Read(meta) => {
                    if let Err(error) = self.apply_read_meta(core, meta) {
                        self.state.store(CONNECTION_CLOSED, Ordering::Release);
                        self.shutdown_socket();
                        self.close_core(core, error);
                        return DriveOutcome::Closed;
                    }
                }
                ConnectionCommand::SendComplete(stream, direct) => {
                    let state = stream.state.load(Ordering::Acquire);
                    if state & STREAM_FAILED == 0 {
                        // A direct send claims the initial headers before
                        // publication. Before its local end, only failure can
                        // remove the stream from the writer table.
                        debug_assert!(core.streams.contains_key(&stream.id));
                        let send = unsafe { &mut *stream.send.get() };
                        if core.role == ConnectionRole::Server && state & STREAM_REMOTE_CLOSED != 0
                        {
                            send.remote_closed = true;
                            if state & STREAM_WIRE_OPEN != 0
                                && core.ready_streams.is_empty()
                                && let H2DirectSend(DirectSend::Packed(packed)) = direct
                            {
                                core.ready_packed.push_back((stream, packed));
                                continue;
                            }
                        }
                        debug_assert!(matches!(send.progress, SendProgress::Idle));
                        send.progress = SendProgress::Initial(direct);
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
        core.write_limit = self.socket_queue.lock().unwrap().available();
        if let Err(error) = self.prepare_batch(core) {
            log::error!(
                "HTTP/2 outbound frame encode failed: socket={}, error={error:?}",
                self.socket.id().as_u64()
            );
            self.state.store(CONNECTION_CLOSED, Ordering::Release);
            self.shutdown_socket();
            self.close_core(core, RecvStreamError::ProtocolError);
            return DriveOutcome::Closed;
        }
        if !core.control_frames.is_empty()
            || !core.ready_streams.is_empty()
            || !core.ready_packed.is_empty()
            || self.packed_outbound_pending()
        {
            DriveOutcome::More
        } else {
            DriveOutcome::Idle
        }
    }

    fn prepare_batch(&self, core: &mut H2WriterCore) -> Result<(), ()> {
        if core.write_limit > 0 {
            let _time = core.timeline.scope(Step::WriteControlFrames);
            Self::fill_control_frames(core).map_err(|_| ())?;
        }
        // Even at zero budget we can register streams without producing bytes.
        let mut streams = self.service_pending_opens(core)?;
        let ready_time = core.timeline.scope(Step::WriteReadyStreams);
        while core.batch.bytes < core.write_limit {
            let Some((stream, packed)) = core.ready_packed.pop_front() else { break };
            self.drain_packed_response(core, stream, packed)?;
            streams += 1;
        }
        while core.batch.bytes < core.write_limit {
            let Some(stream) = core.ready_streams.pop_front() else { break };
            stream.ready_queued.store(false, Ordering::Release);
            if !core.streams.contains_key(&stream.id) {
                stream.write_ready.store(false, Ordering::Release);
                stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
                stream.wake_sender();
                continue;
            }
            let batch_len = core.batch.bytes;
            self.drain_stream(core, stream)?;
            if core.batch.bytes == batch_len
                && let Some(events) = profile::events()
            {
                events.record(ProfileEvent::H2ReadyDrainNoOutput, 1);
            }
            streams += 1;
        }
        if let Some(outbound) = self.packed_outbound.get() {
            while core.batch.bytes < core.write_limit {
                let Some((stream, packed)) = outbound.pop() else { break };
                self.drain_packed_response(core, stream, packed)?;
                streams += 1;
            }
        }
        drop(ready_time);
        {
            let _time = core.timeline.scope(Step::WriteReapStreams);
            self.reap_terminal_streams(core);
        }
        if !core.pending_opens.is_empty() {
            streams += self.service_pending_opens(core)?;
        }
        if streams != 0
            && let Some(events) = profile::events()
        {
            events.record(ProfileEvent::H2DriveReadyStreams, streams as u64);
            events.record(
                match core.role {
                    ConnectionRole::Client => ProfileEvent::H2ClientDriveReadyStreams,
                    ConnectionRole::Server => ProfileEvent::H2ServerDriveReadyStreams,
                },
                streams as u64,
            );
        }
        Ok(())
    }

    fn apply_read_meta(
        &self,
        core: &mut H2WriterCore,
        meta: WriterMeta,
    ) -> Result<(), RecvStreamError> {
        match meta {
            WriterMeta::Error(error) => return Err(error),
            WriterMeta::PeerOpen(stream) => {
                Self::register_peer_open(core, stream);
                self.registered_peer_high.store(core.last_peer_stream_id, Ordering::Release);
            }
            WriterMeta::PeerOpenBatch(streams) => {
                for stream in streams {
                    Self::register_peer_open(core, stream);
                }
                self.registered_peer_high.store(core.last_peer_stream_id, Ordering::Release);
            }
            WriterMeta::CancelPackedPeer(id) => {
                if let Some(stream) = core.streams.get(&id) {
                    stream.cancel_observer();
                }
                if let Some(resets) = self.packed_resets.get() {
                    resets.lock().unwrap().remove(&id);
                }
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
            WriterMeta::ResetDetached(stream) => {
                if stream.state.load(Ordering::Acquire) & STREAM_DETACHED != 0 {
                    core.control_frames.push_back(Self::reset_frame(stream.id, ErrorCode::Cancel));
                    self.notify_reader(ReaderCommand::Retire(stream.id));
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
            // The reader may already have failed the receive half. The
            // writer must still remove the corresponding local stream.
            if stream.id > last_stream_id
                && stream.id.is_client_initiated() == (core.role == ConnectionRole::Client)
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
        if unsafe { &*stream.send.get() }.remote_closed
            || core.role == ConnectionRole::Server
                && stream.state.load(Ordering::Acquire) & STREAM_REMOTE_CLOSED != 0
        {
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
        let state = stream.state.load(Ordering::Acquire);
        if state & (STREAM_LOCAL_CLOSED | STREAM_FAILED) != 0 {
            return Ok(());
        }
        if state & STREAM_WIRE_OPEN == 0 {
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
        let SendProgress::Remainder { data, .. } = &mut owner.progress else { return };
        if !data.flow_blocked || owner.send_window <= 0 || connection_window <= 0 {
            return;
        }
        data.flow_blocked = false;
        if let Some(events) = profile::events() {
            events.record(ProfileEvent::H2FlowResumed, 1);
        }
        if let Some(connection) = H2Connection::resource_pool().get(stream.connection) {
            connection.publish_ready(stream.clone());
        }
    }

    fn register_peer_open(core: &mut H2WriterCore, stream: Resource<H2StreamShared>) {
        // SAFETY: the protocol owner sets the initial send window.
        unsafe { &mut *stream.send.get() }.send_window =
            i64::from(core.peer_settings.initial_window_size);
        core.last_peer_stream_id = core.last_peer_stream_id.max(stream.id.as_u32());
        core.streams.insert(stream.id, stream);
    }

    fn register_prepared_peers(&self, core: &mut H2WriterCore) -> bool {
        let Some(batch) = &core.pending_peer_batch else { return true };
        self.waiting_peer_batch.store(true, Ordering::Release);
        let Some(peers) = batch.take() else { return false };
        core.pending_peer_batch = None;
        self.waiting_peer_batch.store(false, Ordering::Release);
        for (id, stream) in peers {
            if let Some(stream) = stream {
                Self::register_peer_open(core, stream);
            } else {
                core.last_peer_stream_id = core.last_peer_stream_id.max(id.as_u32());
                core.control_frames.push_back(Self::reset_frame(id, ErrorCode::RefusedStream));
                self.notify_reader(ReaderCommand::Retire(id));
            }
        }
        self.registered_peer_high.store(core.last_peer_stream_id, Ordering::Release);
        true
    }

    fn service_pending_opens(&self, core: &mut H2WriterCore) -> Result<usize, ()> {
        let mut drained = 0;
        let _time = core.timeline.scope(Step::WriteOpenStreams);
        if core.pending_opens.is_empty() {
            return Ok(drained);
        }
        if self.state.load(Ordering::Acquire) != CONNECTION_OPEN {
            while let Some(open) = core.pending_opens.pop_front() {
                open.fail(OpenStreamError::ConnectionDraining);
            }
            return Ok(drained);
        }
        let limit = core.peer_settings.max_concurrent_streams.unwrap_or(u32::MAX) as usize;
        let mut registers = Vec::new();
        while !core.pending_opens.is_empty() && self.active_streams(core) + registers.len() < limit
        {
            let open = core.pending_opens.pop_front().unwrap();
            if !open.is_active() {
                continue;
            }
            let Some(id) = StreamId::new(core.next_local_stream_id) else {
                self.publish_packed_opens(&mut registers);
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
                return Ok(drained);
            };
            core.next_local_stream_id = core.next_local_stream_id.saturating_add(2);
            let open = match open {
                PendingOpen::Unary(H2UnaryOpen {
                    request: H2UnaryRequest::Packed(packed),
                    mut receiver,
                }) if core.role == ConnectionRole::Client
                    && core.ready_streams.is_empty()
                    && id.as_u32() == core.next_wire_stream_id
                    && core.batch.bytes < core.write_limit
                    && packed.fits(core, i64::from(core.peer_settings.initial_window_size)) =>
                {
                    let cancel = H2StreamCancel {
                        connection: self.resource_id(),
                        stream_id: id,
                        target: StreamCancelTarget::Packed,
                    };
                    Timeline::client().point(id.as_u32(), "opened");
                    if receiver.bind(cancel) {
                        core.last_local_stream_id = id.as_u32();
                        core.next_wire_stream_id = core.next_local_stream_id;
                        core.timeline.point(id.as_u32(), "drain");
                        core.connection_send_window -= packed.data_len as i64;
                        Self::append_packed_bytes(core, id, packed);
                        registers.push((id, receiver));
                        drained += 1;
                    }
                    continue;
                }
                open => open,
            };
            self.publish_packed_opens(&mut registers);
            let slot = match unsafe { H2StreamShared::resource_pool().acquire_uninit() } {
                Ok(slot) => slot,
                Err(_) => {
                    open.fail(OpenStreamError::Busy);
                    return Ok(drained);
                }
            };
            let stream = slot.write(Self::stream_shared(
                id,
                self.resource_id(),
                core.peer_settings.initial_window_size,
            ));
            core.streams.insert(id, stream.clone());
            if let PendingOpen::Unary(H2UnaryOpen { request, mut receiver }) = open {
                let cancel = H2StreamCancel {
                    connection: stream.connection,
                    stream_id: id,
                    target: StreamCancelTarget::Detachable(stream.id()),
                };
                Timeline::client().point(id.as_u32(), "opened");
                if receiver.bind(cancel) {
                    stream.state.fetch_or(STREAM_CAN_DETACH, Ordering::Release);
                    unsafe { &mut *stream.send.get() }.progress =
                        SendProgress::Initial(request.into_send());
                    // Publish before the request can reach the peer. The reader
                    // drains registrations before dispatching inbound frames.
                    self.reader_commands
                        .push(ReaderCommand::Register(stream.clone(), Some(receiver)));
                    stream.write_ready.store(true, Ordering::Release);
                    // Do not bypass an older ready stream or a missing first
                    // HEADERS. Large/blocked DATA re-enters the normal scheduler.
                    if core.ready_streams.is_empty()
                        && id.as_u32() == core.next_wire_stream_id
                        && core.batch.bytes < core.write_limit
                    {
                        self.drain_stream(core, stream)?;
                        drained += 1;
                    } else {
                        Self::queue_ready(core, stream);
                    }
                } else {
                    core.streams.remove(&id);
                }
            } else {
                let Some(connection) = self.resource() else { return Ok(drained) };
                self.notify_reader(ReaderCommand::Register(stream.clone(), None));
                let stream = H2Stream::new(stream, connection);
                match open {
                    PendingOpen::Handoff(handoff) => handoff.opened(stream),
                    #[cfg(test)]
                    PendingOpen::Future(completion) => completion.complete(Ok(stream)),
                    PendingOpen::Unary(_) => unreachable!(),
                }
            }
        }
        self.publish_packed_opens(&mut registers);
        if !core.pending_opens.is_empty() && core.role == ConnectionRole::Client {
            // A detached stream can return the last slot before the writer parks.
            self.wait_open_credit.store(true, Ordering::SeqCst);
            if self.active_streams(core) < limit {
                self.wait_open_credit.store(false, Ordering::SeqCst);
                self.mark_work();
            }
        }
        Ok(drained)
    }

    fn publish_packed_opens(&self, registrations: &mut Vec<(StreamId, UnaryReceiver)>) {
        if !registrations.is_empty() {
            self.detached_unary.fetch_add(registrations.len(), Ordering::SeqCst);
            self.reader_commands
                .push(ReaderCommand::RegisterPackedBatch(std::mem::take(registrations)));
        }
    }

    fn active_streams(&self, core: &H2WriterCore) -> usize {
        core.streams.len() + self.detached_unary.load(Ordering::SeqCst)
    }

    // The reader owns completion and the detached stream's concurrency slot.
    fn release_detached(&self, stream: &H2StreamShared) -> bool {
        if stream.state.load(Ordering::Acquire) & STREAM_DETACHED == 0 {
            return false;
        }
        stream.state.fetch_and(!STREAM_DETACHED, Ordering::AcqRel);
        self.release_detached_slots(1);
        true
    }

    fn release_detached_slots(&self, count: usize) {
        self.detached_unary.fetch_sub(count, Ordering::SeqCst);
        if self.wait_open_credit.load(Ordering::SeqCst)
            && self.wait_open_credit.swap(false, Ordering::SeqCst)
            && self.state.load(Ordering::Acquire) == CONNECTION_OPEN
        {
            self.mark_work();
            self.defer_writer();
        }
    }

    fn new_stream_shared(
        &self,
        id: StreamId,
        initial_send_window: u32,
    ) -> Result<Resource<H2StreamShared>, RecvStreamError> {
        H2StreamShared::resource_pool()
            .acquire_with_init(|| Self::stream_shared(id, self.resource_id(), initial_send_window))
            .map_err(|_| RecvStreamError::ResourceExhausted)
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
            io: OnceLock::new(),
            recv_failure: Mutex::new(None),
            cancellation: Mutex::new(StreamCancellation::Unbound),
            recv_consumed: AtomicUsize::new(0),
            credit_ready: AtomicBool::new(false),
            send: UnsafeCell::new(StreamSendState {
                send_window: i64::from(initial_send_window),
                progress: SendProgress::Idle,
                remote_closed: false,
                failed: false,
                packed_send_completed: false,
            }),
        }
    }

    fn close_stream(&self, core: &mut H2WriterCore, close: StreamClose) {
        let (id, endpoints, detached) = match close {
            StreamClose::EndpointsDropped(id) => (id, true, None),
            StreamClose::Cancel(id, detached) => (id, false, detached),
            StreamClose::CancelPacked(id) => {
                self.notify_reader(ReaderCommand::CancelPacked(id));
                return;
            }
        };
        let Entry::Occupied(entry) = core.streams.entry(id) else {
            if let Some(stream) = detached.and_then(|id| H2StreamShared::resource_pool().get(id))
                // Claim the reset against a concurrent receive-side cancellation.
                && stream
                    .state
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                        (state & (STREAM_DETACHED | STREAM_FAILED | STREAM_REMOTE_CLOSED)
                            == STREAM_DETACHED)
                            .then_some(state | STREAM_FAILED)
                    })
                    .is_ok()
            {
                core.control_frames.push_back(Self::reset_frame(id, ErrorCode::Cancel));
                self.fail_stream(&stream, RecvStreamError::Reset(ErrorCode::Cancel as u32));
            }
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
        send.progress = SendProgress::Idle;
        send.failed = true;
        stream.fail_receiver(error);
        self.notify_reader(ReaderCommand::Fail(stream.id, error));
    }

    fn mark_local_end(&self, core: &mut H2WriterCore, stream: &H2StreamShared) {
        let state =
            stream.state.fetch_or(STREAM_LOCAL_CLOSED, Ordering::AcqRel) | STREAM_LOCAL_CLOSED;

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
        let mut retire_batch = std::mem::take(&mut core.packed_retired);
        let mut notify_batch = false;
        while let Some(id) = core.terminal_streams.pop_front() {
            let Entry::Occupied(entry) = core.streams.entry(id) else {
                continue;
            };
            let stream = entry.get();
            let state = stream.state.load(Ordering::Acquire);
            let send = unsafe { &*stream.send.get() };
            let closed = send.failed || state & STREAM_LOCAL_CLOSED != 0 && send.remote_closed;
            if !closed {
                continue;
            }
            let needs_notify = send.failed || !send.packed_send_completed;
            entry.remove();
            if core.role == ConnectionRole::Server {
                notify_batch |= needs_notify;
                retire_batch.push(id);
                continue;
            }
            self.notify_reader(ReaderCommand::Retire(id));
        }
        if !retire_batch.is_empty() {
            // The reader drains commands before processing socket input.
            // Notify for other paths or when the retirement backlog grows.
            notify_batch |= retire_batch.len() >= RETIRE_BATCH_STREAM_LIMIT;
            self.reader_commands.push(ReaderCommand::RetireBatch(retire_batch));
            if notify_batch || self.reader_commands.len() >= RETIRE_BATCH_QUEUE_LIMIT {
                self.reader_notify.notify_one();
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
        let _time = core.timeline.scope(Step::WriteFrameEncode);
        #[cfg(feature = "profile")]
        let terminal_stream = (frame.header.flags.contains(FrameFlags::END_STREAM)
            && core.timeline.sampled(frame.header.stream_id.as_u32()))
        .then_some(frame.header.stream_id.as_u32());
        let kind = frame.header.kind;
        #[cfg(any(test, feature = "profile"))]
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
        if let Some(events) = profile::events() {
            let event = match kind {
                FrameKind::Data => ProfileEvent::H2DataEncodedBytes,
                FrameKind::Headers | FrameKind::Continuation => ProfileEvent::H2HeadersEncodedBytes,
                FrameKind::WindowUpdate => ProfileEvent::H2WindowUpdateEncodedBytes,
                _ => ProfileEvent::H2ControlEncodedBytes,
            };
            events.record(event, encoded_len as u64);
        }
        core.batch.bytes += encoded_len;
        core.batch.segments.push_back(WriteSegment {
            _retired_stream: None,
            header: Some(WriteHeader { bytes: header, pos: 0 }),
            payload: frame.payload,
            #[cfg(any(test, feature = "profile"))]
            class,
            #[cfg(feature = "profile")]
            terminal_stream,
        });
        #[cfg(feature = "profile")]
        if let Some(stream) = terminal_stream {
            core.timeline.point(stream, "encoded");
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

    fn mark_wire_open(&self, core: &mut H2WriterCore, stream: &H2StreamShared) {
        let id = stream.id.as_u32();
        if stream.state.fetch_or(STREAM_WIRE_OPEN, Ordering::AcqRel) & STREAM_WIRE_OPEN == 0 {
            core.last_local_stream_id = id;
            self.reader_commands.push(ReaderCommand::LocalOpened(id));
        }
        if id == core.next_wire_stream_id {
            core.next_wire_stream_id = core.next_wire_stream_id.saturating_add(2);
            self.release_next_wire_stream(core);
        }
    }

    fn mark_direct_headers(
        &self,
        core: &mut H2WriterCore,
        stream: &H2StreamShared,
        unary_open: bool,
    ) {
        // A send endpoint claimed its initial headers before publication.
        // Writer-owned unary opens have no pending producer send or waiter.
        if !unary_open {
            stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
            stream.wake_sender();
        }
        self.mark_wire_open(core, stream);
    }

    fn append_packed(
        &self,
        core: &mut H2WriterCore,
        stream: &H2StreamShared,
        packed: PackedUnary,
        unary_open: bool,
    ) {
        let owner = unsafe { &mut *stream.send.get() };
        core.connection_send_window -= packed.data_len as i64;
        owner.send_window -= packed.data_len as i64;
        owner.packed_send_completed = core.role == ConnectionRole::Server;
        let id = stream.id;
        Self::append_packed_bytes(core, id, packed);
        self.mark_direct_headers(core, stream, unary_open);
        self.mark_local_end(core, stream);
        stream.write_ready.store(false, Ordering::Release);
        if unary_open {
            // Reserve the slot before publishing reader ownership.
            self.detached_unary.fetch_add(1, Ordering::SeqCst);
            let detached = stream
                .state
                .try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                    (state & (STREAM_FAILED | STREAM_REMOTE_CLOSED) == 0)
                        .then_some(state | STREAM_DETACHED)
                })
                .is_ok();
            if detached {
                core.streams.remove(&id);
            } else {
                self.detached_unary.fetch_sub(1, Ordering::SeqCst);
            }
        }
    }

    fn append_packed_bytes(core: &mut H2WriterCore, id: StreamId, packed: PackedUnary) {
        let _time = core.timeline.scope(Step::WriteFrameEncode);
        #[cfg(feature = "profile")]
        let terminal_stream = core.timeline.sampled(id.as_u32()).then_some(id.as_u32());
        if let Some(events) = profile::events() {
            events.record(
                ProfileEvent::H2HeadersEncodedBytes,
                (packed.headers_len + frame::FRAME_HEADER_LEN) as u64,
            );
            if let Some(trailers) = packed.trailers {
                events.record(
                    ProfileEvent::H2HeadersEncodedBytes,
                    (trailers + frame::FRAME_HEADER_LEN) as u64,
                );
            }
            events.record(
                ProfileEvent::H2DataEncodedBytes,
                (packed.data_len + frame::FRAME_HEADER_LEN) as u64,
            );
        }
        let payload = packed.finish(id);
        core.batch.bytes += payload.len();
        core.batch.segments.push_back(WriteSegment {
            _retired_stream: None,
            header: None,
            payload,
            #[cfg(any(test, feature = "profile"))]
            class: WriteClass::Application,
            #[cfg(feature = "profile")]
            terminal_stream,
        });
        #[cfg(feature = "profile")]
        if let Some(stream) = terminal_stream {
            core.timeline.point(stream, "encoded");
        }
    }

    fn drain_packed_response(
        &self,
        core: &mut H2WriterCore,
        stream: Resource<H2StreamShared>,
        packed: PackedUnary,
    ) -> Result<(), ()> {
        let id = stream.id;
        if stream.state.load(Ordering::Acquire) & STREAM_FAILED == 0 {
            let owner = unsafe { &mut *stream.send.get() };
            owner.remote_closed = true;
            if packed.fits(core, owner.send_window)
                && let Some(retired_stream) = core.streams.remove(&id)
            {
                core.timeline.point(id.as_u32(), "drain");
                core.connection_send_window -= packed.data_len as i64;
                Self::append_packed_bytes(core, id, packed);
                // The socket owner releases the last stream reference with
                // the packet, outside the protocol writer's ownership turn.
                core.batch.segments.back_mut().unwrap()._retired_stream = Some(retired_stream);
                let _ = stream.state.try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                    Some((state & !STREAM_DIRECT_SEND_PENDING) | STREAM_LOCAL_CLOSED)
                });
                stream.wake_sender();
                core.packed_retired.push(id);
                return Ok(());
            }
            if core.streams.contains_key(&id) {
                owner.progress = SendProgress::Initial(H2DirectSend::packed(packed));
                stream.write_ready.store(true, Ordering::Release);
                return self.drain_stream(core, stream);
            }
        }
        stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
        stream.wake_sender();
        Ok(())
    }

    fn drain_stream(
        &self,
        core: &mut H2WriterCore,
        stream: Resource<H2StreamShared>,
    ) -> Result<(), ()> {
        let state = stream.state.load(Ordering::Acquire);
        if state & STREAM_FAILED != 0 {
            if let Some(outbound) = stream.outbound_if_present() {
                while outbound.pop().is_some() {}
            }
            // SAFETY: stream draining runs under the connection owner.
            let owner = unsafe { &mut *stream.send.get() };
            match std::mem::take(&mut owner.progress) {
                SendProgress::Initial(direct) => {
                    drop(direct);
                    stream.wake_sender();
                }
                progress => {
                    stream.wake_sender();
                    drop(progress);
                }
            }
            stream.write_ready.store(false, Ordering::Release);
            return Ok(());
        }
        if state & STREAM_WIRE_OPEN == 0 && stream.id.as_u32() != core.next_wire_stream_id {
            return Ok(());
        }
        // SAFETY: only the connection owner advances the send phase.
        let owner = unsafe { &mut *stream.send.get() };
        let progress = std::mem::take(&mut owner.progress);
        let unary_open = state & STREAM_CAN_DETACH != 0;
        core.timeline.point(stream.id.as_u32(), "drain");
        let (pending, trailers) = match progress {
            SendProgress::Idle => (None, None),
            SendProgress::Remainder { data, trailers } => (Some(data.pending), trailers),
            SendProgress::Initial(H2DirectSend(direct)) => {
                let window = owner.send_window.min(core.connection_send_window).max(0) as usize;
                let (direct, can_pack) = match direct {
                    DirectSend::Encoded { mut blocks, payload, trailers_at } => {
                        let (headers, trailers) = if let Some(offset) = trailers_at {
                            (
                                blocks.split_to(offset),
                                Some(SendHeaders::Encoded { block: blocks, has_pseudo: false }),
                            )
                        } else {
                            (blocks, None)
                        };
                        let headers = SendHeaders::Encoded { block: headers, has_pseudo: true };
                        (DirectParts { headers, payload, trailers }, true)
                    }
                    DirectSend::Fields { headers, payload, trailers } => (
                        DirectParts {
                            headers: SendHeaders::Fields(headers),
                            payload,
                            trailers: trailers.map(SendHeaders::Fields),
                        },
                        true,
                    ),
                    DirectSend::Packed(packed) if packed.fits(core, owner.send_window) => {
                        self.append_packed(core, &stream, packed, unary_open);
                        return Ok(());
                    }
                    DirectSend::Packed(packed) => (packed.into_parts(), false),
                };
                let headers_end_stream = direct.payload.is_none() && direct.trailers.is_none();
                let encoded = {
                    let _time = core.timeline.scope(Step::WriteHpack);
                    direct.headers.encode(&mut core.hpack_encoder).map_err(|_| ())?
                };
                if can_pack
                    && let Some(payload) = &direct.payload
                    && payload.len() <= window
                    && let Some(packed) =
                        pack_contiguous(&encoded, payload, direct.trailers.as_ref())
                {
                    self.append_packed(core, &stream, packed, unary_open);
                    return Ok(());
                }
                Self::append_header_frames(core, stream.id, encoded, headers_end_stream)?;
                self.mark_direct_headers(core, &stream, unary_open);
                if headers_end_stream {
                    self.mark_local_end(core, &stream);
                }
                let pending = direct
                    .payload
                    .map(|payload| PendingData { payload, end_stream: direct.trailers.is_none() });
                (pending, direct.trailers)
            }
        };
        if let Some(pending) = pending {
            let closes_local = pending.end_stream;
            if let Some(remainder) = Self::append_data_frames(core, &stream, pending)? {
                Self::park_data_remainder(core, &stream, remainder, trailers);
                return Ok(());
            }
            if closes_local {
                self.mark_local_end(core, &stream);
            }
        }
        // A trailer stays owner-local while a preceding DATA item is flow
        // controlled, then follows it without another producer handoff.
        if let Some(trailers) = trailers {
            let encoded = {
                let _time = core.timeline.scope(Step::WriteHpack);
                trailers.encode(&mut core.hpack_encoder).map_err(|_| ())?
            };
            Self::append_header_frames(core, stream.id, encoded, true)?;
            self.mark_local_end(core, &stream);
        }
        while core.batch.bytes < core.write_limit {
            let Some(item) = stream.outbound_if_present().and_then(|queue| queue.pop()) else {
                break;
            };
            stream.wake_sender();
            match item {
                OutboundItem::Headers { headers, end_stream } => {
                    let encoded = {
                        let _time = core.timeline.scope(Step::WriteHpack);
                        headers.encode(&mut core.hpack_encoder).map_err(|_| ())?
                    };
                    Self::append_header_frames(core, stream.id, encoded, end_stream)?;
                    self.mark_wire_open(core, &stream);
                    if end_stream {
                        self.mark_local_end(core, &stream);
                    }
                }
                OutboundItem::Data { payload, end_stream } => {
                    let pending = PendingData { payload, end_stream };
                    if let Some(remainder) = Self::append_data_frames(core, &stream, pending)? {
                        Self::park_data_remainder(core, &stream, remainder, None);
                        return Ok(());
                    }
                    if end_stream {
                        self.mark_local_end(core, &stream);
                    }
                }
            }
        }

        // The producer publishes with `swap(true)`. Clearing readiness with
        // another RMW orders it with that publication instead of letting the
        // following queue recheck run before this clear is visible.
        stream.write_ready.swap(false, Ordering::AcqRel);
        let Some(outbound) = stream.outbound_if_present() else { return Ok(()) };
        if outbound.is_empty() || stream.write_ready.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        Self::queue_ready(core, stream);
        Ok(())
    }

    fn park_data_remainder(
        core: &mut H2WriterCore,
        stream: &Resource<H2StreamShared>,
        data: DataRemainder,
        trailers: Option<SendHeaders>,
    ) {
        // SAFETY: this helper is called only by the connection owner.
        let owner = unsafe { &mut *stream.send.get() };
        let flow_blocked = data.flow_blocked;
        owner.progress = SendProgress::Remainder { data, trailers };
        if !flow_blocked {
            Self::queue_ready(core, stream.clone());
        }
    }

    fn append_header_frames(
        core: &mut H2WriterCore,
        stream_id: StreamId,
        mut block: IoBuf,
        end_stream: bool,
    ) -> Result<(), ()> {
        let _time = core.timeline.scope(Step::WriteHeaderFrames);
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
        let _time = core.timeline.scope(Step::WriteDataFrames);
        // SAFETY: DATA framing runs under the connection owner.
        let owner = unsafe { &mut *stream.send.get() };
        let available = core.connection_send_window.min(owner.send_window).max(0) as usize;
        let payload_len = pending.payload.len();
        if available == 0 && payload_len != 0 {
            if let Some(events) = profile::events() {
                events.record(ProfileEvent::H2FlowBlocked, 1);
            }
            return Ok(Some(DataRemainder { pending, flow_blocked: true }));
        }
        let send_len = available.min(payload_len).min(core.peer_settings.max_frame_size as usize);
        let complete = send_len == payload_len;
        let payload = if complete {
            std::mem::take(&mut pending.payload)
        } else {
            pending.payload.split_to(send_len)
        };
        core.connection_send_window -= send_len as i64;
        owner.send_window -= send_len as i64;
        let frame = Frame {
            header: FrameHeader {
                length: send_len as u32,
                kind: FrameKind::Data,
                flags: FrameFlags::new(if complete && pending.end_stream {
                    FrameFlags::END_STREAM
                } else {
                    0
                }),
                stream_id: stream.id,
            },
            payload,
        };
        Self::append_frame(core, frame).map_err(|_| ())?;
        if complete {
            return Ok(None);
        }
        let flow_blocked = core.connection_send_window <= 0 || owner.send_window <= 0;
        if flow_blocked && let Some(events) = profile::events() {
            events.record(ProfileEvent::H2FlowBlocked, 1);
        }
        Ok(Some(DataRemainder { pending, flow_blocked }))
    }

    fn has_immediate_work(&self) -> bool {
        self.notified.load(Ordering::SeqCst)
            || !self.waiting_peer_batch.load(Ordering::Acquire) && !self.commands.is_empty()
            || self.packed_outbound_pending()
                && !self.socket_queue.lock().unwrap().wait_for_capacity()
    }

    fn packed_outbound_pending(&self) -> bool {
        self.packed_outbound.get().is_some_and(|queue| !queue.is_empty())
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
        if let Some(batch) = core.pending_peer_batch.take() {
            batch.cancel(error);
        }
        for stream in core.streams.values() {
            self.fail_stream(stream, error);
        }
        core.streams.clear();
        core.ready_streams.clear();
        core.ready_packed.clear();
        core.packed_retired.clear();
        core.terminal_streams.clear();
        core.control_frames.clear();
        core.batch = WriteBatch::default();
        self.socket_queue.lock().unwrap().close();

        while let Some(open) = core.pending_opens.pop_front() {
            open.fail(OpenStreamError::ConnectionClosed);
        }
    }

    fn fail_queued_commands(&self) {
        if let Some(outbound) = self.packed_outbound.get() {
            while let Some((stream, _)) = outbound.pop() {
                stream.state.fetch_and(!STREAM_DIRECT_SEND_PENDING, Ordering::AcqRel);
                stream.fail_receiver(RecvStreamError::ConnectionClosed);
            }
        }
        while let Some(command) = self.commands.pop() {
            match command {
                ConnectionCommand::OpenStream(open) => open.fail(OpenStreamError::ConnectionClosed),
                ConnectionCommand::PreparePeers(batch) => {
                    batch.cancel(RecvStreamError::ConnectionClosed)
                }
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
    pub(crate) fn trace_id(&self) -> u32 {
        self.endpoints.as_ref().unwrap().0.id.as_u32()
    }

    fn new(shared: Resource<H2StreamShared>, connection: Resource<H2Connection>) -> Self {
        Self { endpoints: Some((shared, connection)) }
    }

    #[cfg(test)]
    pub(crate) fn id(&self) -> StreamId {
        self.shared().id
    }

    #[cfg(test)]
    fn shared(&self) -> &Resource<H2StreamShared> {
        &self.endpoints.as_ref().unwrap().0
    }

    pub(crate) fn split(mut self) -> (H2SendStream, H2RecvStream) {
        let (shared, connection) = self.endpoints.take().unwrap();
        let recv = H2RecvStream { shared: shared.clone(), _connection: connection.clone() };
        (H2SendStream { shared, connection }, recv)
    }

    pub(crate) fn into_unary_send(mut self, cancellation: &CancellationToken) -> H2SendStream {
        let (shared, connection) = self.endpoints.take().unwrap();
        shared.set_cancellation(cancellation);
        shared.drop_endpoints(RECV_ENDPOINT_DROPPED);
        H2SendStream { shared, connection }
    }

    pub(crate) fn into_packed_unary_send(self, cancellation: &CancellationToken) -> H2SendStream {
        let send = self.into_unary_send(cancellation);
        // The reader records the reset before queuing it behind peer preparation.
        // The writer makes it sticky on the stream before clearing this record.
        let reset = send
            .connection
            .packed_resets
            .get()
            .is_some_and(|resets| resets.lock().unwrap().contains(&send.shared.id));
        if reset {
            cancellation.cancel();
        }
        send
    }
}

impl Drop for H2Stream {
    fn drop(&mut self) {
        if let Some((shared, _)) = &self.endpoints {
            shared.drop_endpoints(SEND_ENDPOINT_DROPPED | RECV_ENDPOINT_DROPPED);
        }
    }
}

impl H2Connection {
    /// True when the caller must drain credits or wake the reader.
    fn consume_connection_bytes(&self, bytes: usize) -> bool {
        let consumed = self.recv_consumed.fetch_add(bytes, Ordering::AcqRel) + bytes;
        consumed >= self.connection_window_update_threshold
            && !self.credit_notified.swap(true, Ordering::AcqRel)
    }
}

impl Drop for FlowCredit {
    fn drop(&mut self) {
        let Some(connection) = H2Connection::resource_pool().get(self.connection) else { return };
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return;
        }

        let bytes = self.bytes.get();
        let mut published = connection.consume_connection_bytes(bytes);
        if let Some(stream) = H2StreamShared::resource_pool().get(self.stream) {
            let stream_consumed = stream.recv_consumed.fetch_add(bytes, Ordering::AcqRel) + bytes;
            if stream_consumed >= connection.stream_window_update_threshold
                && !stream.credit_ready.swap(true, Ordering::AcqRel)
            {
                connection.ready_credits.get_or_init(|| Box::new(SegQueue::new())).push(stream);
                published = true;
            }
        }
        if published {
            connection.reader_notify.notify_one();
        }
    }
}

impl H2StreamShared {
    fn io(&self) -> &StreamIo {
        self.io.get_or_init(|| {
            Box::new(StreamIo {
                send_waiting: AtomicBool::new(false),
                send_waker: Mutex::new(None),
                outbound: OnceLock::new(),
                inbound_slots: Mutex::new(InboundSlots::default()),
                inbound_headers: OnceLock::new(),
                recv_waker: Mutex::new(None),
            })
        })
    }

    fn outbound(&self) -> &ArrayQueue<OutboundItem> {
        self.io().outbound.get_or_init(|| Box::new(ArrayQueue::new(OUTBOUND_ITEMS)))
    }

    fn outbound_if_present(&self) -> Option<&ArrayQueue<OutboundItem>> {
        self.io.get()?.outbound.get().map(Box::as_ref)
    }

    fn push_inbound(&self, event: ReceivedEvent) -> Result<(), ReceivedEvent> {
        let io = self.io();
        let mut slots = io.inbound_slots.lock().unwrap();
        match event {
            ReceivedEvent::Headers { headers, end_stream, trailers: true } => {
                if slots.trailers.is_some() {
                    return Err(ReceivedEvent::Headers { headers, end_stream, trailers: true });
                }
                slots.trailers = Some(ReceivedHeader { headers, end_stream });
                Ok(())
            }
            ReceivedEvent::Headers { headers, end_stream, trailers: false } => {
                if let Some(queue) = io.inbound_headers.get() {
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
                let queue = io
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
                    let ReceivedData { mut payload, end_stream, credit } = data;
                    buffered.payload.append_movable(&mut payload);
                    buffered.end_stream |= end_stream;
                    if let Some(credit) = credit {
                        if let Some(current) = &mut buffered.credit {
                            current.merge(credit);
                        } else {
                            buffered.credit = Some(credit);
                        }
                    }
                } else {
                    slots.data = Some(data);
                }
                Ok(())
            }
        }
    }

    fn pop_inbound(&self) -> Option<ReceivedEvent> {
        let io = self.io.get()?;
        let mut slots = io.inbound_slots.lock().unwrap();
        if let Some(header) = slots.header.take() {
            return Some(ReceivedEvent::Headers {
                headers: header.headers,
                end_stream: header.end_stream,
                trailers: false,
            });
        }
        if let Some(queue) = io.inbound_headers.get()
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
        let old = std::mem::replace(
            &mut *self.cancellation.lock().unwrap(),
            StreamCancellation::Canceled,
        );
        if let StreamCancellation::Bound(cancellation) = old {
            cancellation.cancel();
        }
    }

    fn wake_receiver(&self) {
        let Some(io) = self.io.get() else { return };
        let waker = io.recv_waker.lock().unwrap().take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn wake_sender(&self) {
        if let Some(io) = self.io.get()
            && io.send_waiting.swap(false, Ordering::AcqRel)
            && let Some(waker) = io.send_waker.lock().unwrap().take()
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
        let Some(io) = self.io.get() else { return };
        if let Some(outbound) = io.outbound.get() {
            while outbound.pop().is_some() {}
        }
        self.wake_sender();
        let mut slots = io.inbound_slots.lock().unwrap();
        slots.header = None;
        slots.data = None;
        slots.trailers = None;
        if let Some(headers) = io.inbound_headers.get() {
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

    pub(crate) fn fail_compression(&self) {
        self.connection.fail_compression();
    }

    pub(crate) fn has_sent_headers(&self) -> bool {
        self.shared.headers_sent.load(Ordering::Acquire)
    }

    /// Registers the sender waker and publishes that this stream is waiting.
    ///
    /// The writer clears `send_waiting` with `swap(false, AcqRel)` after it
    /// removes work from the outbound queue. Publishing the wait with another
    /// read-modify-write puts both sides in one modification order: if the
    /// writer sees this wait it wakes the sender, and if it does not, this
    /// side's recheck is ordered after the dequeue. A plain release store
    /// instead lets the writer read `false` while this side's recheck,
    /// reordered before the store becomes visible, observes the dequeue;
    /// both sides then miss each other and leave the sender asleep.
    fn register_sender_wait(&self, context: &mut Context<'_>) {
        let io = self.shared.io();
        register_waker(&mut io.send_waker.lock().unwrap(), context.waker());
        io.send_waiting.swap(true, Ordering::AcqRel);
    }

    fn clear_sender_wait(&self) {
        let io = self.shared.io();
        io.send_waiting.store(false, Ordering::Release);
        io.send_waker.lock().unwrap().take();
    }

    pub(crate) fn cancel_handle(&self) -> H2StreamCancel {
        H2StreamCancel {
            connection: self.shared.connection,
            stream_id: self.shared.id,
            target: StreamCancelTarget::Stream,
        }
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
        self.send_direct(H2DirectSend(DirectSend::Fields { headers, payload, trailers }))
    }

    pub(crate) fn send_complete_encoded(
        &mut self,
        headers: IoBuf,
        payload: Option<IoBuf>,
        trailers: Option<IoBuf>,
    ) -> Result<(), SendBatchError> {
        self.send_direct(H2DirectSend::encoded(headers, payload, trailers))
    }

    pub(crate) fn send_packed(&mut self, mut packed: PackedUnary) -> Result<(), SendBatchError> {
        if packed.wire.is_contiguous() {
            packed.stamp(self.shared.id);
        }
        self.send_direct(H2DirectSend::packed(packed))
    }

    pub(crate) fn send_direct(&mut self, direct: H2DirectSend) -> Result<(), SendBatchError> {
        let state = self.shared.state.load(Ordering::Acquire);
        if state & (STREAM_SEND_CLOSED | STREAM_FAILED) != 0 {
            return Err(SendBatchError::Closed);
        }
        let connection = &self.connection;
        if connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
            return Err(SendBatchError::Closed);
        }
        if let DirectSend::Fields { trailers: Some(trailers), .. } = &direct.0
            && trailers.pseudo.has_fields()
        {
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
        connection.timeline.point(self.shared.id.as_u32(), "published");
        let direct = match direct {
            H2DirectSend(DirectSend::Packed(packed))
                if connection.role == ConnectionRole::Server
                    && state & (STREAM_WIRE_OPEN | STREAM_REMOTE_CLOSED)
                        == STREAM_WIRE_OPEN | STREAM_REMOTE_CLOSED
                    && self.shared.id.as_u32()
                        <= connection.registered_peer_high.load(Ordering::Acquire) =>
            {
                // The writer already knows this peer stream. Queue the packet
                // directly and leave settings, flow credit and retire to it.
                connection
                    .packed_outbound
                    .get_or_init(|| Box::new(SegQueue::new()))
                    .push((self.shared.clone(), packed));
                connection.drive_published();
                return Ok(());
            }
            direct => direct,
        };
        connection.commands.push(ConnectionCommand::SendComplete(self.shared.clone(), direct));
        connection.drive_published();
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn send_headers(
        &mut self,
        headers: impl Into<SendHeaders>,
        end_stream: bool,
    ) -> Result<(), SendHeadersError> {
        let headers = headers.into();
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
        if !initial && (!end_stream || headers.has_pseudo()) {
            return Err(SendHeadersError::AlreadySent(headers));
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
            self.register_sender_wait(context);
            if self.shared.outbound().is_empty()
                && self.shared.state.load(Ordering::Acquire) & STREAM_DIRECT_SEND_PENDING == 0
            {
                self.clear_sender_wait();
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

            self.register_sender_wait(context);

            // The consumer may have freed capacity immediately before waiter
            // publication. Recheck after publishing to avoid a lost wakeup.
            if !self.shared.outbound().is_full() {
                self.clear_sender_wait();
                continue;
            }
            return Poll::Pending;
        }
    }

    pub(crate) fn poll_send_headers(
        &mut self,
        context: &mut Context<'_>,
        headers: &mut Option<SendHeaders>,
        end_stream: bool,
    ) -> Poll<Result<(), SendHeadersError>> {
        loop {
            let block = headers.take().expect("pending H2 HEADERS must retain its block");
            match self.send_headers(block, end_stream) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(SendHeadersError::Full(block)) => *headers = Some(block),
                Err(error) => return Poll::Ready(Err(error)),
            }

            self.register_sender_wait(context);
            if !self.shared.outbound().is_full() {
                self.clear_sender_wait();
                continue;
            }
            return Poll::Pending;
        }
    }
}

impl H2StreamCancel {
    #[cfg(feature = "profile")]
    pub(crate) fn trace_id(&self) -> u32 {
        self.stream_id.as_u32()
    }

    pub(crate) fn cancel(&self) {
        let Some(connection) = H2Connection::resource_pool().get(self.connection) else {
            return;
        };
        let close = match self.target {
            StreamCancelTarget::Stream => StreamClose::Cancel(self.stream_id, None),
            StreamCancelTarget::Detachable(resource) => {
                StreamClose::Cancel(self.stream_id, Some(resource))
            }
            StreamCancelTarget::Packed => StreamClose::CancelPacked(self.stream_id),
        };
        H2Connection::request_stream_close(connection, close);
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

    pub(crate) fn set_cancellation(&self, cancellation: &CancellationToken) {
        self.shared.set_cancellation(cancellation);
    }
}

impl H2StreamShared {
    fn set_cancellation(&self, cancellation: &CancellationToken) {
        let mut observer = self.cancellation.lock().unwrap();
        if matches!(*observer, StreamCancellation::Canceled)
            || self.state.load(Ordering::Acquire) & STREAM_FAILED != 0
        {
            drop(observer);
            cancellation.cancel();
        } else {
            *observer = StreamCancellation::Bound(cancellation.clone());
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

        register_waker(&mut shared.io().recv_waker.lock().unwrap(), context.waker());
        if let Some(event) = shared.pop_inbound() {
            shared.io().recv_waker.lock().unwrap().take();
            return Poll::Ready(Ok(Some(event)));
        }
        let state = shared.state.load(Ordering::Acquire);
        if state & STREAM_FAILED != 0 {
            shared.io().recv_waker.lock().unwrap().take();
            Poll::Ready(Err(shared
                .recv_failure
                .lock()
                .unwrap()
                .unwrap_or(RecvStreamError::ConnectionClosed)))
        } else if state & STREAM_REMOTE_CLOSED != 0 {
            shared.io().recv_waker.lock().unwrap().take();
            match shared.pop_inbound() {
                Some(event) => Poll::Ready(Ok(Some(event))),
                None => Poll::Ready(Ok(None)),
            }
        } else {
            Poll::Pending
        }
    }
}

#[cfg(test)]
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

#[cfg(test)]
impl Drop for OpenStreamFuture {
    fn drop(&mut self) {
        self.completion.canceled.store(true, Ordering::Release);
    }
}

#[cfg(test)]
impl Future for OpenStreamFuture {
    type Output = Result<H2Stream, OpenStreamError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(result) = self.completion.result.lock().unwrap().take() {
            return Poll::Ready(result);
        }
        register_waker(&mut self.completion.waker.lock().unwrap(), context.waker());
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
