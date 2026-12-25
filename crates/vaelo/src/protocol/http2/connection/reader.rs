// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeSet, HashSet};
use std::num::NonZeroUsize;
use std::time::Instant;

use slab::Slab;

use super::*;
use crate::client::recycler::ClientActivityBatch;
use crate::protocol::grpc::framing::MESSAGE_PREFIX_LEN;
use crate::protocol::grpc::server::{PendingRequest, ReadyRequest};
use crate::protocol::http2::server::{ServerSession, is_grpc};
use crate::runtime::TimeScheduler;
use crate::server::MethodId;

const DISPATCH_BATCH: usize = 16;
const PREPARE_BATCH: usize = 32;

struct RecvStreamState {
    shared: Resource<H2StreamShared>,
    target: ReceiveTarget,
    recv_window: i64,
    received_body_bytes: usize,
    check_body_size: bool,
    headers_received: bool,
    remote_closed: bool,
    failed: bool,
}

enum ReceiveTarget {
    Buffered,
    ClientUnary(UnaryReceiver),
    // None after the request is dispatched or discarded. The reader still
    // owns DATA credit for this stream until it retires.
    ServerUnary(Option<NonZeroUsize>),
}

impl RecvStreamState {
    fn new(
        shared: Resource<H2StreamShared>,
        receiver: Option<UnaryReceiver>,
        stream_window_size: u32,
    ) -> Self {
        Self {
            shared,
            target: receiver.map_or(ReceiveTarget::Buffered, ReceiveTarget::ClientUnary),
            recv_window: stream_window_size as i64,
            received_body_bytes: 0,
            check_body_size: false,
            headers_received: false,
            remote_closed: false,
            failed: false,
        }
    }

    fn take_request(&mut self, requests: &mut Slab<PendingRequest>) -> Option<PendingRequest> {
        match &mut self.target {
            ReceiveTarget::ServerUnary(key) => key.take().map(|key| requests.remove(key.get() - 1)),
            _ => None,
        }
    }

    fn take_receiver(&mut self) -> Option<UnaryReceiver> {
        if matches!(self.target, ReceiveTarget::ClientUnary(_))
            && let ReceiveTarget::ClientUnary(receiver) =
                std::mem::replace(&mut self.target, ReceiveTarget::Buffered)
        {
            return Some(receiver);
        }
        None
    }

    fn observe_peer_end(&mut self, connection: &H2Connection) {
        self.remote_closed = true;
        if self.shared.state.load(Ordering::Acquire) & STREAM_DETACHED == 0 {
            connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(self.shared.id)));
        }
    }
}

#[derive(Default)]
struct RequestDispatch {
    session: Option<Resource<ServerSession>>,
    // Reuse incomplete request storage without growing each receive entry.
    requests: Slab<PendingRequest>,
    deadlines: BTreeSet<(Instant, StreamId)>,
    ready: Vec<ReadyRequest>,
    peer_opens: Vec<Resource<H2StreamShared>>,
    packed_opens: Vec<PackedRequest>,
    packed_route: Option<(HeaderBlock, MethodId)>,
}

struct PackedRequest {
    id: StreamId,
    headers: HeaderBlock,
    method: MethodId,
    message: IoBuf,
}

struct HeaderReception<'a> {
    connection: &'a Resource<H2Connection>,
    decoder: &'a mut HpackDecoder,
    grpc_ok_trailers: &'a mut Option<HeaderBlock>,
    dispatch: &'a mut RequestDispatch,
    error: &'a mut Option<RecvStreamError>,
    has_body_size_limit: bool,
}

enum HeaderDelivery {
    Decode(IoBuf),
    Delivered { retire: bool },
}

pub(crate) struct H2Reader {
    role: ConnectionRole,
    timeline: Timeline,
    input: IoBuf,
    read_ready: bool,
    #[cfg(feature = "profile")]
    read_at: Option<std::time::Instant>,
    streams: HashMap<StreamId, RecvStreamState>,
    packed_receivers: hashbrown::HashMap<StreamId, UnaryReceiver>,
    packed_peers: HashSet<StreamId>,
    dispatch: RequestDispatch,
    hpack_decoder: HpackDecoder,
    grpc_ok_trailers: Option<HeaderBlock>,
    continuation: Option<HeaderContinuation>,
    peer_settings_received: bool,
    peer_goaway: Option<(StreamId, u32)>,
    last_peer_stream_id: u32,
    last_local_stream_id: u32,
    connection_recv_window: i64,
    released_packed_slots: usize,
    packed_activity: ClientActivityBatch,
    packed_bytes_consumed: usize,
    max_body_size: Option<usize>,
    max_peer_streams: Option<u32>,
    connection: Resource<H2Connection>,
    closed: bool,
    error: Option<RecvStreamError>,
    local_max_frame_size: u32,
    stream_window_size: u32,
}

impl H2Reader {
    pub(super) fn new(
        connection: Resource<H2Connection>,
        role: ConnectionRole,
        input: IoBuf,
        config: HpackConfig,
        limits: Option<H2ServerLimits>,
        http2: Http2Options,
    ) -> Self {
        let stream_window_size = http2.stream_window_size_value();
        let connection_window_size = http2.connection_window_size_value();
        Self {
            role,
            timeline: Timeline::new(role == ConnectionRole::Server),
            read_ready: !input.is_empty(),
            #[cfg(feature = "profile")]
            read_at: None,
            input,
            streams: HashMap::new(),
            packed_receivers: hashbrown::HashMap::new(),
            packed_peers: HashSet::new(),
            dispatch: RequestDispatch::default(),
            hpack_decoder: HpackDecoder::new(config),
            grpc_ok_trailers: None,
            continuation: None,
            peer_settings_received: false,
            peer_goaway: None,
            last_peer_stream_id: 0,
            last_local_stream_id: 0,
            connection_recv_window: connection_window_size as i64,
            released_packed_slots: 0,
            packed_activity: ClientActivityBatch::default(),
            packed_bytes_consumed: 0,
            max_body_size: limits.map(|l| l.max_body_size),
            max_peer_streams: limits.and_then(|l| l.max_concurrent_streams),
            connection,
            closed: false,
            error: None,
            local_max_frame_size: http2.max_frame_size_value(),
            stream_window_size,
        }
    }

    pub(crate) async fn run_server(mut self, session: Resource<ServerSession>) {
        self.dispatch.session = Some(session);
        self.run().await;
    }

    pub(super) async fn run(mut self) {
        let timeline = self.timeline;
        let mut timer = None;
        let mut armed = None;
        loop {
            {
                let _time = timeline.scope(Step::ReadCommands);
                if let Some(error) = self.drain_commands() {
                    self.error.get_or_insert(error);
                }
            }
            if self.closed {
                let error = self.error.take().unwrap_or(RecvStreamError::ConnectionClosed);
                self.fail_all(error);
                return;
            }
            if self.error.is_some()
                || self.connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED
            {
                self.connection.reader_notify.notified().await;
                continue;
            }
            {
                let _time = timeline.scope(Step::ReadCredits);
                self.drain_receive_credits();
            }
            self.expire(None);
            if self.error.is_none()
                && self.read_ready
                && let Err(error) = self.read_available()
            {
                self.error = Some(error);
                self.publish(WriterMeta::Error(error));
            }
            self.dispatch.flush_unary();
            self.packed_activity.flush();
            if self.packed_bytes_consumed != 0
                && self
                    .connection
                    .consume_connection_bytes(std::mem::take(&mut self.packed_bytes_consumed))
            {
                self.drain_receive_credits();
            }
            if self.released_packed_slots != 0 {
                self.connection
                    .release_detached_slots(std::mem::take(&mut self.released_packed_slots));
            }
            if !self.connection.commands.is_empty() {
                self.connection.defer_writer();
            }
            if self.error.is_some() {
                continue;
            }
            let next = self.dispatch.deadlines.first().map(|&(deadline, _)| deadline);
            if armed != next {
                armed = next;
                timer = next.map(|deadline| Box::pin(TimeScheduler::wait_until(deadline)));
            }
            let _wait = timeline.scope(Step::ReadReadinessWait);
            tokio::select! {
                _ = self.connection.reader_notify.notified() => {},
                result = async { timer.as_mut().unwrap().await }, if timer.is_some() => {
                    timer = None;
                    armed = None;
                    self.expire(result.err().and(next));
                }
                result = self.connection.socket.transport().readable() => {
                    if result.is_ok() {
                        self.read_ready = true;
                    } else {
                        self.connection.close();
                    }
                }
            }
        }
    }

    fn fail_all(&mut self, error: RecvStreamError) {
        if !self.packed_receivers.is_empty() {
            self.connection.release_detached_slots(self.packed_receivers.len());
        }
        for (_, receiver) in self.packed_receivers.drain() {
            receiver.fail(error);
        }
        self.packed_peers.clear();
        for stream in self.streams.values_mut() {
            stream.shared.fail_receiver(error);
            self.connection.release_detached(&stream.shared);
            if let Some(receiver) = stream.take_receiver() {
                receiver.fail(error);
            }
        }
        for (_, mut stream) in self.streams.drain() {
            drop(stream.take_request(&mut self.dispatch.requests));
        }
    }
}

impl H2Reader {
    // Publish before waking a caller or spawning a service. A concurrent
    // submitter can immediately consume PeerOpen/PeerEnd in wire order.
    fn publish(&self, meta: WriterMeta) {
        self.connection.commands.push(ConnectionCommand::Read(meta));
    }

    fn expire(&mut self, failed: Option<Instant>) {
        if self.dispatch.deadlines.is_empty() {
            return;
        }
        let now = Instant::now();
        while let Some(&(deadline, id)) = self.dispatch.deadlines.first() {
            if deadline > now && failed != Some(deadline) {
                break;
            }
            self.dispatch.deadlines.pop_first();
            if let Some(mut request) = self
                .streams
                .get_mut(&id)
                .and_then(|stream| stream.take_request(&mut self.dispatch.requests))
            {
                if failed != Some(deadline)
                    && let Some(Some(message)) = request.take_ready()
                {
                    self.dispatch.session.as_ref().unwrap().dispatch_unary(request.finish(message));
                } else {
                    self.validate_discarded_request(request);
                }
            }
        }
    }

    fn validate_discarded_request(&mut self, request: PendingRequest) {
        Self::validate_request_headers(&self.connection, &mut self.error, request);
    }

    fn validate_request_headers(
        connection: &H2Connection,
        reader_error: &mut Option<RecvStreamError>,
        request: PendingRequest,
    ) {
        if request.validate_headers().is_err() && reader_error.is_none() {
            let error = RecvStreamError::CompressionError;
            *reader_error = Some(error);
            connection.commands.push(ConnectionCommand::Read(WriterMeta::Error(error)));
        }
    }

    /// Returns true when client delivery retired the receive entry.
    fn deliver(
        connection: &Resource<H2Connection>,
        dispatch: &mut RequestDispatch,
        error: &mut Option<RecvStreamError>,
        stream: &mut RecvStreamState,
        event: ReceivedEvent,
    ) -> bool {
        let timeline = connection.timeline;
        let id = stream.shared.id;
        let _time = timeline.scope(Step::ReadDeliver);
        timeline.point(id.as_u32(), "deliver");
        let end = match &event {
            ReceivedEvent::Headers { end_stream, .. } => *end_stream,
            ReceivedEvent::Data(data) => data.end_stream,
        };
        if end {
            timeline.point(id.as_u32(), "decoded");
        }
        match &mut stream.target {
            ReceiveTarget::ServerUnary(key) => {
                // A successful unary response carries the shared half-close to the writer.
                let defer_peer_end = end && matches!(&event, ReceivedEvent::Data(_));
                if end {
                    stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
                }
                let completed = key.and_then(|key| {
                    let _time = Timeline::server().scope(Step::ReadGrpcReceive);
                    let request = &mut dispatch.requests[key.get() - 1];
                    match request.receive(event) {
                        Ok(()) => request.take_ready(),
                        Err(status) => Some(Some(Err(status))),
                    }
                });
                if defer_peer_end && !matches!(&completed, Some(Some(Ok(_)))) {
                    connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(id)));
                }
                if let Some(message) = completed {
                    let request = dispatch.requests.remove(key.take().unwrap().get() - 1);
                    if let Some(deadline) = request.deadline() {
                        dispatch.deadlines.remove(&(deadline, id));
                    }
                    if let Some(message) = message {
                        dispatch.queue_unary(request.finish(message));
                    } else {
                        Self::validate_request_headers(connection, error, request);
                    }
                }
            }
            ReceiveTarget::ClientUnary(receiver) => {
                if end {
                    stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
                }
                let disposition = receiver.receive(event, end);
                return Self::finish_client_delivery(connection, stream, disposition, end);
            }
            ReceiveTarget::Buffered => match stream.shared.push_inbound(event) {
                Ok(()) => {
                    if end {
                        stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
                    }
                    stream.shared.wake_receiver();
                }
                Err(_) => {
                    stream.shared.fail_receiver(RecvStreamError::ResourceExhausted);
                    stream.failed = true;
                    connection.commands.push(ConnectionCommand::Read(WriterMeta::Reset(
                        id,
                        ErrorCode::EnhanceYourCalm,
                    )));
                }
            },
        }
        false
    }

    fn finish_client_delivery(
        connection: &Resource<H2Connection>,
        stream: &mut RecvStreamState,
        disposition: H2StreamDisposition,
        end: bool,
    ) -> bool {
        let id = stream.shared.id;
        match disposition {
            H2StreamDisposition::Continue => false,
            H2StreamDisposition::Complete => {
                Timeline::client().point(id.as_u32(), "completed");
                stream.target = ReceiveTarget::Buffered;
                connection.release_detached(&stream.shared)
            }
            H2StreamDisposition::Cancel => {
                stream.target = ReceiveTarget::Buffered;
                stream.failed = true;
                let state = stream.shared.state.fetch_or(STREAM_FAILED, Ordering::AcqRel);
                if state & STREAM_DETACHED == 0 {
                    connection
                        .commands
                        .push(ConnectionCommand::Read(WriterMeta::Reset(id, ErrorCode::Cancel)));
                } else if end {
                    connection.release_detached(&stream.shared);
                    return true;
                } else if state & STREAM_FAILED == 0 {
                    connection.commands.push(ConnectionCommand::Read(WriterMeta::ResetDetached(
                        stream.shared.clone(),
                    )));
                }
                false
            }
        }
    }

    fn drain_commands(&mut self) -> Option<RecvStreamError> {
        let mut closed = None;
        while let Some(command) = self.connection.reader_commands.pop() {
            match command {
                ReaderCommand::Register(shared, receiver) => {
                    self.register_stream(shared, receiver);
                }
                ReaderCommand::RegisterPackedBatch(registrations) => {
                    for (id, receiver) in registrations {
                        self.last_local_stream_id = self.last_local_stream_id.max(id.as_u32());
                        self.packed_receivers.insert(id, receiver);
                        if let Some((last, code)) = self.peer_goaway
                            && id.as_u32() > last.as_u32()
                        {
                            self.fail(id, RecvStreamError::UnprocessedByPeer(code));
                        }
                    }
                }
                ReaderCommand::CancelPacked(id) => self.cancel_packed(id),
                ReaderCommand::LocalOpened(id) => {
                    self.last_local_stream_id = self.last_local_stream_id.max(id)
                }
                ReaderCommand::Retire(id) => self.retire_stream(id),
                ReaderCommand::RetireBatch(ids) => {
                    for id in ids {
                        self.retire_stream(id);
                    }
                }
                ReaderCommand::Fail(id, error) => self.fail(id, error),
                ReaderCommand::Close(error) => {
                    self.closed = true;
                    closed = Some(error);
                }
            }
        }
        closed
    }

    fn register_stream(
        &mut self,
        shared: Resource<H2StreamShared>,
        receiver: Option<UnaryReceiver>,
    ) {
        let id = shared.id;
        self.streams.insert(id, RecvStreamState::new(shared, receiver, self.stream_window_size));
        if let Some((last, code)) = self.peer_goaway
            && id.as_u32() > last.as_u32()
        {
            self.fail(id, RecvStreamError::UnprocessedByPeer(code));
        }
    }

    fn materialize_receiver(&mut self, id: StreamId) {
        let Some(receiver) = self.packed_receivers.remove(&id) else { return };
        let Ok(shared) = self.connection.new_stream_shared(id, 0) else {
            self.publish(WriterMeta::Outgoing(H2Connection::reset_frame(
                id,
                ErrorCode::RefusedStream,
            )));
            self.connection.release_detached_slots(1);
            receiver.fail(RecvStreamError::ResourceExhausted);
            return;
        };
        shared.state.store(
            STREAM_WIRE_OPEN | STREAM_LOCAL_CLOSED | STREAM_CAN_DETACH | STREAM_DETACHED,
            Ordering::Release,
        );
        self.streams
            .insert(id, RecvStreamState::new(shared, Some(receiver), self.stream_window_size));
    }

    fn cancel_packed(&mut self, id: StreamId) {
        if self.packed_receivers.remove(&id).is_some() {
            self.publish(WriterMeta::Outgoing(H2Connection::reset_frame(id, ErrorCode::Cancel)));
            self.connection.release_detached_slots(1);
        } else if let Some(stream) = self.streams.get(&id)
            && stream.shared.state.load(Ordering::Acquire)
                & (STREAM_DETACHED | STREAM_FAILED | STREAM_REMOTE_CLOSED)
                == STREAM_DETACHED
        {
            self.publish(WriterMeta::Outgoing(H2Connection::reset_frame(id, ErrorCode::Cancel)));
            self.retire_stream(id);
        }
    }

    fn retire_stream(&mut self, id: StreamId) {
        if self.packed_receivers.remove(&id).is_some() {
            self.connection.release_detached_slots(1);
            return;
        }
        if self.packed_peers.remove(&id) {
            return;
        }
        let Some(mut stream) = self.streams.remove(&id) else { return };
        if self.role == ConnectionRole::Client {
            self.connection.release_detached(&stream.shared);
        }
        if let Some(request) = stream.take_request(&mut self.dispatch.requests) {
            if let Some(deadline) = request.deadline() {
                self.dispatch.deadlines.remove(&(deadline, id));
            }
            self.validate_discarded_request(request);
        }
    }
}

impl RequestDispatch {
    fn flush_packed_opens(&mut self, connection: &Resource<H2Connection>) {
        if self.packed_opens.is_empty() {
            return;
        }
        let requests = std::mem::take(&mut self.packed_opens);
        let batch = Arc::new(PeerBatch::default());
        connection.commands.push(ConnectionCommand::PreparePeers(batch.clone()));
        let connection = connection.clone();
        let session = self.session.as_ref().unwrap().clone();
        tokio::spawn(async move {
            let mut peers = Vec::with_capacity(requests.len());
            let mut ready = Vec::with_capacity(requests.len());
            for request in requests {
                let PackedRequest { id, headers, method, message } = request;
                let shared = connection.new_stream_shared(id, INITIAL_WINDOW_SIZE as u32).ok();
                if let Some(shared) = &shared {
                    shared.state.store(STREAM_WIRE_OPEN | STREAM_REMOTE_CLOSED, Ordering::Relaxed);
                    let stream = H2Stream::new(shared.clone(), connection.clone());
                    ready.push(ReadyRequest::from_packed(stream, headers, method, message));
                }
                peers.push((id, shared));
            }
            if batch.publish(peers) {
                connection.mark_work();
                connection.defer_writer();
                for request in ready {
                    session.dispatch_unary(request);
                }
            }
        });
    }

    fn queue_unary(&mut self, request: ReadyRequest) {
        self.ready.push(request);
        if self.ready.len() == DISPATCH_BATCH {
            self.flush_unary();
        }
    }

    fn flush_peer_opens(&mut self, connection: &H2Connection) {
        let meta = match self.peer_opens.len() {
            0 => return,
            1 => WriterMeta::PeerOpen(self.peer_opens.pop().unwrap()),
            _ => WriterMeta::PeerOpenBatch(std::mem::take(&mut self.peer_opens)),
        };
        connection.commands.push(ConnectionCommand::Read(meta));
    }

    fn flush_unary(&mut self) {
        match self.ready.len() {
            0 => {}
            1 => self.session.as_ref().unwrap().dispatch_unary(self.ready.pop().unwrap()),
            _ => {
                let requests = std::mem::take(&mut self.ready);
                let session = self.session.as_ref().unwrap().clone();
                tokio::spawn(async move {
                    for request in requests {
                        session.dispatch_unary(request);
                    }
                });
            }
        }
    }

    fn install_unary(
        &mut self,
        recv: &mut RecvStreamState,
        mut request: PendingRequest,
    ) -> Result<(), RecvStreamError> {
        recv.target = ReceiveTarget::ServerUnary(None);
        match request.take_ready() {
            Some(Some(message)) => {
                self.queue_unary(request.finish(message));
            }
            Some(None) => {
                request.validate_headers().map_err(|_| RecvStreamError::CompressionError)?
            }
            None => {
                if let Some(deadline) = request.deadline() {
                    self.deadlines.insert((deadline, recv.shared.id));
                }
                let key = NonZeroUsize::new(self.requests.insert(request) + 1);
                recv.target = ReceiveTarget::ServerUnary(key);
            }
        }
        Ok(())
    }
}

impl HeaderReception<'_> {
    fn deliver(
        mut self,
        entry: Entry<'_, StreamId, RecvStreamState>,
        block: IoBuf,
        end_stream: bool,
    ) -> Result<(), RecvStreamError> {
        match entry {
            Entry::Occupied(mut entry) => {
                if self.deliver_headers(Some(entry.get_mut()), block, end_stream)? {
                    entry.remove();
                }
                Ok(())
            }
            Entry::Vacant(_) => self.deliver_headers(None, block, end_stream).map(|_| ()),
        }
    }

    // Keep wire-order HPACK changes in the synchronous decoder. Only a block
    // that can use the existing unary handoff moves past this point.
    fn try_defer_headers(
        &mut self,
        recv: &mut RecvStreamState,
        block: IoBuf,
        end_stream: bool,
    ) -> Result<HeaderDelivery, RecvStreamError> {
        let trailers = recv.headers_received;
        let session = match self.connection.role {
            ConnectionRole::Server if !trailers => {
                let Some(session) = &self.dispatch.session else {
                    return Ok(HeaderDelivery::Decode(block));
                };
                Some(session)
            }
            // Informational, trailers-only and error responses use the full decoder.
            ConnectionRole::Client
                if trailers == end_stream
                    && matches!(&recv.target, ReceiveTarget::ClientUnary(receiver) if receiver.is_active()) =>
            {
                None
            }
            _ => return Ok(HeaderDelivery::Decode(block)),
        };
        let timeline = self.connection.timeline;
        let inspected = {
            let _time = timeline.scope(Step::ReadHpackScan);
            self.decoder.inspect(&block).map_err(|_| RecvStreamError::CompressionError)?
        };
        let Some(inspected) = inspected else { return Ok(HeaderDelivery::Decode(block)) };
        let server = if let Some(session) = session {
            if !Self::valid_request_headers(&inspected.early) {
                return Ok(HeaderDelivery::Decode(block));
            }
            let Some(route) = session.resolve_unary(&inspected.early) else {
                return Ok(HeaderDelivery::Decode(block));
            };
            Some((session, route))
        } else {
            if !UnaryReceiver::can_defer_headers(&inspected.early, trailers) {
                return Ok(HeaderDelivery::Decode(block));
            }
            None
        };
        let deferred = match self.decoder.try_defer(block, inspected) {
            Ok(deferred) => deferred,
            Err(block) => return Ok(HeaderDelivery::Decode(block)),
        };

        recv.headers_received = true;
        if let Some((session, route)) = server {
            if end_stream {
                recv.observe_peer_end(self.connection);
                recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
                timeline.point(recv.shared.id.as_u32(), "decoded");
            }
            let stream = H2Stream::new(recv.shared.clone(), self.connection.clone());
            let request = session.accept_deferred_unary(stream, deferred, route, end_stream);
            self.dispatch.install_unary(recv, request)?;
            return Ok(HeaderDelivery::Delivered { retire: false });
        }
        let ReceiveTarget::ClientUnary(receiver) = &mut recv.target else {
            unreachable!("only a unary receiver defers response headers");
        };
        let id = recv.shared.id;
        timeline.point(id.as_u32(), "deliver");
        if end_stream {
            timeline.point(id.as_u32(), "decoded");
            recv.remote_closed = true;
            if recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel) & STREAM_DETACHED
                == 0
            {
                self.connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(id)));
            }
        }
        let disposition =
            receiver.receive_deferred(deferred, trailers, self.connection.resource_id());
        let retire =
            H2Reader::finish_client_delivery(self.connection, recv, disposition, end_stream);
        Ok(HeaderDelivery::Delivered { retire })
    }

    fn valid_request_headers(headers: &HeaderBlock) -> bool {
        headers.pseudo.status.is_none()
            && headers.pseudo.method.is_some()
            && headers.pseudo.scheme.is_some()
            && headers.pseudo.path.is_some()
    }

    fn deliver_headers(
        &mut self,
        mut recv: Option<&mut RecvStreamState>,
        block: IoBuf,
        end_stream: bool,
    ) -> Result<bool, RecvStreamError> {
        // The fixed success trailers are independent of the dynamic table
        // and have their own cache alongside the ordinary exact-block cache.
        let role = self.connection.role;
        let timeline = self.connection.timeline;
        let fixed = role == ConnectionRole::Client && end_stream && {
            let wire = block.chunk();
            wire.len() == block.len() && wire == crate::protocol::grpc::server::ok_trailers_bytes()
        };
        if fixed
            && self.grpc_ok_trailers.is_some()
            && let Some(recv) = recv.as_deref_mut()
            && recv.headers_received
            && matches!(recv.target, ReceiveTarget::ClientUnary(_))
        {
            // The first occurrence validated this exact block against the
            // connection's HPACK limits. It has only grpc-status: 0.
            recv.observe_peer_end(self.connection);
            let id = recv.shared.id.as_u32();
            {
                let _time = timeline.scope(Step::ReadDeliver);
                timeline.point(id, "deliver");
                timeline.point(id, "decoded");
                recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
                let ReceiveTarget::ClientUnary(receiver) = &mut recv.target else { unreachable!() };
                let disposition = receiver.receive_fixed_success();
                return Ok(H2Reader::finish_client_delivery(
                    self.connection,
                    recv,
                    disposition,
                    true,
                ));
            }
        }
        let cached = {
            let _time = timeline.scope(Step::ReadHpackCache);
            if fixed { self.grpc_ok_trailers.clone() } else { self.decoder.cached(&block) }
        };
        let headers = if let Some(headers) = cached {
            headers
        } else {
            let delivery = match (role, recv.as_deref_mut()) {
                (ConnectionRole::Server, None) if self.dispatch.session.is_some() => {
                    return Err(RecvStreamError::ProtocolError);
                }
                (_, Some(recv)) if !fixed => self.try_defer_headers(recv, block, end_stream)?,
                _ => HeaderDelivery::Decode(block),
            };
            let block = match delivery {
                HeaderDelivery::Decode(block) => block,
                HeaderDelivery::Delivered { retire } => return Ok(retire),
            };
            let _time = timeline.scope(Step::ReadHpack);
            let headers = if fixed {
                self.decoder.decode(block)
            } else {
                self.decoder.decode_cache_miss(block)
            }
            .map_err(|_| RecvStreamError::CompressionError)?;
            if fixed {
                *self.grpc_ok_trailers = Some(headers.clone());
            }
            headers
        };
        let Some(recv) = recv else {
            return Err(RecvStreamError::ProtocolError);
        };
        let trailers = recv.headers_received;
        let mut grpc = false;
        if trailers {
            if !end_stream || headers.pseudo.status.is_some() || headers.pseudo.has_request_fields()
            {
                return Err(RecvStreamError::ProtocolError);
            }
        } else {
            match role {
                ConnectionRole::Client => {
                    let Some(status) = headers.pseudo.status else {
                        return Err(RecvStreamError::ProtocolError);
                    };
                    if headers.pseudo.has_request_fields() {
                        return Err(RecvStreamError::ProtocolError);
                    }
                    if (100..200).contains(&status) {
                        if end_stream {
                            return Err(RecvStreamError::ProtocolError);
                        }
                    } else {
                        recv.headers_received = true;
                    }
                }
                ConnectionRole::Server => {
                    if !Self::valid_request_headers(&headers) {
                        return Err(RecvStreamError::ProtocolError);
                    }
                    grpc = is_grpc(&headers);
                    recv.check_body_size = !grpc && self.has_body_size_limit;
                    recv.headers_received = true;
                }
            }
        }
        if end_stream {
            recv.observe_peer_end(self.connection);
        }
        if role == ConnectionRole::Server && !trailers {
            let accepted = AcceptedStream {
                stream: H2Stream::new(recv.shared.clone(), self.connection.clone()),
                headers,
                end_stream,
            };
            if end_stream {
                Timeline::server().point(recv.shared.id.as_u32(), "decoded");
                recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
            }
            if let Some(session) = &self.dispatch.session {
                if let Some(request) = session.accept(accepted, grpc) {
                    self.dispatch.install_unary(recv, request)?;
                }
            } else {
                #[cfg(test)]
                if let Err(rejected) = self.connection.accepted_streams.push(accepted) {
                    recv.failed = true;
                    recv.shared.fail_receiver(RecvStreamError::ResourceExhausted);
                    self.connection.commands.push(ConnectionCommand::Read(WriterMeta::Reset(
                        recv.shared.id,
                        ErrorCode::RefusedStream,
                    )));
                    // Dropping endpoints earlier could publish a competing CANCEL.
                    drop(rejected);
                } else {
                    self.connection.accepted_notify.notify_one();
                }
                #[cfg(not(test))]
                unreachable!("only a server session can accept peer streams");
            }
            return Ok(false);
        }
        Ok(H2Reader::deliver(
            self.connection,
            self.dispatch,
            self.error,
            recv,
            ReceivedEvent::Headers { headers, end_stream, trailers },
        ))
    }
}

impl H2Reader {
    fn read_available(&mut self) -> Result<(), RecvStreamError> {
        let _time = self.timeline.scope(Step::ReadAvailable);
        self.read_ready = false;
        let mut frames = 0;
        self.decode_frames(&mut frames)?;
        if self.error.is_some() {
            return Ok(());
        }
        let result = {
            let reserve_time = self.timeline.scope(Step::ReadReserve);
            let mut reservation = self.input.reserve::<READV_SLICES>();
            let result = {
                let mut slices = reservation.io_slices();
                drop(reserve_time);
                let _time = self.timeline.scope(Step::ReadSyscall);
                self.connection.socket.transport().try_read_vectored(&mut slices)
            };
            if let Ok(read) = result {
                #[cfg(feature = "profile")]
                {
                    self.read_at = self.timeline.now();
                }
                reservation.commit(read);
            }
            result
        };
        match result {
            Ok(0) => return Err(RecvStreamError::ConnectionClosed),
            Ok(read) => {
                if let Some(events) = profile::events() {
                    events.record(ProfileEvent::H2ReadOkBytes, read as u64);
                }
                if let Some(error) = self.drain_commands() {
                    return Err(error);
                }
                self.decode_frames(&mut frames)?;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => return Err(RecvStreamError::ConnectionClosed),
        }
        if frames != 0
            && let Some(events) = profile::events()
        {
            events.record(ProfileEvent::H2ReadFrames, frames as u64);
        }
        Ok(())
    }

    fn decode_frames(&mut self, frames: &mut usize) -> Result<(), RecvStreamError> {
        loop {
            if self.role == ConnectionRole::Client
                && self.continuation.is_none()
                && self.grpc_ok_trailers.is_some()
                && self.try_handle_packed_unary()
            {
                *frames += 3;
                continue;
            }
            if self.role == ConnectionRole::Server
                && self.peer_settings_received
                && self.continuation.is_none()
                && self.try_handle_packed_request()
            {
                *frames += 2;
                continue;
            }
            // The writer must see these opens before later wire control or
            // responses from a batch of handlers.
            self.dispatch.flush_packed_opens(&self.connection);
            self.dispatch.flush_peer_opens(&self.connection);
            let decode_time = self.timeline.scope(Step::ReadFrameDecode);
            let decoded = frame::decode(&mut self.input, self.local_max_frame_size)
                .map_err(|_| RecvStreamError::ProtocolError)?;
            drop(decode_time);
            let Some(frame) = decoded else {
                break;
            };
            let header = frame.header;
            #[cfg(feature = "profile")]
            if header.flags.contains(FrameFlags::END_STREAM)
                && matches!(header.kind, FrameKind::Data | FrameKind::Headers)
                && let Some(at) = self.read_at
            {
                self.timeline.point_at(header.stream_id.as_u32(), "socket_read", at);
            }
            let handle_time = self.timeline.scope(Step::ReadFrameHandle);
            if let Err(error) = self.handle_inbound_frame(frame) {
                log::warn!(
                    "HTTP/2 inbound frame rejected: socket={}, kind={:?}, stream={:?}, error={error:?}",
                    self.connection.socket.id().as_u64(),
                    header.kind,
                    header.stream_id
                );
                return Err(error);
            }
            drop(handle_time);
            *frames += 1;
            if self.error.is_some() {
                break;
            }
        }
        Ok(())
    }

    fn try_handle_packed_unary(&mut self) -> bool {
        let initial = crate::protocol::grpc::server::ok_headers_bytes();
        let Some((id, data_offset, data, end)) = packed_unary_frames(
            self.input.chunk(),
            initial,
            crate::protocol::grpc::server::ok_trailers_bytes(),
            self.local_max_frame_size,
        ) else {
            return false;
        };
        let bytes = data.len();
        if self.connection_recv_window < bytes as i64
            || !self.hpack_decoder.has_cached_block(initial)
        {
            return false;
        }
        let (shared, mut receiver) = if let hashbrown::hash_map::Entry::Occupied(mut entry) =
            self.packed_receivers.entry(id)
        {
            if bytes > self.stream_window_size as usize
                || !entry.get_mut().accepts_packed_message(data)
            {
                return false;
            }
            (None, entry.remove())
        } else {
            let Entry::Occupied(mut entry) = self.streams.entry(id) else { return false };
            let recv = entry.get_mut();
            if recv.headers_received
                || recv.remote_closed
                || recv.failed
                || recv.recv_window < bytes as i64
                || recv.shared.state.load(Ordering::Acquire) & STREAM_DETACHED == 0
            {
                return false;
            }
            let ReceiveTarget::ClientUnary(receiver) = &mut recv.target else { return false };
            if !receiver.accepts_packed_message(data) {
                return false;
            }
            let mut recv = entry.remove();
            let receiver = recv.take_receiver().unwrap();
            (Some(recv.shared), receiver)
        };

        let _time = self.timeline.scope(Step::ReadFrameHandle);
        let payload = self.input.split_after_prefix_discarding_tail(
            data_offset + MESSAGE_PREFIX_LEN,
            bytes - MESSAGE_PREFIX_LEN,
            end - data_offset - bytes,
        );
        self.connection_recv_window -= bytes as i64;
        let retired = shared.map(|shared| {
            let _ = shared.state.try_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                Some((state | STREAM_REMOTE_CLOSED) & !STREAM_DETACHED)
            });
            RetiredH2Stream { _stream: shared }
        });
        self.released_packed_slots += 1;
        #[cfg(feature = "profile")]
        if let Some(at) = self.read_at {
            self.timeline.point_at(id.as_u32(), "socket_read", at);
        }
        self.timeline.point(id.as_u32(), "decoded");
        let (completed, activity) = receiver.receive_packed_success(payload, retired);
        if completed {
            self.timeline.point(id.as_u32(), "completed");
        }
        if let Some(activity) = activity {
            self.packed_activity.push(activity);
        }
        self.packed_bytes_consumed += bytes;
        true
    }

    fn try_handle_packed_request(&mut self) -> bool {
        use frame::FRAME_HEADER_LEN;

        let Some(session) = self.dispatch.session.as_ref() else { return false };
        let Some((first, headers, rest)) =
            contiguous_frame(self.input.chunk(), self.local_max_frame_size)
        else {
            return false;
        };
        let id = first.stream_id;
        if first.kind != FrameKind::Headers
            || first.flags.bits() != FrameFlags::END_HEADERS
            || !id.is_client_initiated()
            || id.as_u32() <= self.last_peer_stream_id
        {
            return false;
        }
        let Some((second, data, _)) = contiguous_frame(rest, self.local_max_frame_size) else {
            return false;
        };
        let bytes = data.len();
        if second.kind != FrameKind::Data
            || second.flags.bits() != FrameFlags::END_STREAM
            || second.stream_id != id
            || bytes > self.stream_window_size as usize
            || self.connection_recv_window < bytes as i64
            || !session.accepts_packed_unary(data)
        {
            return false;
        }
        let Some(headers) = self.hpack_decoder.cached_wire(headers) else { return false };
        let method = if let Some((previous, method)) = &self.dispatch.packed_route
            && headers.shares_storage(previous)
        {
            *method
        } else {
            let Some(route) = session.resolve_unary(&headers) else { return false };
            if route.1.has_deadline() {
                return false;
            }
            self.dispatch.packed_route = Some((headers.clone(), route.0));
            route.0
        };
        let recv = if self.max_peer_streams.is_some() {
            let Some(recv) = self.open_peer_stream(id) else { return false };
            Some(recv)
        } else {
            self.last_peer_stream_id = id.as_u32();
            None
        };

        let _time = self.timeline.scope(Step::ReadFrameHandle);
        let message = self.input.split_after_prefix(
            2 * FRAME_HEADER_LEN + first.length as usize + MESSAGE_PREFIX_LEN,
            bytes - MESSAGE_PREFIX_LEN,
        );
        self.connection_recv_window -= bytes as i64;
        #[cfg(feature = "profile")]
        if let Some(at) = self.read_at {
            self.timeline.point_at(id.as_u32(), "socket_read", at);
        }
        self.timeline.point(id.as_u32(), "decoded");
        if let Some(mut recv) = recv {
            recv.recv_window -= bytes as i64;
            recv.target = ReceiveTarget::ServerUnary(None);
            recv.headers_received = true;
            recv.remote_closed = true;
            recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
            self.dispatch.peer_opens.push(recv.shared.clone());
            let stream = H2Stream::new(recv.shared.clone(), self.connection.clone());
            self.streams.insert(id, recv);
            if self.dispatch.ready.len() + 1 == DISPATCH_BATCH {
                self.dispatch.flush_peer_opens(&self.connection);
            }
            self.dispatch.queue_unary(ReadyRequest::from_packed(stream, headers, method, message));
        } else {
            self.packed_peers.insert(id);
            self.dispatch.packed_opens.push(PackedRequest { id, headers, method, message });
            if self.dispatch.packed_opens.len() == PREPARE_BATCH {
                self.dispatch.flush_packed_opens(&self.connection);
            }
        }
        self.packed_bytes_consumed += bytes;
        true
    }

    fn handle_inbound_frame(&mut self, frame: Frame) -> Result<(), RecvStreamError> {
        if let Some(continuation) = self.continuation.as_ref() {
            if frame.header.kind != FrameKind::Continuation
                || frame.header.stream_id != continuation.stream_id
            {
                return Err(RecvStreamError::ProtocolError);
            }
        } else if frame.header.kind == FrameKind::Continuation {
            return Err(RecvStreamError::ProtocolError);
        }
        if !self.peer_settings_received
            && (frame.header.kind != FrameKind::Settings
                || frame.header.flags.contains(FrameFlags::ACK))
        {
            return Err(RecvStreamError::ProtocolError);
        }
        match frame.header.kind {
            FrameKind::Settings => {
                if !frame.header.stream_id.is_connection() {
                    return Err(RecvStreamError::ProtocolError);
                }
                if frame.header.flags.contains(FrameFlags::ACK) {
                    if !frame.payload.is_empty() {
                        return Err(RecvStreamError::ProtocolError);
                    }
                } else {
                    Settings::default()
                        .apply_payload(&frame.payload)
                        .map_err(|_| RecvStreamError::ProtocolError)?;
                    self.peer_settings_received = true;
                    self.publish(WriterMeta::Incoming(frame));
                }
            }
            FrameKind::Data => {
                let id = frame.header.stream_id;
                if id.is_connection() {
                    return Err(RecvStreamError::ProtocolError);
                }
                self.materialize_receiver(id);
                let Some(recv) = self.streams.get_mut(&id) else {
                    let local = id.is_client_initiated() == (self.role == ConnectionRole::Client);
                    let last =
                        if local { self.last_local_stream_id } else { self.last_peer_stream_id };
                    if id.as_u32() > last {
                        return Err(RecvStreamError::ProtocolError);
                    }
                    return self.discard_closed_stream_data(frame.payload.len());
                };
                if recv.remote_closed || recv.failed {
                    return self.discard_closed_stream_data(frame.payload.len());
                }
                if !recv.headers_received {
                    return Err(RecvStreamError::ProtocolError);
                }
                let bytes = frame.payload.len();
                self.connection_recv_window -= bytes as i64;
                recv.recv_window -= bytes as i64;
                if self.connection_recv_window < 0 || recv.recv_window < 0 {
                    return Err(RecvStreamError::ProtocolError);
                }
                recv.received_body_bytes = recv
                    .received_body_bytes
                    .checked_add(bytes)
                    .ok_or(RecvStreamError::ResourceExhausted)?;
                if recv.check_body_size
                    && self.max_body_size.is_some_and(|limit| recv.received_body_bytes > limit)
                {
                    drop(FlowCredit::new(recv.shared.connection, recv.shared.id(), bytes));
                    self.fail(id, RecvStreamError::ResourceExhausted);
                    self.publish(WriterMeta::Reset(id, ErrorCode::Cancel));
                    return Ok(());
                }
                let end_stream = frame.header.flags.contains(FrameFlags::END_STREAM);
                if end_stream {
                    if matches!(recv.target, ReceiveTarget::ServerUnary(_)) {
                        recv.remote_closed = true;
                    } else {
                        recv.observe_peer_end(&self.connection);
                    }
                }
                // Unary decoders consume DATA synchronously on this reader.
                // Streaming buffers can outlive delivery and return their own credit.
                let unary = !matches!(recv.target, ReceiveTarget::Buffered);
                let replenish_stream = unary
                    && !end_stream
                    && self.stream_window_size as i64 - recv.recv_window
                        >= self.connection.stream_window_update_threshold as i64;
                let event = ReceivedEvent::Data(ReceivedData {
                    payload: frame.payload,
                    end_stream,
                    credit: if unary {
                        None
                    } else {
                        FlowCredit::new(recv.shared.connection, recv.shared.id(), bytes)
                    },
                });
                if Self::deliver(&self.connection, &mut self.dispatch, &mut self.error, recv, event)
                {
                    self.streams.remove(&id);
                }
                if unary {
                    self.return_unary_credit(id, bytes, replenish_stream);
                }
            }
            FrameKind::Headers => self.handle_headers(frame)?,
            FrameKind::Continuation => self.handle_continuation(frame)?,
            FrameKind::Ping => {
                if !frame.header.stream_id.is_connection() || frame.payload.len() != 8 {
                    return Err(RecvStreamError::ProtocolError);
                }
                if !frame.header.flags.contains(FrameFlags::ACK) {
                    let mut frame = frame;
                    frame.header.flags = FrameFlags::new(FrameFlags::ACK);
                    self.publish(WriterMeta::Outgoing(frame));
                }
            }
            FrameKind::WindowUpdate => {
                if frame.payload.len() != 4 {
                    return Err(RecvStreamError::ProtocolError);
                }
                let mut bytes = [0; 4];
                for (target, byte) in bytes.iter_mut().zip(frame.payload.chunks().flatten()) {
                    *target = *byte;
                }
                if u32::from_be_bytes(bytes) & 0x7fff_ffff == 0 {
                    return Err(RecvStreamError::ProtocolError);
                }
                let id = frame.header.stream_id;
                if !id.is_connection() {
                    if self.packed_receivers.contains_key(&id) {
                        return Ok(());
                    }
                    if let Some(stream) = self.streams.get(&id) {
                        if stream.failed {
                            return Ok(());
                        }
                    } else if !self.packed_peers.contains(&id) {
                        let local =
                            id.is_client_initiated() == (self.role == ConnectionRole::Client);
                        let last = if local {
                            self.last_local_stream_id
                        } else {
                            self.last_peer_stream_id
                        };
                        if id.as_u32() <= last {
                            return Ok(());
                        }
                    }
                }
                self.publish(WriterMeta::Incoming(frame));
            }
            FrameKind::RstStream => self.handle_reset(frame)?,
            FrameKind::GoAway => self.handle_goaway(frame)?,
            FrameKind::Priority | FrameKind::PushPromise => {
                return Err(RecvStreamError::ProtocolError);
            }
            FrameKind::Unknown(_) => {}
        }
        Ok(())
    }

    fn discard_closed_stream_data(&mut self, bytes: usize) -> Result<(), RecvStreamError> {
        self.connection_recv_window -= bytes as i64;
        if self.connection_recv_window < 0 {
            return Err(RecvStreamError::ProtocolError);
        }
        if bytes != 0 {
            self.connection_recv_window += bytes as i64;
            self.publish(WriterMeta::Outgoing(H2Connection::window_update_frame(
                StreamId::CONNECTION,
                bytes as u32,
            )));
        }
        Ok(())
    }

    fn fail(&mut self, id: StreamId, error: RecvStreamError) {
        if let Some(receiver) = self.packed_receivers.remove(&id) {
            self.connection.release_detached_slots(1);
            receiver.fail(error);
            return;
        }
        if self.packed_peers.remove(&id) {
            return;
        }
        let mut discarded = None;
        if let Some(stream) = self.streams.get_mut(&id) {
            if !stream.failed {
                stream.failed = true;
                stream.shared.fail_receiver(error);
                match std::mem::replace(&mut stream.target, ReceiveTarget::Buffered) {
                    ReceiveTarget::ClientUnary(receiver) => receiver.fail(error),
                    ReceiveTarget::ServerUnary(key) => {
                        stream.target = ReceiveTarget::ServerUnary(None);
                        if let Some(key) = key {
                            let request = self.dispatch.requests.remove(key.get() - 1);
                            if let Some(deadline) = request.deadline() {
                                self.dispatch.deadlines.remove(&(deadline, id));
                            }
                            discarded = Some(request);
                        }
                    }
                    ReceiveTarget::Buffered => {}
                }
            }
            if self.connection.release_detached(&stream.shared) {
                self.streams.remove(&id);
            }
        }
        if let Some(request) = discarded {
            self.validate_discarded_request(request);
        }
    }

    fn handle_reset(&mut self, frame: Frame) -> Result<(), RecvStreamError> {
        if frame.header.stream_id.is_connection() || frame.payload.len() != 4 {
            return Err(RecvStreamError::ProtocolError);
        }
        let id = frame.header.stream_id;
        let reset_error = || {
            let mut code = [0; 4];
            for (target, byte) in code.iter_mut().zip(frame.payload.chunks().flatten()) {
                *target = *byte;
            }
            RecvStreamError::Reset(u32::from_be_bytes(code))
        };
        if let Some(receiver) = self.packed_receivers.remove(&id) {
            self.connection.release_detached_slots(1);
            receiver.fail(reset_error());
            return Ok(());
        }
        if self.packed_peers.contains(&id) {
            self.connection.packed_resets.get_or_init(Default::default).lock().unwrap().insert(id);
            self.publish(WriterMeta::CancelPackedPeer(id));
            return Ok(());
        }
        if let Some(stream) = self.streams.get(&id) {
            if stream.failed {
                return Ok(());
            }
            let error = reset_error();
            if stream.remote_closed {
                stream.shared.cancel_observer();
            } else {
                self.fail(id, error);
            }
            if id.is_client_initiated() == (self.role == ConnectionRole::Client) {
                self.last_local_stream_id = self.last_local_stream_id.max(id.as_u32());
            }
        } else {
            let local = id.is_client_initiated() == (self.role == ConnectionRole::Client);
            let last = if local { self.last_local_stream_id } else { self.last_peer_stream_id };
            if id.as_u32() > last {
                return Err(RecvStreamError::ProtocolError);
            }
            return Ok(());
        }
        self.publish(WriterMeta::Incoming(frame));
        Ok(())
    }

    fn handle_goaway(&mut self, frame: Frame) -> Result<(), RecvStreamError> {
        if !frame.header.stream_id.is_connection() || frame.payload.len() < 8 {
            return Err(RecvStreamError::ProtocolError);
        }
        let mut prefix = [0; 8];
        for (target, byte) in prefix.iter_mut().zip(frame.payload.chunks().flatten()) {
            *target = *byte;
        }
        let id = u32::from_be_bytes(prefix[..4].try_into().unwrap()) & 0x7fff_ffff;
        let code = u32::from_be_bytes(prefix[4..].try_into().unwrap());
        let last = StreamId::new(id).ok_or(RecvStreamError::ProtocolError)?;
        if self.peer_goaway.is_some_and(|(old, _)| last.as_u32() > old.as_u32()) {
            return Err(RecvStreamError::ProtocolError);
        }
        // A rejected caller may immediately retry. Stop new opens before
        // publishing that failure, even if the protocol owner is busy.
        let _ = self.connection.state.compare_exchange(
            CONNECTION_OPEN,
            CONNECTION_DRAINING,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.peer_goaway = Some((last, code));
        let failed: Vec<_> = self
            .streams
            .keys()
            .chain(self.packed_receivers.keys())
            .copied()
            .filter(|id| {
                id.is_client_initiated() == (self.role == ConnectionRole::Client)
                    && id.as_u32() > last.as_u32()
            })
            .collect();
        for id in failed {
            self.fail(id, RecvStreamError::UnprocessedByPeer(code));
        }
        self.publish(WriterMeta::Incoming(frame));
        Ok(())
    }

    fn open_peer_stream(&mut self, id: StreamId) -> Option<RecvStreamState> {
        if self.max_peer_streams.is_some_and(|limit| {
            let limit = limit as usize;
            self.streams.len() >= limit
                && self
                    .streams
                    .values()
                    .filter(|recv| {
                        !recv.failed
                            && !(recv.remote_closed
                                && recv.shared.state.load(Ordering::Acquire) & STREAM_LOCAL_CLOSED
                                    != 0)
                    })
                    .take(limit)
                    .count()
                    == limit
        }) {
            return None;
        }
        let shared = self.connection.new_stream_shared(id, INITIAL_WINDOW_SIZE as u32).ok()?;
        self.last_peer_stream_id = id.as_u32();
        shared.state.fetch_or(STREAM_WIRE_OPEN, Ordering::Release);
        Some(RecvStreamState::new(shared, None, self.stream_window_size))
    }

    fn return_unary_credit(&mut self, id: StreamId, bytes: usize, replenish_stream: bool) {
        // Streaming and unary share one connection window. Each alone
        // may be below the update threshold while their sum exceeds it.
        if self.connection.consume_connection_bytes(bytes) {
            self.drain_receive_credits();
        }
        if replenish_stream
            && let Some(stream) = self.streams.get_mut(&id)
            && !stream.failed
        {
            let consumed = self.stream_window_size as i64 - stream.recv_window;
            stream.recv_window += consumed;
            self.publish(WriterMeta::Outgoing(H2Connection::window_update_frame(
                id,
                consumed as u32,
            )));
        }
    }

    fn drain_receive_credits(&mut self) {
        if self.connection.credit_notified.swap(false, Ordering::AcqRel) {
            let consumed = self.connection.recv_consumed.swap(0, Ordering::AcqRel);
            if consumed > 0 {
                self.connection_recv_window += consumed as i64;
                self.publish(WriterMeta::Outgoing(H2Connection::window_update_frame(
                    StreamId::CONNECTION,
                    consumed as u32,
                )));
            }
        }
        let Some(ready_credits) = self.connection.ready_credits.get() else { return };
        while let Some(shared) = ready_credits.pop() {
            // Rearm before taking credits so a concurrent drop cannot observe
            // the old notification bit after the counter has been drained.
            shared.credit_ready.store(false, Ordering::Release);
            let consumed = shared.recv_consumed.swap(0, Ordering::AcqRel);
            if let Some(stream) = self.streams.get_mut(&shared.id)
                && consumed > 0
                && !stream.failed
            {
                stream.recv_window += consumed as i64;
                self.publish(WriterMeta::Outgoing(H2Connection::window_update_frame(
                    shared.id,
                    consumed as u32,
                )));
            }
        }
    }
}

fn contiguous_frame(input: &[u8], max_frame_size: u32) -> Option<(FrameHeader, &[u8], &[u8])> {
    let header = FrameHeader::parse(input.first_chunk()?);
    if header.length > max_frame_size {
        return None;
    }
    let (payload, rest) =
        input.get(frame::FRAME_HEADER_LEN..)?.split_at_checked(header.length as usize)?;
    Some((header, payload, rest))
}

// Leave fragmented and interleaved responses to the regular frame reader.
fn packed_unary_frames<'a>(
    input: &'a [u8],
    initial: &[u8],
    trailers: &[u8],
    max_frame_size: u32,
) -> Option<(StreamId, usize, &'a [u8], usize)> {
    use frame::FRAME_HEADER_LEN;

    let first = FrameHeader::parse(input.first_chunk()?);
    if first.kind != FrameKind::Headers
        || first.flags.bits() != FrameFlags::END_HEADERS
        || first.length as usize != initial.len()
    {
        return None;
    }
    let (header_block, rest) = input.get(FRAME_HEADER_LEN..)?.split_at_checked(initial.len())?;
    if header_block != initial {
        return None;
    }
    let data_header = FrameHeader::parse(rest.first_chunk()?);
    if data_header.kind != FrameKind::Data
        || data_header.flags.bits() != 0
        || data_header.stream_id != first.stream_id
        || data_header.length > max_frame_size
    {
        return None;
    }
    let (data, rest) =
        rest.get(FRAME_HEADER_LEN..)?.split_at_checked(data_header.length as usize)?;
    let trailer = FrameHeader::parse(rest.first_chunk()?);
    if trailer.kind != FrameKind::Headers
        || trailer.flags.bits() != FrameFlags::END_HEADERS | FrameFlags::END_STREAM
        || trailer.stream_id != first.stream_id
        || trailer.length as usize != trailers.len()
        || !rest.get(FRAME_HEADER_LEN..)?.starts_with(trailers)
    {
        return None;
    }
    let data_offset = 2 * FRAME_HEADER_LEN + initial.len();
    Some((
        first.stream_id,
        data_offset,
        data,
        data_offset + data.len() + FRAME_HEADER_LEN + trailers.len(),
    ))
}

impl H2Reader {
    fn handle_headers(&mut self, frame: Frame) -> Result<(), RecvStreamError> {
        let id = frame.header.stream_id;
        if id.is_connection() {
            return Err(RecvStreamError::ProtocolError);
        }
        self.materialize_receiver(id);
        if self.packed_peers.contains(&id) {
            return Err(RecvStreamError::ProtocolError);
        }
        // Only odd IDs above the peer watermark can open a new server-side
        // receive stream. They cannot already have a receive table entry.
        let entry = if self.role == ConnectionRole::Server
            && id.is_client_initiated()
            && id.as_u32() > self.last_peer_stream_id
        {
            let Some(stream) = self.open_peer_stream(id) else {
                self.last_peer_stream_id = id.as_u32();
                self.discard_closed_headers(frame)?;
                self.publish(WriterMeta::Outgoing(H2Connection::reset_frame(
                    id,
                    ErrorCode::RefusedStream,
                )));
                return Ok(());
            };
            self.publish(WriterMeta::PeerOpen(stream.shared.clone()));
            self.streams.entry(id).insert_entry(stream)
        } else {
            match self.streams.entry(id) {
                Entry::Occupied(entry) => {
                    if entry.get().failed {
                        return self.discard_closed_headers(frame);
                    }
                    if entry.get().remote_closed {
                        return Err(RecvStreamError::ProtocolError);
                    }
                    entry
                }
                Entry::Vacant(_) => {
                    let local = id.is_client_initiated() == (self.role == ConnectionRole::Client);
                    let last =
                        if local { self.last_local_stream_id } else { self.last_peer_stream_id };
                    if id.as_u32() <= last {
                        return self.discard_closed_headers(frame);
                    }
                    return Err(RecvStreamError::ProtocolError);
                }
            }
        };
        let flags = frame.header.flags;
        let block = header_fragment(frame.payload, flags)?;
        let end_stream = flags.contains(FrameFlags::END_STREAM);
        if flags.contains(FrameFlags::END_HEADERS) {
            return HeaderReception {
                connection: &self.connection,
                decoder: &mut self.hpack_decoder,
                grpc_ok_trailers: &mut self.grpc_ok_trailers,
                dispatch: &mut self.dispatch,
                error: &mut self.error,
                has_body_size_limit: self.max_body_size.is_some(),
            }
            .deliver(Entry::Occupied(entry), block, end_stream);
        }
        if block.len() > self.hpack_decoder.max_header_block_size() {
            return Err(RecvStreamError::ProtocolError);
        }
        self.continuation =
            Some(HeaderContinuation { stream_id: id, block, end_stream, discard: false });
        Ok(())
    }

    fn discard_closed_headers(&mut self, frame: Frame) -> Result<(), RecvStreamError> {
        let block = header_fragment(frame.payload, frame.header.flags)?;
        if frame.header.flags.contains(FrameFlags::END_HEADERS) {
            self.hpack_decoder.decode(block).map_err(|_| RecvStreamError::CompressionError)?;
        } else {
            if block.len() > self.hpack_decoder.max_header_block_size() {
                return Err(RecvStreamError::ProtocolError);
            }
            self.continuation = Some(HeaderContinuation {
                stream_id: frame.header.stream_id,
                block,
                end_stream: frame.header.flags.contains(FrameFlags::END_STREAM),
                discard: true,
            });
        }
        Ok(())
    }

    fn handle_continuation(&mut self, mut frame: Frame) -> Result<(), RecvStreamError> {
        let Some(mut continuation) = self.continuation.take() else {
            return Err(RecvStreamError::ProtocolError);
        };
        continuation.block.append_movable(&mut frame.payload);
        if continuation.block.len() > self.hpack_decoder.max_header_block_size() {
            return Err(RecvStreamError::ProtocolError);
        }
        if frame.header.flags.contains(FrameFlags::END_HEADERS) {
            if continuation.discard {
                self.hpack_decoder
                    .decode(continuation.block)
                    .map(|_| ())
                    .map_err(|_| RecvStreamError::CompressionError)
            } else {
                HeaderReception {
                    connection: &self.connection,
                    decoder: &mut self.hpack_decoder,
                    grpc_ok_trailers: &mut self.grpc_ok_trailers,
                    dispatch: &mut self.dispatch,
                    error: &mut self.error,
                    has_body_size_limit: self.max_body_size.is_some(),
                }
                .deliver(
                    self.streams.entry(continuation.stream_id),
                    continuation.block,
                    continuation.end_stream,
                )
            }
        } else {
            self.continuation = Some(continuation);
            Ok(())
        }
    }
}

fn header_fragment(mut payload: IoBuf, flags: FrameFlags) -> Result<IoBuf, RecvStreamError> {
    let padding = if flags.contains(FrameFlags::PADDED) {
        if payload.is_empty() {
            return Err(RecvStreamError::ProtocolError);
        }
        usize::from(payload.get_u8())
    } else {
        0
    };
    if flags.contains(FrameFlags::PRIORITY) {
        if payload.len() < 5 {
            return Err(RecvStreamError::ProtocolError);
        }
        payload.consume(5);
    }
    let len = payload.len().checked_sub(padding).ok_or(RecvStreamError::ProtocolError)?;
    Ok(payload.split_to(len))
}

#[cfg(test)]
mod tests {
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::transport::TcpTransport;

    #[test]
    fn packed_unary_requires_complete_frames_for_one_stream() {
        let initial = b"headers";
        let payload = b"message";
        let trailers = b"trailers";
        let stream_id = StreamId::new(1).unwrap();
        let mut wire = Vec::new();
        for (kind, flags, bytes) in [
            (FrameKind::Headers, FrameFlags::END_HEADERS, &initial[..]),
            (FrameKind::Data, 0, &payload[..]),
            (FrameKind::Headers, FrameFlags::END_HEADERS | FrameFlags::END_STREAM, &trailers[..]),
        ] {
            let mut header = [0; frame::FRAME_HEADER_LEN];
            FrameHeader {
                length: bytes.len() as u32,
                kind,
                flags: FrameFlags::new(flags),
                stream_id,
            }
            .encode_into(&mut header);
            wire.extend_from_slice(&header);
            wire.extend_from_slice(bytes);
        }

        let (id, data_offset, data, end) =
            packed_unary_frames(&wire, initial, trailers, frame::DEFAULT_MAX_FRAME_SIZE).unwrap();
        assert_eq!(id, stream_id);
        assert_eq!(data, payload);
        assert_eq!(&wire[data_offset..][..payload.len()], payload);
        assert_eq!(end, wire.len());
        for cutoff in 0..wire.len() {
            assert!(
                packed_unary_frames(
                    &wire[..cutoff],
                    initial,
                    trailers,
                    frame::DEFAULT_MAX_FRAME_SIZE
                )
                .is_none()
            );
        }
        wire[data_offset - 1] = 3;
        assert!(
            packed_unary_frames(&wire, initial, trailers, frame::DEFAULT_MAX_FRAME_SIZE).is_none()
        );
    }

    #[tokio::test]
    async fn streaming_and_unary_contribute_to_one_connection_update() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        let socket = TcpSocket::resource_pool()
            .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
            .unwrap();
        let (connection, mut reader) = H2Connection::with_input(
            ConnectionRole::Client,
            socket,
            IoBuf::new(),
            None,
            Http2Options::default(),
        )
        .unwrap();
        let stream = connection
            .new_stream_shared(StreamId::new(1).unwrap(), INITIAL_WINDOW_SIZE as u32)
            .unwrap();
        reader.connection_recv_window -= CONNECTION_WINDOW_UPDATE_THRESHOLD as i64;
        drop(FlowCredit::new(connection.resource_id(), stream.id(), 1));
        assert!(connection.commands.is_empty());
        reader.return_unary_credit(
            StreamId::new(3).unwrap(),
            CONNECTION_WINDOW_UPDATE_THRESHOLD - 1,
            false,
        );
        assert_eq!(reader.connection_recv_window, LOCAL_CONNECTION_RECV_WINDOW as i64);
        let Some(ConnectionCommand::Read(WriterMeta::Outgoing(update))) = connection.commands.pop()
        else {
            panic!("missing connection update");
        };
        assert_eq!(update.header.kind, FrameKind::WindowUpdate);
        assert!(update.header.stream_id.is_connection());
        assert!(connection.commands.is_empty());
        connection.close();
    }
}
