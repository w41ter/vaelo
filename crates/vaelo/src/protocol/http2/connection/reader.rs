// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::time::Instant;

use super::*;
use crate::protocol::grpc::server::PendingRequest;
use crate::protocol::http2::server::ServerSession;
use crate::runtime::TimeScheduler;

struct RecvStreamState {
    shared: Resource<H2StreamShared>,
    receiver: Option<UnaryReceiver>,
    request: Option<Box<PendingRequest>>,
    recv_window: i64,
    received_body_bytes: usize,
    body_size_limit: Option<usize>,
    headers_received: bool,
    accepted: bool,
    remote_closed: bool,
    failed: bool,
    unary_server: bool,
}

impl RecvStreamState {
    fn new(
        shared: Resource<H2StreamShared>,
        receiver: Option<UnaryReceiver>,
        stream_window_size: u32,
    ) -> Self {
        Self {
            shared,
            receiver,
            request: None,
            recv_window: stream_window_size as i64,
            received_body_bytes: 0,
            body_size_limit: None,
            headers_received: false,
            accepted: false,
            remote_closed: false,
            failed: false,
            unary_server: false,
        }
    }
}

pub(crate) struct H2Reader {
    role: ConnectionRole,
    timeline: Timeline,
    input: IoBuf,
    read_ready: bool,
    read_at: Option<std::time::Instant>,
    streams: HashMap<StreamId, RecvStreamState>,
    hpack_decoder: HpackDecoder,
    grpc_ok_trailers: Option<HeaderBlock>,
    continuation: Option<HeaderContinuation>,
    peer_settings_received: bool,
    peer_goaway: Option<(StreamId, u32)>,
    last_peer_stream_id: u32,
    last_local_stream_id: u32,
    connection_recv_window: i64,
    max_body_size: Option<usize>,
    max_peer_streams: Option<u32>,
    connection: Resource<H2Connection>,
    session: Option<Resource<ServerSession>>,
    deadlines: BTreeSet<(Instant, StreamId)>,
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
            read_at: None,
            input,
            streams: HashMap::new(),
            hpack_decoder: HpackDecoder::new(config),
            grpc_ok_trailers: None,
            continuation: None,
            peer_settings_received: false,
            peer_goaway: None,
            last_peer_stream_id: 0,
            last_local_stream_id: 0,
            connection_recv_window: connection_window_size as i64,
            max_body_size: limits.map(|l| l.max_body_size),
            max_peer_streams: limits.and_then(|l| l.max_concurrent_streams),
            connection,
            session: None,
            deadlines: BTreeSet::new(),
            closed: false,
            error: None,
            local_max_frame_size: http2.max_frame_size_value(),
            stream_window_size,
        }
    }

    pub(crate) async fn run_server(mut self, session: Resource<ServerSession>) {
        self.session = Some(session);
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
            if !self.connection.commands.is_empty() {
                self.connection.defer_writer();
            }
            if self.error.is_some() {
                continue;
            }
            let next = self.deadlines.first().map(|&(deadline, _)| deadline);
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
        for stream in self.streams.values_mut() {
            stream.shared.fail_receiver(error);
            self.connection.release_detached(&stream.shared);
            if let Some(receiver) = stream.receiver.take() {
                receiver.fail(error);
            }
        }
        self.streams.clear();
    }
}

impl H2Reader {
    // Publish before waking a caller or spawning a service. A concurrent
    // submitter can immediately consume PeerOpen/PeerEnd in wire order.
    fn publish(&self, meta: WriterMeta) {
        self.connection.commands.push(ConnectionCommand::Read(meta));
    }

    fn expire(&mut self, failed: Option<Instant>) {
        if self.deadlines.is_empty() {
            return;
        }
        let now = Instant::now();
        while let Some(&(deadline, id)) = self.deadlines.first() {
            if deadline > now && failed != Some(deadline) {
                break;
            }
            self.deadlines.pop_first();
            if let Some(mut request) = self.streams.get_mut(&id).and_then(|s| s.request.take()) {
                if failed != Some(deadline)
                    && let Some(Some(message)) = request.take_ready()
                {
                    self.session.as_ref().unwrap().dispatch_unary(request.finish(message));
                } else {
                    self.validate_discarded_request(*request);
                }
            }
        }
    }

    fn validate_discarded_request(&mut self, request: PendingRequest) {
        if request.validate_headers().is_err() && self.error.is_none() {
            let error = RecvStreamError::CompressionError;
            self.error = Some(error);
            self.publish(WriterMeta::Error(error));
        }
    }

    fn deliver(&mut self, id: StreamId, event: ReceivedEvent) {
        let _time = self.timeline.scope(Step::ReadDeliver);
        self.timeline.point(id.as_u32(), "deliver");
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        let end = match &event {
            ReceivedEvent::Headers { end_stream, .. } => *end_stream,
            ReceivedEvent::Data(data) => data.end_stream,
        };
        if end {
            self.timeline.point(id.as_u32(), "decoded");
        }
        if stream.unary_server {
            // For a complete unary request the response command carries the
            // shared half-close to the writer. Other endings need PeerEnd.
            let defer_peer_end = end && matches!(&event, ReceivedEvent::Data(_));
            if end {
                stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
            }
            let completed = stream.request.as_mut().and_then(|request| {
                let _time = Timeline::server().scope(Step::ReadGrpcReceive);
                match request.receive(event) {
                    Ok(()) => request.take_ready(),
                    Err(status) => Some(Some(Err(status))),
                }
            });
            if defer_peer_end && !matches!(&completed, Some(Some(Ok(_)))) {
                self.connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(id)));
            }
            if let Some(message) = completed {
                let request = stream.request.take().unwrap();
                if let Some(deadline) = request.deadline() {
                    self.deadlines.remove(&(deadline, id));
                }
                if let Some(message) = message {
                    self.session.as_ref().unwrap().dispatch_unary(request.finish(message));
                } else {
                    self.validate_discarded_request(*request);
                }
            }
        } else if let Some(receiver) = stream.receiver.as_mut() {
            if end {
                stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
            }
            let disposition = receiver.receive(event);
            if !matches!(disposition, H2StreamDisposition::Continue)
                && Self::finish_client_delivery(&self.connection, stream, disposition, end)
            {
                self.streams.remove(&id);
            }
        } else {
            match stream.shared.push_inbound(event) {
                Ok(()) => {
                    if end {
                        stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
                    }
                    stream.shared.wake_receiver();
                }
                Err(_) => {
                    stream.shared.fail_receiver(RecvStreamError::ResourceExhausted);
                    stream.failed = true;
                    self.publish(WriterMeta::Reset(id, ErrorCode::EnhanceYourCalm));
                }
            }
        }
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
                stream.receiver.take();
                connection.release_detached(&stream.shared)
            }
            H2StreamDisposition::Cancel => {
                stream.receiver.take();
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
                    let id = shared.id;
                    self.streams.insert(
                        id,
                        RecvStreamState::new(shared, receiver, self.stream_window_size),
                    );
                    if self.peer_goaway.is_some_and(|(last, _)| id.as_u32() > last.as_u32()) {
                        self.fail(
                            id,
                            RecvStreamError::UnprocessedByPeer(self.peer_goaway.unwrap().1),
                        );
                    }
                }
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

    fn retire_stream(&mut self, id: StreamId) {
        let Some(stream) = self.streams.remove(&id) else { return };
        if self.role == ConnectionRole::Client {
            self.connection.release_detached(&stream.shared);
        }
        if let Some(request) = stream.request {
            if let Some(deadline) = request.deadline() {
                self.deadlines.remove(&(deadline, id));
            }
            self.validate_discarded_request(*request);
        }
    }

    fn install_unary(
        session: &Resource<ServerSession>,
        recv: &mut RecvStreamState,
        deadlines: &mut BTreeSet<(Instant, StreamId)>,
        mut request: PendingRequest,
    ) -> Result<(), RecvStreamError> {
        recv.unary_server = true;
        match request.take_ready() {
            Some(Some(message)) => session.dispatch_unary(request.finish(message)),
            Some(None) => {
                request.validate_headers().map_err(|_| RecvStreamError::CompressionError)?
            }
            None => {
                if let Some(deadline) = request.deadline() {
                    deadlines.insert((deadline, recv.shared.id));
                }
                recv.request = Some(Box::new(request));
            }
        }
        Ok(())
    }

    // Keep wire-order HPACK changes in the synchronous decoder. Only a block
    // that can use the existing unary handoff moves past this point.
    fn try_defer_unary_headers(
        &mut self,
        id: StreamId,
        block: IoBuf,
        end_stream: bool,
    ) -> Result<Option<IoBuf>, RecvStreamError> {
        let Some(session) = &self.session else { return Ok(Some(block)) };
        let Some(recv) = self.streams.get_mut(&id) else {
            return Err(RecvStreamError::ProtocolError);
        };
        if recv.headers_received || recv.accepted {
            return Ok(Some(block));
        }
        let inspected = {
            let _time = self.timeline.scope(Step::ReadHpackScan);
            self.hpack_decoder.inspect(&block).map_err(|_| RecvStreamError::CompressionError)?
        };
        let Some(inspected) = inspected else { return Ok(Some(block)) };
        if !Self::valid_request_headers(&inspected.early) {
            return Ok(Some(block));
        }
        let Some(route) = session.resolve_unary(&inspected.early) else {
            return Ok(Some(block));
        };
        let deferred = match self.hpack_decoder.try_defer(block, inspected) {
            Ok(deferred) => deferred,
            Err(block) => return Ok(Some(block)),
        };

        recv.headers_received = true;
        recv.accepted = true;
        if end_stream {
            recv.remote_closed = true;
            if recv.shared.state.load(Ordering::Acquire) & STREAM_DETACHED == 0 {
                self.connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(id)));
            }
            recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
            self.timeline.point(id.as_u32(), "decoded");
        }
        let stream = H2Stream {
            shared: recv.shared.clone(),
            connection: self.connection.clone(),
            split: false,
        };
        let request = session.accept_deferred_unary(stream, deferred, route, end_stream);
        Self::install_unary(session, recv, &mut self.deadlines, request)?;
        Ok(None)
    }

    fn try_defer_client_headers(
        &mut self,
        id: StreamId,
        block: IoBuf,
        end_stream: bool,
    ) -> Result<Option<IoBuf>, RecvStreamError> {
        let Some(recv) = self.streams.get_mut(&id) else {
            return Ok(Some(block));
        };
        let Some(receiver) = recv.receiver.as_mut() else {
            return Ok(Some(block));
        };
        let trailers = recv.headers_received;
        // Keep informational responses, trailers-only responses, and errors
        // on the complete decoder so their current status handling applies.
        if trailers != end_stream || !receiver.is_active() {
            return Ok(Some(block));
        }
        let inspected = {
            let _time = self.timeline.scope(Step::ReadHpackScan);
            self.hpack_decoder.inspect(&block).map_err(|_| RecvStreamError::CompressionError)?
        };
        let Some(inspected) = inspected else { return Ok(Some(block)) };
        if !UnaryReceiver::can_defer_headers(&inspected.early, trailers) {
            return Ok(Some(block));
        }
        let deferred = match self.hpack_decoder.try_defer(block, inspected) {
            Ok(deferred) => deferred,
            Err(block) => return Ok(Some(block)),
        };
        recv.headers_received = true;
        self.timeline.point(id.as_u32(), "deliver");
        if end_stream {
            self.timeline.point(id.as_u32(), "decoded");
            recv.remote_closed = true;
            if recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel) & STREAM_DETACHED
                == 0
            {
                self.connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(id)));
            }
        }
        let disposition =
            receiver.receive_deferred(deferred, trailers, self.connection.resource_id());
        if Self::finish_client_delivery(&self.connection, recv, disposition, end_stream) {
            self.streams.remove(&id);
        }
        Ok(None)
    }

    fn valid_request_headers(headers: &HeaderBlock) -> bool {
        headers.pseudo.status.is_none()
            && headers.pseudo.method.is_some()
            && headers.pseudo.scheme.is_some()
            && headers.pseudo.path.is_some()
    }

    fn deliver_headers(
        &mut self,
        id: StreamId,
        block: IoBuf,
        end_stream: bool,
    ) -> Result<(), RecvStreamError> {
        // The fixed success trailers are independent of the dynamic table
        // and have their own cache alongside the ordinary exact-block cache.
        let fixed = self.role == ConnectionRole::Client
            && end_stream
            && block.chunk().len() == block.len()
            && block.chunk() == crate::protocol::grpc::server::ok_trailers_bytes();
        let cached = {
            let _time = self.timeline.scope(Step::ReadHpackCache);
            if fixed { self.grpc_ok_trailers.clone() } else { self.hpack_decoder.cached(&block) }
        };
        let headers = if let Some(headers) = cached {
            headers
        } else {
            let block = match self.role {
                ConnectionRole::Server => self.try_defer_unary_headers(id, block, end_stream)?,
                ConnectionRole::Client if !fixed => {
                    self.try_defer_client_headers(id, block, end_stream)?
                }
                ConnectionRole::Client => Some(block),
            };
            let Some(block) = block else { return Ok(()) };
            let _time = self.timeline.scope(Step::ReadHpack);
            let headers =
                self.hpack_decoder.decode(block).map_err(|_| RecvStreamError::CompressionError)?;
            if fixed {
                self.grpc_ok_trailers = Some(headers.clone());
            }
            headers
        };
        let Some(recv) = self.streams.get_mut(&id) else {
            return Err(RecvStreamError::ProtocolError);
        };
        let final_headers = recv.headers_received;
        let trailers = if final_headers {
            if !end_stream
                || headers.pseudo.method.is_some()
                || headers.pseudo.scheme.is_some()
                || headers.pseudo.authority.is_some()
                || headers.pseudo.path.is_some()
                || headers.pseudo.status.is_some()
                || headers.pseudo.protocol.is_some()
            {
                return Err(RecvStreamError::ProtocolError);
            }
            true
        } else {
            match self.role {
                ConnectionRole::Client => {
                    let Some(status) = headers.pseudo.status else {
                        return Err(RecvStreamError::ProtocolError);
                    };
                    if headers.pseudo.method.is_some()
                        || headers.pseudo.scheme.is_some()
                        || headers.pseudo.authority.is_some()
                        || headers.pseudo.path.is_some()
                        || headers.pseudo.protocol.is_some()
                    {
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
                    let grpc = headers.fields().any(|field| {
                        field.name.as_ref() == b"content-type"
                            && field.value.as_ref().starts_with(b"application/grpc")
                    });
                    recv.body_size_limit = if grpc { None } else { self.max_body_size };
                    recv.headers_received = true;
                }
            }
            false
        };
        if end_stream {
            recv.remote_closed = true;
            if recv.shared.state.load(Ordering::Acquire) & STREAM_DETACHED == 0 {
                self.connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(id)));
            }
        }
        if self.role == ConnectionRole::Server && !final_headers && !recv.accepted {
            recv.accepted = true;
            let accepted = AcceptedStream {
                stream: H2Stream {
                    shared: recv.shared.clone(),
                    connection: self.connection.clone(),
                    split: false,
                },
                headers,
                end_stream,
            };
            if end_stream {
                Timeline::server().point(id.as_u32(), "decoded");
            }
            if end_stream {
                recv.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
            }
            if let Some(session) = &self.session {
                if let Some(request) = session.accept(accepted) {
                    Self::install_unary(session, recv, &mut self.deadlines, request)?;
                }
            } else {
                #[cfg(test)]
                if let Err(rejected) = self.connection.accepted_streams.push(accepted) {
                    self.fail(id, RecvStreamError::ResourceExhausted);
                    self.publish(WriterMeta::Reset(id, ErrorCode::RefusedStream));
                    // Dropping endpoints earlier could publish a competing CANCEL.
                    drop(rejected);
                } else {
                    self.connection.accepted_notify.notify_one();
                }
                #[cfg(not(test))]
                unreachable!("only a server session can accept peer streams");
            }
        } else {
            self.deliver(id, ReceivedEvent::Headers { headers, end_stream, trailers });
        }
        Ok(())
    }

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
                let mut slices: [IoSliceMut<'_>; READV_SLICES] =
                    std::array::from_fn(|_| IoSliceMut::new(&mut []));
                let count = reservation.fill_io_slices(&mut slices);
                drop(reserve_time);
                let _time = self.timeline.scope(Step::ReadSyscall);
                self.connection.socket.transport().try_read_vectored(&mut slices[..count])
            };
            if let Ok(read) = result {
                self.read_at = self.timeline.now();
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
            let decode_time = self.timeline.scope(Step::ReadFrameDecode);
            let decoded = frame::decode(&mut self.input, self.local_max_frame_size)
                .map_err(|_| RecvStreamError::ProtocolError)?;
            drop(decode_time);
            let Some(frame) = decoded else {
                break;
            };
            let header = frame.header;
            let terminal = header.flags.contains(FrameFlags::END_STREAM)
                && matches!(header.kind, FrameKind::Data | FrameKind::Headers);
            if terminal && let Some(at) = self.read_at {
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
                if recv.body_size_limit.is_some_and(|limit| recv.received_body_bytes > limit) {
                    let credit = FlowCredit {
                        connection: recv.shared.connection,
                        stream: recv.shared.id(),
                        bytes,
                    };
                    drop(credit);
                    self.fail(id, RecvStreamError::ResourceExhausted);
                    self.publish(WriterMeta::Reset(id, ErrorCode::Cancel));
                    return Ok(());
                }
                let end_stream = frame.header.flags.contains(FrameFlags::END_STREAM);
                if end_stream {
                    recv.remote_closed = true;
                    if !recv.unary_server
                        && recv.shared.state.load(Ordering::Acquire) & STREAM_DETACHED == 0
                    {
                        self.connection
                            .commands
                            .push(ConnectionCommand::Read(WriterMeta::PeerEnd(id)));
                    }
                }
                // Unary decoders consume DATA synchronously on this reader.
                // Streaming buffers can outlive delivery and return their own credit.
                let unary = recv.unary_server || recv.receiver.is_some();
                let replenish_stream = !end_stream
                    && self.stream_window_size as i64 - recv.recv_window
                        >= (self.stream_window_size / 2).max(1) as i64;
                let event = ReceivedEvent::Data(ReceivedData {
                    payload: frame.payload,
                    end_stream,
                    _credit: FlowCredit {
                        connection: recv.shared.connection,
                        stream: recv.shared.id(),
                        bytes: if unary { 0 } else { bytes },
                    },
                });
                self.deliver(id, event);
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
                    if let Some(stream) = self.streams.get(&id) {
                        if stream.failed {
                            return Ok(());
                        }
                    } else {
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
        let mut discarded = None;
        if let Some(stream) = self.streams.get_mut(&id) {
            if !stream.failed {
                stream.failed = true;
                stream.shared.fail_receiver(error);
                if let Some(request) = stream.request.take() {
                    if let Some(deadline) = request.deadline() {
                        self.deadlines.remove(&(deadline, id));
                    }
                    discarded = Some(request);
                }
                if let Some(receiver) = stream.receiver.take() {
                    receiver.fail(error);
                }
            }
            if self.connection.release_detached(&stream.shared) {
                self.streams.remove(&id);
            }
        }
        if let Some(request) = discarded {
            self.validate_discarded_request(*request);
        }
    }

    fn handle_reset(&mut self, frame: Frame) -> Result<(), RecvStreamError> {
        if frame.header.stream_id.is_connection() || frame.payload.len() != 4 {
            return Err(RecvStreamError::ProtocolError);
        }
        let id = frame.header.stream_id;
        if let Some(stream) = self.streams.get(&id) {
            if stream.failed {
                return Ok(());
            }
            let mut code = [0; 4];
            for (target, byte) in code.iter_mut().zip(frame.payload.chunks().flatten()) {
                *target = *byte;
            }
            let error = RecvStreamError::Reset(u32::from_be_bytes(code));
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

    fn open_peer_stream(&mut self, id: StreamId) -> Result<bool, RecvStreamError> {
        if self.role != ConnectionRole::Server || !id.is_client_initiated() {
            return Err(RecvStreamError::ProtocolError);
        }
        self.last_peer_stream_id = id.as_u32();
        if self.max_peer_streams.is_some_and(|limit| {
            self.streams
                .values()
                .filter(|recv| {
                    !recv.failed
                        && !(recv.remote_closed
                            && recv.shared.state.load(Ordering::Acquire) & STREAM_LOCAL_CLOSED != 0)
                })
                .count()
                >= limit as usize
        }) {
            return Ok(false);
        }
        let Ok(shared) = H2Connection::new_stream_shared(
            id,
            self.connection.resource_id(),
            INITIAL_WINDOW_SIZE as u32,
        ) else {
            return Ok(false);
        };
        shared.state.fetch_or(STREAM_WIRE_OPEN, Ordering::Release);
        self.publish(WriterMeta::PeerOpen(shared.clone()));
        self.streams
            .insert(id, RecvStreamState::new(shared, None, self.stream_window_size));
        Ok(true)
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
        while let Some(shared) = self.connection.ready_credits.pop() {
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

impl H2Reader {
    fn handle_headers(&mut self, mut frame: Frame) -> Result<(), RecvStreamError> {
        if frame.header.stream_id.is_connection() {
            return Err(RecvStreamError::ProtocolError);
        }
        if let Some(recv) = self.streams.get(&frame.header.stream_id) {
            if recv.failed {
                return self.discard_closed_headers(frame);
            }
            if recv.remote_closed {
                return Err(RecvStreamError::ProtocolError);
            }
        } else {
            let local = frame.header.stream_id.is_client_initiated()
                == (self.role == ConnectionRole::Client);
            let last_opened =
                if local { self.last_local_stream_id } else { self.last_peer_stream_id };
            if frame.header.stream_id.as_u32() <= last_opened {
                return self.discard_closed_headers(frame);
            }
            let stream_id = frame.header.stream_id;
            if !self.open_peer_stream(stream_id)? {
                self.discard_closed_headers(frame)?;
                self.publish(WriterMeta::Outgoing(H2Connection::reset_frame(
                    stream_id,
                    ErrorCode::RefusedStream,
                )));
                return Ok(());
            }
        }
        let padding = if frame.header.flags.contains(FrameFlags::PADDED) {
            if !frame.payload.has_remaining() {
                return Err(RecvStreamError::ProtocolError);
            }
            usize::from(frame.payload.get_u8())
        } else {
            0
        };
        if frame.header.flags.contains(FrameFlags::PRIORITY) {
            if frame.payload.remaining() < 5 {
                return Err(RecvStreamError::ProtocolError);
            }
            frame.payload.advance(5);
        }
        if padding > frame.payload.remaining() {
            return Err(RecvStreamError::ProtocolError);
        }
        let fragment_len = frame.payload.remaining() - padding;
        let block = frame.payload.split_to(fragment_len);
        let end_stream = frame.header.flags.contains(FrameFlags::END_STREAM);
        if frame.header.flags.contains(FrameFlags::END_HEADERS) {
            return self.deliver_headers(frame.header.stream_id, block, end_stream);
        }
        if block.len() > self.hpack_decoder.max_header_block_size() {
            return Err(RecvStreamError::ProtocolError);
        }
        self.continuation = Some(HeaderContinuation {
            stream_id: frame.header.stream_id,
            block,
            end_stream,
            discard: false,
        });
        Ok(())
    }

    fn discard_closed_headers(&mut self, mut frame: Frame) -> Result<(), RecvStreamError> {
        let padding = if frame.header.flags.contains(FrameFlags::PADDED) {
            if !frame.payload.has_remaining() {
                return Err(RecvStreamError::ProtocolError);
            }
            usize::from(frame.payload.get_u8())
        } else {
            0
        };
        if frame.header.flags.contains(FrameFlags::PRIORITY) {
            if frame.payload.remaining() < 5 {
                return Err(RecvStreamError::ProtocolError);
            }
            frame.payload.advance(5);
        }
        if padding > frame.payload.remaining() {
            return Err(RecvStreamError::ProtocolError);
        }
        let block = frame.payload.split_to(frame.payload.remaining() - padding);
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
                self.deliver_headers(
                    continuation.stream_id,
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

#[cfg(test)]
mod tests {
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::transport::TcpTransport;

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
        let stream = H2Connection::new_stream_shared(
            StreamId::new(1).unwrap(),
            connection.resource_id(),
            INITIAL_WINDOW_SIZE as u32,
        )
        .unwrap();
        reader.connection_recv_window -= CONNECTION_WINDOW_UPDATE_THRESHOLD as i64;
        drop(FlowCredit { connection: connection.resource_id(), stream: stream.id(), bytes: 1 });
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
