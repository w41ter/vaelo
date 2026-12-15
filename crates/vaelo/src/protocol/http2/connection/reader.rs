// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(crate) enum H2ReadEvent {
    Accepted(AcceptedStream),
    Stream { id: StreamId, event: ReceivedEvent },
    Failed { id: StreamId, error: RecvStreamError },
    Retired(StreamId),
}

struct RecvStreamState {
    shared: Resource<H2StreamShared>,
    driver: Option<H2StreamDriver>,
    recv_window: i64,
    received_body_bytes: usize,
    body_size_limit: Option<usize>,
    headers_received: bool,
    accepted: bool,
    remote_closed: bool,
    failed: bool,
    direct: bool,
}

impl RecvStreamState {
    fn new(shared: Resource<H2StreamShared>, driver: Option<H2StreamDriver>) -> Self {
        let direct = driver.is_some();
        Self {
            shared,
            driver,
            recv_window: LOCAL_STREAM_RECV_WINDOW as i64,
            received_body_bytes: 0,
            body_size_limit: None,
            headers_received: false,
            accepted: false,
            remote_closed: false,
            failed: false,
            direct,
        }
    }
}

struct H2ReaderCore {
    role: ConnectionRole,
    input: IoBuf,
    read_ready: bool,
    read_at: Option<std::time::Instant>,
    streams: HashMap<StreamId, RecvStreamState>,
    hpack_decoder: HpackDecoder,
    continuation: Option<HeaderContinuation>,
    peer_settings_received: bool,
    peer_goaway: Option<(StreamId, u32)>,
    last_peer_stream_id: u32,
    last_local_stream_id: u32,
    connection_recv_window: i64,
    max_body_size: Option<usize>,
    max_peer_streams: Option<u32>,
    meta: Vec<WriterMeta>,
    events: Vec<H2ReadEvent>,
    closed: bool,
}

pub(crate) struct H2Reader {
    connection: Resource<H2Connection>,
    core: H2ReaderCore,
    error: Option<RecvStreamError>,
}

impl H2Reader {
    pub(super) fn new(
        connection: Resource<H2Connection>,
        role: ConnectionRole,
        input: IoBuf,
        config: HpackConfig,
        limits: Option<H2ServerLimits>,
    ) -> Self {
        Self {
            connection,
            core: H2ReaderCore {
                role,
                read_ready: !input.is_empty(),
                read_at: None,
                input,
                streams: HashMap::new(),
                hpack_decoder: HpackDecoder::new(config),
                continuation: None,
                peer_settings_received: false,
                peer_goaway: None,
                last_peer_stream_id: 0,
                last_local_stream_id: 0,
                connection_recv_window: LOCAL_CONNECTION_RECV_WINDOW as i64,
                max_body_size: limits.map(|l| l.max_body_size),
                max_peer_streams: limits.and_then(|l| l.max_concurrent_streams),
                meta: Vec::new(),
                events: Vec::new(),
                closed: false,
            },
            error: None,
        }
    }

    pub(crate) async fn read_batch(&mut self) -> Option<Vec<H2ReadEvent>> {
        let server = self.core.role == ConnectionRole::Server;
        let _batch_time = Scope::new(server, Step::ReadBatch);
        if self.core.closed {
            let error = self.error.take().unwrap_or(RecvStreamError::ConnectionClosed);
            self.fail_all(error);
            return None;
        }
        loop {
            {
                let _time = Scope::new(server, Step::ReadCoopWait);
                tokio::task::coop::consume_budget().await;
            }
            {
                let _time = Scope::new(server, Step::ReadCommands);
                self.drain_commands();
            }
            {
                let _time = Scope::new(server, Step::ReadCredits);
                self.core.drain_receive_credits(&self.connection);
            }
            if self.core.closed {
                if !self.core.events.is_empty() {
                    return Some(std::mem::take(&mut self.core.events));
                }
                let error = self.error.take().unwrap_or(RecvStreamError::ConnectionClosed);
                self.fail_all(error);
                return None;
            }
            if self.error.is_some()
                || self.connection.state.load(Ordering::Acquire) == CONNECTION_CLOSED
            {
                self.publish_meta();
                if !self.core.events.is_empty() {
                    return Some(std::mem::take(&mut self.core.events));
                }
                self.connection.reader_notify.notified().await;
                continue;
            }
            if self.core.read_ready {
                if let Err(error) = self.core.read_available(&self.connection).await {
                    self.error = Some(error);
                    self.core.meta.push(WriterMeta::Error(error));
                }
            }
            self.publish_meta();
            if !self.core.events.is_empty() {
                return Some(std::mem::take(&mut self.core.events));
            }
            if self.error.is_some() {
                continue;
            }
            if self.core.read_ready {
                continue;
            }
            let _wait = Scope::new(server, Step::ReadReadinessWait);
            tokio::select! {
                _ = self.connection.reader_notify.notified() => {},
                result = self.connection.socket.transport().readable() => {
                    match result {
                        Ok(()) => self.core.read_ready = true,
                        Err(_) => {
                            self.error = Some(RecvStreamError::ConnectionClosed);
                            self.core.meta.push(WriterMeta::Error(RecvStreamError::ConnectionClosed));
                        }
                    }
                }
            }
        }
    }

    fn publish_meta(&mut self) {
        let _time = Scope::new(self.core.role == ConnectionRole::Server, Step::ReadPublishMeta);
        self.connection.publish_read_batch(std::mem::take(&mut self.core.meta));
    }

    fn drain_commands(&mut self) {
        if let Some(error) = self.core.drain_commands(&self.connection) {
            self.error.get_or_insert(error);
        }
    }

    pub(crate) fn retire(&mut self, id: StreamId) {
        self.core.streams.remove(&id);
    }

    pub(crate) fn set_direct(&mut self, id: StreamId) {
        if let Some(stream) = self.core.streams.get_mut(&id) {
            stream.direct = true;
        }
    }

    pub(crate) fn is_direct(&self, id: StreamId) -> bool {
        self.core.streams.get(&id).is_some_and(|stream| stream.direct)
    }

    pub(crate) fn mark_remote_end(&self, id: StreamId) {
        if let Some(stream) = self.core.streams.get(&id) {
            stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
        }
    }

    pub(crate) fn prepare_accepted(accepted: &AcceptedStream) {
        if accepted.end_stream {
            accepted.stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
        }
    }

    pub(crate) fn deliver(&mut self, id: StreamId, event: ReceivedEvent) {
        self.core.deliver(id, event);
        self.publish_meta();
    }

    pub(crate) fn deliver_failure(&mut self, id: StreamId, error: RecvStreamError) {
        if let Some(stream) = self.core.streams.get_mut(&id) {
            if stream.remote_closed && matches!(error, RecvStreamError::Reset(_)) {
                stream.shared.cancel_observer();
                return;
            }
            stream.shared.fail_receiver(error);
            if let Some(driver) = stream.driver.take() {
                driver.fail(error);
            }
        }
    }

    fn fail_all(&mut self, error: RecvStreamError) {
        for stream in self.core.streams.values_mut() {
            stream.shared.fail_receiver(error);
            if let Some(driver) = stream.driver.take() {
                driver.fail(error);
            }
        }
        self.core.streams.clear();
    }

    pub(super) async fn run(mut self) {
        while let Some(events) = self.read_batch().await {
            for event in events {
                match event {
                    H2ReadEvent::Accepted(accepted) => {
                        Self::prepare_accepted(&accepted);
                        if let Err(accepted) = self.connection.accepted_streams.push(accepted) {
                            self.deliver_failure(
                                accepted.stream.shared.id,
                                RecvStreamError::ResourceExhausted,
                            );
                            self.core.meta.push(WriterMeta::Reset(
                                accepted.stream.shared.id,
                                ErrorCode::RefusedStream,
                            ));
                        } else {
                            self.connection.accepted_notify.notify_one();
                        }
                    }
                    H2ReadEvent::Stream { id, event } => self.deliver(id, event),
                    H2ReadEvent::Failed { id, error } => self.deliver_failure(id, error),
                    H2ReadEvent::Retired(id) => self.retire(id),
                }
            }
            self.publish_meta();
        }
    }
}

impl H2ReaderCore {
    fn emit(&mut self, id: StreamId, event: ReceivedEvent) {
        if self.role == ConnectionRole::Client
            && self.streams.get(&id).is_some_and(|stream| stream.driver.is_some())
        {
            let end = match &event {
                ReceivedEvent::Headers { end_stream, .. } => *end_stream,
                ReceivedEvent::Data(data) => data.end_stream,
            };
            if end {
                timing::point(false, id.as_u32(), "decoded");
            }
            self.deliver(id, event);
        } else {
            self.events.push(H2ReadEvent::Stream { id, event });
        }
    }

    fn deliver(&mut self, id: StreamId, event: ReceivedEvent) {
        let _time = Scope::new(self.role == ConnectionRole::Server, Step::ReadDeliver);
        timing::point(self.role == ConnectionRole::Server, id.as_u32(), "deliver");
        let Some(stream) = self.streams.get_mut(&id) else {
            return;
        };
        let end = match &event {
            ReceivedEvent::Headers { end_stream, .. } => *end_stream,
            ReceivedEvent::Data(data) => data.end_stream,
        };
        if let Some(driver) = stream.driver.as_ref() {
            if end {
                stream.shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
            }
            match driver.event(event) {
                H2StreamDisposition::Continue => {}
                H2StreamDisposition::Complete => {
                    timing::point(false, id.as_u32(), "completed");
                    stream.driver.take();
                }
                H2StreamDisposition::Cancel => {
                    stream.driver.take();
                    stream.failed = true;
                    stream.shared.state.fetch_or(STREAM_FAILED, Ordering::AcqRel);
                    self.meta.push(WriterMeta::Reset(id, ErrorCode::Cancel));
                }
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
                    self.meta.push(WriterMeta::Reset(id, ErrorCode::EnhanceYourCalm));
                }
            }
        }
    }

    fn drain_commands(&mut self, connection: &Resource<H2Connection>) -> Option<RecvStreamError> {
        let mut closed = None;
        while let Some(command) = connection.reader_commands.pop() {
            match command {
                ReaderCommand::Register(shared, driver) => {
                    let id = shared.id;
                    self.streams.insert(id, RecvStreamState::new(shared, driver));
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
                ReaderCommand::LocalEnd(id) => {
                    if let Some(stream) = self.streams.get(&id) {
                        stream.shared.state.fetch_or(STREAM_LOCAL_CLOSED, Ordering::AcqRel);
                    }
                }
                ReaderCommand::Retire(id) => {
                    if self.role == ConnectionRole::Client
                        && self
                            .streams
                            .get(&id)
                            .is_some_and(|stream| stream.direct && stream.driver.is_none())
                    {
                        self.streams.remove(&id);
                    } else {
                        self.events.push(H2ReadEvent::Retired(id));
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

    fn deliver_headers(
        &mut self,
        connection: &Resource<H2Connection>,
        id: StreamId,
        block: IoBuf,
        end_stream: bool,
    ) -> Result<(), RecvStreamError> {
        let headers = {
            let _time = Scope::new(self.role == ConnectionRole::Server, Step::ReadHpack);
            self.hpack_decoder.decode(block).map_err(|_| RecvStreamError::ProtocolError)?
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
                    if headers.pseudo.status.is_some()
                        || headers.pseudo.method.is_none()
                        || headers.pseudo.scheme.is_none()
                        || headers.pseudo.path.is_none()
                    {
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
            self.meta.push(WriterMeta::PeerEnd(id));
        }
        if self.role == ConnectionRole::Server && !final_headers && !recv.accepted {
            recv.accepted = true;
            self.events.push(H2ReadEvent::Accepted(AcceptedStream {
                stream: H2Stream {
                    shared: recv.shared.clone(),
                    connection: connection.clone(),
                    split: false,
                },
                headers,
                end_stream,
            }));
        } else {
            self.emit(id, ReceivedEvent::Headers { headers, end_stream, trailers });
        }
        Ok(())
    }

    async fn read_available(
        &mut self,
        connection: &Resource<H2Connection>,
    ) -> Result<(), RecvStreamError> {
        let _time = Scope::new(self.role == ConnectionRole::Server, Step::ReadAvailable);
        self.read_ready = false;
        let mut frames = 0;
        if let Some(error) = self.drain_commands(connection) {
            return Err(error);
        }
        self.decode_frames(connection, &mut frames).await?;
        let result = {
            let reserve_time = Scope::new(self.role == ConnectionRole::Server, Step::ReadReserve);
            let mut reservation = self.input.reserve::<READV_SLICES>();
            let result = {
                let mut slices: [IoSliceMut<'_>; READV_SLICES] =
                    std::array::from_fn(|_| IoSliceMut::new(&mut []));
                let count = reservation.fill_io_slices(&mut slices);
                drop(reserve_time);
                let _time = Scope::new(self.role == ConnectionRole::Server, Step::ReadSyscall);
                connection.socket.transport().try_read_vectored(&mut slices[..count])
            };
            if let Ok(read) = result {
                self.read_at = timing::active().then(std::time::Instant::now);
                reservation.commit(read);
            }
            result
        };
        match result {
            Ok(0) => return Err(RecvStreamError::ConnectionClosed),
            Ok(read) => {
                if profile::enabled() {
                    profile::record_event(ProfileEvent::H2ReadOkBytes, read as u64);
                }
                if let Some(error) = self.drain_commands(connection) {
                    return Err(error);
                }
                self.decode_frames(connection, &mut frames).await?;
                self.read_ready = true;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => return Err(RecvStreamError::ConnectionClosed),
        }
        if frames != 0 && profile::enabled() {
            profile::record_event(ProfileEvent::H2ReadFrames, frames as u64);
        }
        Ok(())
    }

    async fn decode_frames(
        &mut self,
        connection: &Resource<H2Connection>,
        frames: &mut usize,
    ) -> Result<(), RecvStreamError> {
        loop {
            tokio::task::coop::consume_budget().await;
            let decode_time =
                Scope::new(self.role == ConnectionRole::Server, Step::ReadFrameDecode);
            let decoded = frame::decode(&mut self.input, Settings::default().max_frame_size)
                .map_err(|_| RecvStreamError::ProtocolError)?;
            drop(decode_time);
            let Some(frame) = decoded else {
                break;
            };
            let header = frame.header;
            let terminal = header.flags.contains(FrameFlags::END_STREAM)
                && matches!(header.kind, FrameKind::Data | FrameKind::Headers);
            if terminal && let Some(at) = self.read_at {
                timing::point_at(
                    self.role == ConnectionRole::Server,
                    header.stream_id.as_u32(),
                    "socket_read",
                    at,
                );
            }
            let handle_time =
                Scope::new(self.role == ConnectionRole::Server, Step::ReadFrameHandle);
            if let Err(error) = self.handle_inbound_frame(connection, frame) {
                log::warn!(
                    "HTTP/2 inbound frame rejected: socket={}, kind={:?}, stream={:?}, error={error:?}",
                    connection.socket.id().as_u64(),
                    header.kind,
                    header.stream_id
                );
                return Err(error);
            }
            drop(handle_time);
            if terminal
                && !(self.role == ConnectionRole::Client
                    && self.streams.get(&header.stream_id).is_some_and(|stream| stream.direct))
            {
                timing::point(
                    self.role == ConnectionRole::Server,
                    header.stream_id.as_u32(),
                    "decoded",
                );
            }
            *frames += 1;
        }
        Ok(())
    }

    fn handle_inbound_frame(
        &mut self,
        connection: &Resource<H2Connection>,
        frame: Frame,
    ) -> Result<(), RecvStreamError> {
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
                    self.meta.push(WriterMeta::Incoming(frame));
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
                    self.meta.push(WriterMeta::Reset(id, ErrorCode::Cancel));
                    return Ok(());
                }
                let end_stream = frame.header.flags.contains(FrameFlags::END_STREAM);
                if end_stream {
                    recv.remote_closed = true;
                    self.meta.push(WriterMeta::PeerEnd(id));
                }
                let event = ReceivedEvent::Data(ReceivedData {
                    payload: frame.payload,
                    end_stream,
                    _credit: FlowCredit {
                        connection: recv.shared.connection,
                        stream: recv.shared.id(),
                        bytes,
                    },
                });
                self.emit(id, event);
            }
            FrameKind::Headers => self.handle_headers(connection, frame)?,
            FrameKind::Continuation => self.handle_continuation(connection, frame)?,
            FrameKind::Ping => {
                if !frame.header.stream_id.is_connection() || frame.payload.len() != 8 {
                    return Err(RecvStreamError::ProtocolError);
                }
                if !frame.header.flags.contains(FrameFlags::ACK) {
                    let mut frame = frame;
                    frame.header.flags = FrameFlags::new(FrameFlags::ACK);
                    self.meta.push(WriterMeta::Outgoing(frame));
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
                self.meta.push(WriterMeta::Incoming(frame));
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
            self.meta.push(WriterMeta::Outgoing(H2Connection::window_update_frame(
                StreamId::CONNECTION,
                bytes as u32,
            )));
        }
        Ok(())
    }

    fn fail(&mut self, id: StreamId, error: RecvStreamError) {
        if let Some(stream) = self.streams.get_mut(&id) {
            if !stream.failed {
                stream.failed = true;
                self.events.push(H2ReadEvent::Failed { id, error });
            }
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
                self.events.push(H2ReadEvent::Failed { id, error });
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
        self.meta.push(WriterMeta::Incoming(frame));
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
        self.meta.push(WriterMeta::Incoming(frame));
        Ok(())
    }

    fn open_peer_stream(
        &mut self,
        connection: &Resource<H2Connection>,
        id: StreamId,
    ) -> Result<bool, RecvStreamError> {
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
            connection.resource_id(),
            INITIAL_WINDOW_SIZE as u32,
        ) else {
            return Ok(false);
        };
        shared.state.fetch_or(STREAM_WIRE_OPEN, Ordering::Release);
        self.meta.push(WriterMeta::PeerOpen(shared.clone()));
        self.streams.insert(id, RecvStreamState::new(shared, None));
        Ok(true)
    }

    fn drain_receive_credits(&mut self, connection: &Resource<H2Connection>) {
        if connection.credit_notified.swap(false, Ordering::AcqRel) {
            let consumed = connection.recv_consumed.swap(0, Ordering::AcqRel);
            if consumed > 0 {
                self.connection_recv_window += consumed as i64;
                self.meta.push(WriterMeta::Outgoing(H2Connection::window_update_frame(
                    StreamId::CONNECTION,
                    consumed as u32,
                )));
            }
        }
        while let Some(shared) = connection.ready_credits.pop() {
            let consumed = shared.recv_consumed.swap(0, Ordering::AcqRel);
            shared.credit_ready.store(false, Ordering::Release);
            if let Some(stream) = self.streams.get_mut(&shared.id) {
                if consumed > 0 && !stream.failed {
                    stream.recv_window += consumed as i64;
                    self.meta.push(WriterMeta::Outgoing(H2Connection::window_update_frame(
                        shared.id,
                        consumed as u32,
                    )));
                }
            }
        }
    }
}

impl H2ReaderCore {
    fn handle_headers(
        &mut self,
        connection: &Resource<H2Connection>,
        mut frame: Frame,
    ) -> Result<(), RecvStreamError> {
        if frame.header.stream_id.is_connection() {
            return Err(RecvStreamError::ProtocolError);
        }
        if !self.streams.contains_key(&frame.header.stream_id) {
            let local = frame.header.stream_id.is_client_initiated()
                == (self.role == ConnectionRole::Client);
            let last_opened =
                if local { self.last_local_stream_id } else { self.last_peer_stream_id };
            if frame.header.stream_id.as_u32() <= last_opened {
                return self.discard_closed_headers(frame);
            }
            let stream_id = frame.header.stream_id;
            if !self.open_peer_stream(connection, stream_id)? {
                self.discard_closed_headers(frame)?;
                self.meta.push(WriterMeta::Outgoing(H2Connection::reset_frame(
                    stream_id,
                    ErrorCode::RefusedStream,
                )));
                return Ok(());
            }
        }
        let Some(recv) = self.streams.get(&frame.header.stream_id) else {
            return Err(RecvStreamError::ProtocolError);
        };
        if recv.failed {
            return self.discard_closed_headers(frame);
        }
        if recv.remote_closed {
            return Err(RecvStreamError::ProtocolError);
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
            return self.deliver_headers(connection, frame.header.stream_id, block, end_stream);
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
            self.hpack_decoder.decode(block).map_err(|_| RecvStreamError::ProtocolError)?;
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

    fn handle_continuation(
        &mut self,
        connection: &Resource<H2Connection>,
        mut frame: Frame,
    ) -> Result<(), RecvStreamError> {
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
                    .map_err(|_| RecvStreamError::ProtocolError)
            } else {
                self.deliver_headers(
                    connection,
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
