// SPDX-License-Identifier: Apache-2.0
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Barrier;

use super::*;
use crate::StaticResource;
use crate::protocol::http2::frame::DEFAULT_MAX_FRAME_SIZE;
use crate::transport::TcpTransport;

const CLIENT_SETTINGS_PAYLOAD: usize = 24;
const INITIAL_CONNECTION_WINDOW_UPDATE: usize = 9 + 4;
const CLIENT_HANDSHAKE_SIZE: usize =
    CLIENT_PREFACE.len() + 9 + CLIENT_SETTINGS_PAYLOAD + INITIAL_CONNECTION_WINDOW_UPDATE;

#[test]
fn hot_stream_state_stays_compact() {
    assert!(std::mem::size_of::<H2StreamShared>() <= 768);
}

#[tokio::test]
async fn packed_reset_before_registration_cancels_the_handler() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let _peer = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(server)))
        .unwrap();
    let (connection, _reader) = H2Connection::new_server(
        socket,
        payload(CLIENT_PREFACE),
        H2ServerLimits {
            max_header_size: 32 * 1024,
            max_body_size: 1024 * 1024,
            max_concurrent_streams: None,
            http2: Http2Options::default(),
        },
    )
    .unwrap();
    let resets = connection.packed_resets.get_or_init(Default::default);
    let mut core = window_update_core(ConnectionRole::Server);

    for (raw, bind_before_writer) in [(1, true), (3, false)] {
        let id = StreamId::new(raw).unwrap();
        resets.lock().unwrap().insert(id);
        let shared = connection.new_stream_shared(id, INITIAL_WINDOW_SIZE as u32).unwrap();
        let mut stream = Some(H2Stream::new(shared.clone(), connection.clone()));
        let cancellation = CancellationToken::new();
        let send = if bind_before_writer {
            let send = stream.take().unwrap().into_packed_unary_send(&cancellation);
            assert!(cancellation.is_cancelled());
            Some(send)
        } else {
            None
        };
        H2Connection::register_peer_open(&mut core, shared);
        connection.apply_read_meta(&mut core, WriterMeta::CancelPackedPeer(id)).unwrap();
        assert!(!resets.lock().unwrap().contains(&id));
        if let Some(stream) = stream {
            let _send = stream.into_packed_unary_send(&cancellation);
            assert!(cancellation.is_cancelled());
        }
        drop(send);
    }
}

#[tokio::test]
async fn deferred_retire_waits_for_io_or_queue_limit() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let socket = TcpSocket::resource_pool()
            .acquire_with_init(|| TcpSocket::new(TcpTransport::new(server)))
            .unwrap();
        let (connection, reader) = H2Connection::new_server(
            socket,
            payload(CLIENT_PREFACE),
            H2ServerLimits {
                max_header_size: 32 * 1024,
                max_body_size: 1024 * 1024,
                max_concurrent_streams: Some(1),
                http2: Http2Options::default(),
            },
        )
        .unwrap();

        // Use a private writer core with the reader paused to exercise the watermark.
        let mut core = window_update_core(ConnectionRole::Server);
        let mut next_id = (1..).step_by(2);
        for (batches, streams, packed, failed) in [
            (RETIRE_BATCH_QUEUE_LIMIT, 1, true, false),
            (1, RETIRE_BATCH_STREAM_LIMIT, true, false),
            (1, 1, false, false),
            (1, 1, true, true),
        ] {
            for batch in 1..=batches {
                for raw in next_id.by_ref().take(streams) {
                    let id = StreamId::new(raw).unwrap();
                    let stream =
                        connection.new_stream_shared(id, INITIAL_WINDOW_SIZE as u32).unwrap();
                    stream.state.store(STREAM_LOCAL_CLOSED, Ordering::Release);
                    let send = unsafe { &mut *stream.send.get() };
                    send.remote_closed = true;
                    send.packed_send_completed = packed;
                    send.failed = failed;
                    core.streams.insert(id, stream);
                    core.terminal_streams.push_back(id);
                }
                connection.reap_terminal_streams(&mut core);
                assert!(core.streams.is_empty());
                let notified = std::pin::pin!(connection.reader_notify.notified());
                let mut context = Context::from_waker(Waker::noop());
                assert_eq!(notified.poll(&mut context).is_ready(), batch == batches);
            }
            assert_eq!(connection.reader_commands.len(), batches);
            while connection.reader_commands.pop().is_some() {}
        }

        let reader = tokio::spawn(reader.run());
        peer.write_all(&flatten(&frame::encode(Settings::default().frame(false)).unwrap()))
            .await
            .unwrap();
        let mut encoder = HpackEncoder::new(HpackConfig::default());
        let mut previous = None;
        for id in [1, 3, 5] {
            let mut headers = request_headers_frame(&mut encoder, id, None);
            headers.header.flags =
                FrameFlags::new(FrameFlags::END_HEADERS | FrameFlags::END_STREAM);
            peer.write_all(&flatten(&frame::encode(headers).unwrap())).await.unwrap();
            let accepted = H2Connection::read_server_stream(&connection).await.unwrap();
            assert_eq!(accepted.stream.id().as_u32(), id);
            if let Some(resource) = previous {
                assert!(H2StreamShared::resource_pool().get(resource).is_none());
            }
            let resource = accepted.stream.shared().id();
            let cancellation = CancellationToken::new();
            let (mut send, recv) = accepted.stream.split();
            recv.set_cancellation(&cancellation);
            drop(recv);
            if id == 3 {
                peer.write_all(&flatten(&frame::encode(reset_frame(id)).unwrap())).await.unwrap();
                cancellation.cancelled().await;
            }
            let packed = PackedUnary::encode(&[0x88], 1, None, |wire| {
                wire.put_u8(1);
                Ok::<_, ()>(())
            })
            .unwrap()
            .unwrap();
            send.send_direct(H2DirectSend::packed(packed)).unwrap();
            drop(send);
            loop {
                let frame = read_wire_frame(&mut peer).await;
                if frame.header.stream_id.as_u32() == id
                    && frame.header.flags.contains(FrameFlags::END_STREAM)
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(connection.reader_commands.len(), 1);
            assert!(H2StreamShared::resource_pool().get(resource).is_some());
            previous = Some(resource);
        }
        drop(peer);
        reader.await.unwrap();
        assert!(H2StreamShared::resource_pool().get(previous.unwrap()).is_none());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn releasing_next_wire_stream_does_not_publish_duplicates() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (_peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(ConnectionRole::Client, socket);

    while connection
        .writer_owned
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        tokio::task::yield_now().await;
    }
    let stream = connection
        .new_stream_shared(StreamId::new(1).unwrap(), INITIAL_WINDOW_SIZE as u32)
        .unwrap();
    stream.write_ready.store(true, Ordering::Release);
    // SAFETY: the test owns the connection baton.
    let core = unsafe { &mut *connection.writer.get() };
    core.ready_streams.clear();
    core.next_wire_stream_id = 1;
    core.next_local_stream_id = 3;
    core.streams.insert(stream.id, stream.clone());

    connection.release_next_wire_stream(core);
    connection.release_next_wire_stream(core);
    assert_eq!(core.ready_streams.pop_front().unwrap().id, stream.id);
    stream.ready_queued.store(false, Ordering::Release);
    assert!(core.ready_streams.pop_front().is_none());

    H2Connection::queue_ready(core, stream.clone());
    assert!(!connection.has_immediate_work());
    connection.commands.push(ConnectionCommand::Read(WriterMeta::PeerEnd(stream.id)));
    assert!(connection.has_immediate_work());
    core.streams.clear();
    core.ready_streams.pop_front();
    connection.commands.pop();
    connection.writer_owned.store(false, Ordering::Release);
    connection.close();
}

fn payload(bytes: &[u8]) -> IoBuf {
    let mut builder = IoBufBuilder::new();
    builder.put_slice(bytes);
    builder.finish()
}

fn flatten(buffer: &IoBuf) -> Vec<u8> {
    buffer.chunks().flatten().copied().collect()
}

fn decode_client_handshake(input: &mut IoBuf) {
    let settings =
        frame::decode(input, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(settings.header.kind, FrameKind::Settings);
    let update =
        frame::decode(input, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(update.header.kind, FrameKind::WindowUpdate);
    assert!(update.header.stream_id.is_connection());
    assert_eq!(
        flatten(&update.payload),
        ((LOCAL_CONNECTION_RECV_WINDOW - INITIAL_WINDOW_SIZE as usize) as u32).to_be_bytes()
    );
}

async fn read_wire_frame(peer: &mut TcpStream) -> Frame {
    let mut header = [0_u8; 9];
    peer.read_exact(&mut header).await.unwrap();
    let length =
        (usize::from(header[0]) << 16) | (usize::from(header[1]) << 8) | usize::from(header[2]);
    let mut wire = header.to_vec();
    wire.resize(9 + length, 0);
    peer.read_exact(&mut wire[9..]).await.unwrap();
    frame::decode(&mut payload(&wire), super::super::frame::DEFAULT_MAX_FRAME_SIZE)
        .unwrap()
        .unwrap()
}

fn data_frames(stream_id: u32, bytes: usize) -> Vec<u8> {
    let max_frame = super::super::frame::DEFAULT_MAX_FRAME_SIZE as usize;
    let mut remaining = bytes;
    let mut wire = Vec::new();
    while remaining != 0 {
        let length = remaining.min(max_frame);
        remaining -= length;
        let encoded = frame::encode(Frame {
            header: FrameHeader {
                length: length as u32,
                kind: FrameKind::Data,
                flags: FrameFlags::new(if remaining == 0 { FrameFlags::END_STREAM } else { 0 }),
                stream_id: StreamId::new(stream_id).unwrap(),
            },
            payload: payload(&vec![1_u8; length]),
        })
        .unwrap();
        wire.extend_from_slice(&flatten(&encoded));
    }
    wire
}

fn request_headers() -> HeaderBlock {
    let mut headers = HeaderBlock::new();
    headers.pseudo.method = Some(Bytes::from_static(b"POST"));
    headers.pseudo.scheme = Some(Bytes::from_static(b"https"));
    headers.pseudo.path = Some(Bytes::from_static(b"/"));
    headers
}

fn response_headers_frame(stream_id: u32, end_stream: bool) -> Frame {
    response_status_headers_frame(stream_id, 200, end_stream)
}

fn response_status_headers_frame(stream_id: u32, status: u16, end_stream: bool) -> Frame {
    let mut headers = HeaderBlock::new();
    headers.pseudo.status = Some(status);
    let payload = HpackEncoder::new(HpackConfig::default()).encode(&headers).unwrap();
    Frame {
        header: FrameHeader {
            length: payload.len() as u32,
            kind: FrameKind::Headers,
            flags: FrameFlags::new(
                FrameFlags::END_HEADERS | if end_stream { FrameFlags::END_STREAM } else { 0 },
            ),
            stream_id: StreamId::new(stream_id).unwrap(),
        },
        payload,
    }
}

fn request_headers_frame(
    encoder: &mut HpackEncoder,
    stream_id: u32,
    content_type: Option<&'static [u8]>,
) -> Frame {
    let mut headers = request_headers();
    if let Some(content_type) = content_type {
        headers.push(super::super::hpack::HeaderField {
            name: Bytes::from_static(b"content-type"),
            value: Bytes::from_static(content_type),
            indexing: super::super::hpack::HeaderIndexing::WithoutIndexing,
        });
    }
    let payload = encoder.encode(&headers).unwrap();
    Frame {
        header: FrameHeader {
            length: payload.len() as u32,
            kind: FrameKind::Headers,
            flags: FrameFlags::new(FrameFlags::END_HEADERS),
            stream_id: StreamId::new(stream_id).unwrap(),
        },
        payload,
    }
}

fn window_update_frame(stream_id: u32, increment: u32) -> Frame {
    Frame {
        header: FrameHeader {
            length: 4,
            kind: FrameKind::WindowUpdate,
            flags: FrameFlags::default(),
            stream_id: StreamId::new(stream_id).unwrap(),
        },
        payload: payload(&increment.to_be_bytes()),
    }
}

fn reset_frame(stream_id: u32) -> Frame {
    Frame {
        header: FrameHeader {
            length: 4,
            kind: FrameKind::RstStream,
            flags: FrameFlags::default(),
            stream_id: StreamId::new(stream_id).unwrap(),
        },
        payload: payload(&(ErrorCode::Cancel as u32).to_be_bytes()),
    }
}

fn ping_frame(payload: [u8; 8]) -> Frame {
    Frame {
        header: FrameHeader {
            length: 8,
            kind: FrameKind::Ping,
            flags: FrameFlags::default(),
            stream_id: StreamId::CONNECTION,
        },
        payload: self::payload(&payload),
    }
}

fn goaway_frame(last_stream_id: u32, error_code: u32) -> Frame {
    let mut builder = IoBufBuilder::new();
    builder.put_u32(last_stream_id);
    builder.put_u32(error_code);
    Frame {
        header: FrameHeader {
            length: 8,
            kind: FrameKind::GoAway,
            flags: FrameFlags::default(),
            stream_id: StreamId::CONNECTION,
        },
        payload: builder.finish(),
    }
}

fn window_update_core(role: ConnectionRole) -> H2WriterCore {
    H2WriterCore {
        role,
        timeline: Timeline::new(role == ConnectionRole::Server),
        next_local_stream_id: 9,
        next_wire_stream_id: 9,
        last_peer_stream_id: 0,
        last_local_stream_id: 0,
        streams: HashMap::new(),
        ready_streams: VecDeque::new(),
        ready_packed: VecDeque::new(),
        packed_retired: smallvec::SmallVec::new(),
        terminal_streams: VecDeque::new(),
        pending_opens: VecDeque::new(),
        pending_peer_batch: None,
        control_frames: VecDeque::new(),
        batch: WriteBatch::default(),
        write_limit: WRITE_BYTES,
        peer_settings: Settings::default(),
        hpack_encoder: HpackEncoder::new(HpackConfig::default()),
        peer_goaway_last_stream_id: None,
        connection_send_window: INITIAL_WINDOW_SIZE,
    }
}

#[test]
fn late_window_updates_for_retired_streams_do_not_fail_the_connection() {
    for role in [ConnectionRole::Client, ConnectionRole::Server] {
        let mut core = window_update_core(role);
        match role {
            ConnectionRole::Client => core.last_local_stream_id = 3,
            ConnectionRole::Server => core.last_peer_stream_id = 3,
        }
        // Stream 1 has been reaped, or was implicitly closed when 3 opened.
        assert!(
            H2Connection::handle_window_update(&mut core, window_update_frame(1, 32768)).is_ok()
        );
        assert!(
            H2Connection::handle_window_update(&mut core, window_update_frame(3, 32768)).is_ok()
        );
        // Allocation alone must not mark never-opened IDs as closed.
        assert_eq!(
            H2Connection::handle_window_update(&mut core, window_update_frame(5, 1)),
            Err(RecvStreamError::ProtocolError)
        );
        assert_eq!(
            H2Connection::handle_window_update(&mut core, window_update_frame(2, 1)),
            Err(RecvStreamError::ProtocolError)
        );
        assert!(H2Connection::handle_window_update(&mut core, window_update_frame(0, 1)).is_ok());
        assert_eq!(core.connection_send_window, INITIAL_WINDOW_SIZE + 1);
    }
}

#[test]
fn late_resets_for_retired_streams_do_not_fail_the_connection() {
    for role in [ConnectionRole::Client, ConnectionRole::Server] {
        let mut core = window_update_core(role);
        match role {
            ConnectionRole::Client => core.last_local_stream_id = 3,
            ConnectionRole::Server => core.last_peer_stream_id = 3,
        }
        assert!(H2Connection::handle_reset(&mut core, reset_frame(1)).is_ok());
        assert_eq!(
            H2Connection::handle_reset(&mut core, reset_frame(5),),
            Err(RecvStreamError::ProtocolError)
        );
    }
}

#[test]
fn window_updates_distinguish_allocated_idle_streams_from_half_closed_streams() {
    let mut core = window_update_core(ConnectionRole::Client);
    let id = StreamId::new(1).unwrap();
    let stream = H2StreamShared::resource_pool()
        .acquire_with_init(|| {
            H2Connection::stream_shared(id, h2_connection_id(NULL_ID), INITIAL_WINDOW_SIZE as u32)
        })
        .unwrap();
    core.streams.insert(id, stream.clone());
    assert_eq!(
        H2Connection::handle_window_update(&mut core, window_update_frame(1, 1)),
        Err(RecvStreamError::ProtocolError)
    );
    stream.state.store(STREAM_WIRE_OPEN | STREAM_LOCAL_CLOSED, Ordering::Release);
    // No more DATA can be sent, so even a large late grant is ignored.
    assert!(
        H2Connection::handle_window_update(
            &mut core,
            window_update_frame(1, MAX_WINDOW_SIZE as u32)
        )
        .is_ok()
    );
    // Malformed frames remain errors.
    assert_eq!(
        H2Connection::handle_window_update(&mut core, window_update_frame(0, 0)),
        Err(RecvStreamError::ProtocolError)
    );
}

#[tokio::test]
async fn ping_is_acknowledged_without_waking_a_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);

    let mut client_handshake = vec![0; CLIENT_HANDSHAKE_SIZE];
    peer.read_exact(&mut client_handshake).await.unwrap();
    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let opaque = *b"12345678";
    let ping = frame::encode(ping_frame(opaque)).unwrap();
    let mut inbound = flatten(&settings);
    inbound.extend_from_slice(&flatten(&ping));
    peer.write_all(&inbound).await.unwrap();

    let mut outbound = vec![0; 9 + 9 + opaque.len()];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut outbound))
        .await
        .unwrap()
        .unwrap();
    let mut frames = payload(&outbound);
    let settings_ack =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(settings_ack.header.kind, FrameKind::Settings);
    assert!(settings_ack.header.flags.contains(FrameFlags::ACK));
    let ping_ack =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(ping_ack.header.kind, FrameKind::Ping);
    assert!(ping_ack.header.flags.contains(FrameFlags::ACK));
    assert_eq!(flatten(&ping_ack.payload), opaque);
    connection.close();
}

#[tokio::test]
async fn goaway_only_rejects_streams_the_peer_did_not_process() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let first = connection.open_stream().await.unwrap();
    let second = connection.open_stream().await.unwrap();
    let (_first_send, mut first_recv) = first.split();
    let (_second_send, mut second_recv) = second.split();

    let mut client_handshake = vec![0; CLIENT_HANDSHAKE_SIZE];
    peer.read_exact(&mut client_handshake).await.unwrap();
    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let goaway = frame::encode(goaway_frame(1, 0)).unwrap();
    let response = frame::encode(response_headers_frame(1, true)).unwrap();
    let mut inbound = flatten(&settings);
    inbound.extend_from_slice(&flatten(&goaway));
    inbound.extend_from_slice(&flatten(&response));
    peer.write_all(&inbound).await.unwrap();

    assert!(matches!(second_recv.recv().await, Err(RecvStreamError::UnprocessedByPeer(0))));
    assert!(matches!(
        first_recv.recv().await.unwrap(),
        Some(ReceivedEvent::Headers { end_stream: true, .. })
    ));
    assert_eq!(connection.state.load(Ordering::Acquire), CONNECTION_DRAINING);
    assert!(matches!(connection.open_stream().await, Err(OpenStreamError::ConnectionDraining)));
    connection.close();
}

#[tokio::test]
async fn max_concurrent_streams_parks_open_until_a_stream_finishes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);

    let mut client_handshake = vec![0; CLIENT_HANDSHAKE_SIZE];
    peer.read_exact(&mut client_handshake).await.unwrap();
    let settings = Settings { max_concurrent_streams: Some(1), ..Settings::default() };
    peer.write_all(&flatten(&frame::encode(settings.frame(false)).unwrap())).await.unwrap();
    let mut ack = [0_u8; 9];
    peer.read_exact(&mut ack).await.unwrap();

    let first = connection.open_stream().await.unwrap();
    let mut second = Box::pin(connection.open_stream());
    assert!(tokio::time::timeout(Duration::from_millis(20), &mut second).await.is_err());

    let (mut first_send, mut first_recv) = first.split();
    first_send
        .send_headers(request_headers(), true)
        .unwrap_or_else(|_| panic!("send headers failed"));
    let mut request = [0_u8; 12];
    peer.read_exact(&mut request).await.unwrap();
    peer.write_all(&flatten(&frame::encode(response_headers_frame(1, true)).unwrap()))
        .await
        .unwrap();
    assert!(matches!(
        first_recv.recv().await.unwrap(),
        Some(ReceivedEvent::Headers { end_stream: true, .. })
    ));

    let second = tokio::time::timeout(Duration::from_secs(2), &mut second).await.unwrap().unwrap();
    assert_eq!(second.id().as_u32(), 3);
    connection.close();
}

#[tokio::test]
async fn server_reader_dispatches_buffered_request_before_reading_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut peer = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let mut encoder = HpackEncoder::new(HpackConfig::default());
    let mut request = |id| {
        let headers = request_headers_frame(&mut encoder, id, None);
        let mut wire = flatten(&frame::encode(headers).unwrap());
        wire.extend(data_frames(id, 1));
        wire
    };
    let mut input = CLIENT_PREFACE.to_vec();
    input.extend(flatten(&frame::encode(Settings::default().frame(false)).unwrap()));
    input.extend(request(1));
    let second = request(3);
    peer.write_all(&second).await.unwrap();
    // Readiness alone does not guarantee a full request is queued. Check the
    // precondition for combining buffered and socket frames without consuming it.
    let mut peeked = vec![0; second.len()];
    tokio::time::timeout(Duration::from_secs(1), async {
        while server.peek(&mut peeked).await.unwrap() < second.len() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(peeked, second);
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(server)))
        .unwrap();

    let (connection, reader) = H2Connection::new_server(
        socket,
        payload(&input),
        H2ServerLimits {
            max_header_size: 32 * 1024,
            max_body_size: 1024 * 1024,
            max_concurrent_streams: None,
            http2: Http2Options::default(),
        },
    )
    .unwrap();

    tokio::spawn(reader.run());
    let accepted = tokio::time::timeout(Duration::from_secs(1), async {
        [
            H2Connection::read_server_stream(&connection).await.unwrap(),
            H2Connection::read_server_stream(&connection).await.unwrap(),
        ]
    })
    .await
    .unwrap();
    assert_eq!(accepted.iter().map(|a| a.stream.id().as_u32()).collect::<Vec<_>>(), [1, 3]);
    connection.close();
}

#[tokio::test]
async fn server_refuses_only_the_excess_stream() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for limit in [None, Some(1)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut peer = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
            let (server, _) = listener.accept().await.unwrap();
            let socket = TcpSocket::resource_pool()
                .acquire_with_init(|| TcpSocket::new(TcpTransport::new(server)))
                .unwrap();
            let (connection, reader) = H2Connection::new_server(
                socket,
                payload(CLIENT_PREFACE),
                H2ServerLimits {
                    max_header_size: 32 * 1024,
                    max_body_size: 64 * 1024 * 1024,
                    max_concurrent_streams: limit,
                    http2: Http2Options::default(),
                },
            )
            .unwrap();
            H2Connection::start_reader(reader);
            let settings_frame = read_wire_frame(&mut peer).await;
            assert_eq!(settings_frame.header.kind, FrameKind::Settings);
            let mut settings = Settings::default();
            settings.apply_payload(&settings_frame.payload).unwrap();
            assert_eq!(settings.max_concurrent_streams, limit);

            // With no advertised limit, fill the accept queue without polling it.
            let accepted = limit.unwrap_or(ACCEPTED_STREAMS as u32);
            let refused_id = 2 * accepted + 1;
            let mut encoder = HpackEncoder::new(HpackConfig::default());
            let mut wire = flatten(&frame::encode(Settings::default().frame(false)).unwrap());
            for stream_id in (1..=refused_id).step_by(2) {
                let content_type = (stream_id == refused_id).then_some(&b"application/grpc"[..]);
                let headers = request_headers_frame(&mut encoder, stream_id, content_type);
                wire.extend(flatten(&frame::encode(headers).unwrap()));
            }
            wire.extend(data_frames(refused_id, 1));
            peer.write_all(&wire).await.unwrap();

            let reset = loop {
                let frame = read_wire_frame(&mut peer).await;
                if frame.header.kind == FrameKind::RstStream {
                    break frame;
                }
            };
            assert_eq!(reset.header.stream_id.as_u32(), refused_id);
            assert_eq!(flatten(&reset.payload), (ErrorCode::RefusedStream as u32).to_be_bytes());

            let first = connection.try_accept_stream().unwrap();
            assert_eq!(first.stream.id().as_u32(), 1);
            let next_id = refused_id + 2;
            let headers = request_headers_frame(&mut encoder, next_id, Some(b"application/grpc"));
            for frame in [reset_frame(1), ping_frame([0; 8])] {
                peer.write_all(&flatten(&frame::encode(frame).unwrap())).await.unwrap();
            }
            while read_wire_frame(&mut peer).await.header.kind != FrameKind::Ping {}
            for frame in [headers, ping_frame([1; 8])] {
                peer.write_all(&flatten(&frame::encode(frame).unwrap())).await.unwrap();
            }
            while read_wire_frame(&mut peer).await.header.kind != FrameKind::Ping {}
            for stream_id in (3..refused_id).step_by(2).chain(std::iter::once(next_id)) {
                let accepted = connection.try_accept_stream().unwrap();
                assert_eq!(accepted.stream.id().as_u32(), stream_id);
            }
            connection.close();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn canceled_pending_open_does_not_consume_a_stream_id() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);

    let mut client_handshake = vec![0; CLIENT_HANDSHAKE_SIZE];
    peer.read_exact(&mut client_handshake).await.unwrap();
    let blocked = Settings { max_concurrent_streams: Some(0), ..Settings::default() };
    peer.write_all(&flatten(&frame::encode(blocked.frame(false)).unwrap())).await.unwrap();
    let mut ack = [0_u8; 9];
    peer.read_exact(&mut ack).await.unwrap();

    let mut canceled = Box::pin(connection.open_stream());
    assert!(tokio::time::timeout(Duration::from_millis(20), &mut canceled).await.is_err());
    drop(canceled);

    let enabled = Settings { max_concurrent_streams: Some(1), ..Settings::default() };
    peer.write_all(&flatten(&frame::encode(enabled.frame(false)).unwrap())).await.unwrap();
    peer.read_exact(&mut ack).await.unwrap();
    let stream = connection.open_stream().await.unwrap();
    assert_eq!(stream.id().as_u32(), 1);
    connection.close();
}

#[tokio::test]
async fn dropping_both_stream_halves_sends_cancel_after_headers_reach_wire() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (mut send, recv) = stream.split();
    send.send_headers(request_headers(), false).unwrap_or_else(|_| panic!("send headers failed"));

    let mut initial = vec![0; CLIENT_HANDSHAKE_SIZE + 9 + 3];
    peer.read_exact(&mut initial).await.unwrap();
    drop(send);
    drop(recv);

    let mut reset = [0_u8; 13];
    peer.read_exact(&mut reset).await.unwrap();
    let reset = frame::decode(&mut payload(&reset), super::super::frame::DEFAULT_MAX_FRAME_SIZE)
        .unwrap()
        .unwrap();
    assert_eq!(reset.header.kind, FrameKind::RstStream);
    assert_eq!(reset.header.stream_id.as_u32(), 1);
    assert_eq!(flatten(&reset.payload), (ErrorCode::Cancel as u32).to_be_bytes());
    connection.close();
}

#[tokio::test]
async fn endpoint_drop_keeps_queued_end_stream_when_peer_finishes_during_the_same_turn() {
    for explicit_cancel in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        let socket = TcpSocket::resource_pool()
            .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
            .unwrap();
        let connection = H2Connection::new(ConnectionRole::Client, socket);
        let stream = connection.open_stream().await.unwrap();
        let shared = stream.shared().clone();
        let (mut send, recv) = stream.split();
        send.send_headers(request_headers(), false).ok().unwrap();
        let mut handshake = vec![0; CLIENT_HANDSHAKE_SIZE];
        peer.read_exact(&mut handshake).await.unwrap();
        assert_eq!(read_wire_frame(&mut peer).await.header.kind, FrameKind::Headers);

        while connection
            .writer_owned
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            tokio::task::yield_now().await;
        }
        let cancel = send.cancel_handle();
        send.send_data(payload(b"final data"), true).ok().unwrap();
        drop(send);
        drop(recv);
        // The connection owner finishes handling the peer's terminal frame
        // after the application has already released both of its endpoints.
        shared.state.fetch_or(STREAM_REMOTE_CLOSED, Ordering::AcqRel);
        if explicit_cancel {
            cancel.cancel();
        }
        connection.writer_owned.store(false, Ordering::Release);
        H2Connection::try_drive(connection.clone());

        let frame =
            tokio::time::timeout(Duration::from_secs(2), read_wire_frame(&mut peer)).await.unwrap();
        assert_eq!(frame.header.stream_id, shared.id);
        if explicit_cancel {
            assert_eq!(frame.header.kind, FrameKind::RstStream);
            assert_eq!(flatten(&frame.payload), (ErrorCode::Cancel as u32).to_be_bytes());
        } else {
            assert_eq!(frame.header.kind, FrameKind::Data);
            assert!(frame.header.flags.contains(FrameFlags::END_STREAM));
            assert_eq!(flatten(&frame.payload), b"final data");
        }
        connection.close();
    }
}

#[tokio::test]
async fn abandoning_before_headers_reach_the_batch_emits_nothing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (mut send, recv) = stream.split();

    let mut handshake = vec![0; CLIENT_HANDSHAKE_SIZE];
    peer.read_exact(&mut handshake).await.unwrap();
    connection.writer_owned.store(true, Ordering::Release);
    send.send_headers(request_headers(), false).unwrap_or_else(|_| panic!("send headers failed"));
    drop(send);
    drop(recv);
    connection.writer_owned.store(false, Ordering::Release);
    H2Connection::try_drive(connection.clone());

    let mut byte = [0_u8; 1];
    assert!(
        tokio::time::timeout(Duration::from_millis(20), peer.read_exact(&mut byte)).await.is_err()
    );
    connection.close();
}

#[tokio::test]
async fn data_outliving_a_reaped_stream_still_restores_connection_credit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new_with_options(
        super::ConnectionRole::Client,
        socket,
        Http2Options::default().stream_window_size(64 * 1024 * 1024),
    );
    let stream = connection.open_stream().await.unwrap();
    let (mut send, mut recv) = stream.split();
    send.send_headers(request_headers(), true).unwrap_or_else(|_| panic!("send headers failed"));

    let mut request = vec![0; CLIENT_HANDSHAKE_SIZE + 9 + 3];
    peer.read_exact(&mut request).await.unwrap();
    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let headers = frame::encode(response_headers_frame(1, false)).unwrap();
    let mut inbound = flatten(&settings);
    inbound.extend_from_slice(&flatten(&headers));
    inbound.extend_from_slice(&data_frames(1, CONNECTION_WINDOW_UPDATE_THRESHOLD));
    peer.write_all(&inbound).await.unwrap();

    assert!(matches!(recv.recv().await.unwrap(), Some(ReceivedEvent::Headers { .. })));
    let mut received = Vec::new();
    let mut received_bytes = 0;
    while received_bytes < CONNECTION_WINDOW_UPDATE_THRESHOLD {
        match recv.recv().await.unwrap().unwrap() {
            ReceivedEvent::Data(data) => {
                received_bytes += data.payload.len();
                received.push(data);
            }
            ReceivedEvent::Headers { .. } => panic!("expected DATA"),
        }
    }
    drop(send);
    drop(recv);
    drop(received);

    let ack = read_wire_frame(&mut peer).await;
    assert_eq!(ack.header.kind, FrameKind::Settings);
    let mut restored = 0_u32;
    while restored == 0 {
        let update = read_wire_frame(&mut peer).await;
        assert_eq!(update.header.kind, FrameKind::WindowUpdate);
        if update.header.stream_id.is_connection() {
            restored = u32::from_be_bytes(flatten(&update.payload).try_into().unwrap());
        }
    }
    assert_eq!(restored, CONNECTION_WINDOW_UPDATE_THRESHOLD as u32);
    connection.close();
}

#[tokio::test]
async fn idle_submitter_opens_stream_and_writes_data_inline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);

    let stream = connection.open_stream().await.unwrap();
    assert_eq!(stream.id().as_u32(), 1);
    let (mut send, recv) = stream.split();
    assert_eq!(recv.id().as_u32(), 1);
    send.send_headers(request_headers(), false).unwrap_or_else(|_| panic!("send headers failed"));
    send.send_data(payload(b"hello"), true).unwrap_or_else(|_| panic!("send failed"));
    assert!(matches!(send.send_data(payload(b"late"), false), Err(SendStreamError::Closed(_))));

    // Client SETTINGS has three six-byte entries; DATA carries five bytes.
    let mut wire = vec![0; CLIENT_HANDSHAKE_SIZE + 9 + 3 + 9 + 5];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&wire[..CLIENT_PREFACE.len()], CLIENT_PREFACE);
    let mut input = payload(&wire[CLIENT_PREFACE.len()..]);
    decode_client_handshake(&mut input);
    let headers =
        frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(headers.header.kind, FrameKind::Headers);
    assert!(headers.header.flags.contains(FrameFlags::END_HEADERS));
    assert_eq!(flatten(&headers.payload), [0x83, 0x87, 0x84]);
    let data =
        frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(data.header.kind, FrameKind::Data);
    assert_eq!(data.header.stream_id.as_u32(), 1);
    assert!(data.header.flags.contains(FrameFlags::END_STREAM));
    assert_eq!(data.payload.chunks().flatten().copied().collect::<Vec<_>>(), b"hello");
}

#[tokio::test]
async fn pushed_data_stays_queued_until_flush_then_leaves_together() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);

    let (mut send, _recv) = connection.open_stream().await.unwrap().split();
    send.send_headers(request_headers(), false).unwrap_or_else(|_| panic!("send headers failed"));
    let mut head = vec![0; CLIENT_HANDSHAKE_SIZE + 9 + 3];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut head))
        .await
        .unwrap()
        .unwrap();

    for body in [b"a", b"b", b"c"] {
        send.push_data(payload(body), false).unwrap_or_else(|_| panic!("push failed"));
    }
    let mut byte = [0; 1];
    assert!(
        tokio::time::timeout(Duration::from_millis(100), peer.read_exact(&mut byte)).await.is_err(),
        "pushed data must not reach the wire before flush"
    );

    std::future::poll_fn(|cx| send.poll_flush(cx)).await.unwrap_or_else(|_| panic!("flush"));
    let mut wire = vec![0; 3 * (9 + 1)];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    let mut input = payload(&wire);
    for expected in *b"abc" {
        let data = frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE)
            .unwrap()
            .unwrap();
        assert_eq!(data.header.kind, FrameKind::Data);
        assert_eq!(flatten(&data.payload), [expected]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_stream_writers_are_combined_without_corrupting_frames() {
    const STREAMS: usize = 32;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let barrier = Arc::new(Barrier::new(STREAMS + 1));
    let mut writers = Vec::with_capacity(STREAMS);

    for value in 0..STREAMS {
        let stream = connection.open_stream().await.unwrap();
        let stream_id = stream.id().as_u32();
        let (mut send, _recv) = stream.split();
        let barrier = barrier.clone();
        writers.push(tokio::spawn(async move {
            barrier.wait().await;
            send.send_headers(request_headers(), false)
                .unwrap_or_else(|_| panic!("send headers failed"));
            send.send_data(payload(&[value as u8]), true).unwrap_or_else(|_| panic!("send failed"));
            (stream_id, value as u8, _recv)
        }));
    }
    barrier.wait().await;

    let mut expected = HashMap::new();
    let mut receivers = Vec::with_capacity(STREAMS);
    for writer in writers {
        let (stream_id, value, recv) = writer.await.unwrap();
        expected.insert(stream_id, value);
        receivers.push(recv);
    }

    let mut wire = vec![0; CLIENT_HANDSHAKE_SIZE + STREAMS * (9 + 3 + 9 + 1)];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&wire[..CLIENT_PREFACE.len()], CLIENT_PREFACE);

    let mut input = payload(&wire[CLIENT_PREFACE.len()..]);
    decode_client_handshake(&mut input);
    let mut headers_seen = HashSet::new();
    for _ in 0..STREAMS * 2 {
        let frame = frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE)
            .unwrap()
            .unwrap();
        match frame.header.kind {
            FrameKind::Headers => {
                assert!(frame.header.flags.contains(FrameFlags::END_HEADERS));
                headers_seen.insert(frame.header.stream_id.as_u32());
            }
            FrameKind::Data => {
                assert!(headers_seen.contains(&frame.header.stream_id.as_u32()));
                assert!(frame.header.flags.contains(FrameFlags::END_STREAM));
                let actual = flatten(&frame.payload);
                assert_eq!(actual, [expected.remove(&frame.header.stream_id.as_u32()).unwrap()]);
            }
            kind => panic!("unexpected frame: {kind:?}"),
        }
    }
    assert!(input.is_empty());
    assert!(expected.is_empty());
    drop(receivers);
}

#[tokio::test]
async fn large_data_is_split_at_the_peer_frame_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (mut send, _recv) = stream.split();
    send.send_headers(request_headers(), false).unwrap_or_else(|_| panic!("send headers failed"));
    let body = vec![7_u8; super::super::frame::DEFAULT_MAX_FRAME_SIZE as usize + 3];
    send.send_data(payload(&body), true).unwrap_or_else(|_| panic!("send failed"));

    let mut wire = vec![
        0;
        CLIENT_HANDSHAKE_SIZE
            + 9
            + 3
            + 9
            + super::super::frame::DEFAULT_MAX_FRAME_SIZE as usize
            + 9
            + 3
    ];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    let mut input = payload(&wire[CLIENT_PREFACE.len()..]);
    decode_client_handshake(&mut input);
    let _headers =
        frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    let first =
        frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    let second =
        frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(first.payload.len(), super::super::frame::DEFAULT_MAX_FRAME_SIZE as usize);
    assert!(!first.header.flags.contains(FrameFlags::END_STREAM));
    assert_eq!(second.payload.len(), 3);
    assert!(second.header.flags.contains(FrameFlags::END_STREAM));
    connection.close();
}

#[tokio::test]
async fn data_waits_for_both_connection_and_stream_window_updates() {
    const REMAINDER: usize = 10;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (mut send, _recv) = stream.split();
    send.send_headers(request_headers(), false).unwrap_or_else(|_| panic!("send headers failed"));
    let body = vec![9_u8; INITIAL_WINDOW_SIZE as usize + REMAINDER];
    send.send_data(payload(&body), true).unwrap_or_else(|_| panic!("send failed"));

    // Four DATA frames consume the entire initial 65,535-byte connection
    // and stream windows. The ten-byte tail must remain owner-local.
    let mut initial = vec![0; CLIENT_HANDSHAKE_SIZE + 9 + 3 + INITIAL_WINDOW_SIZE as usize + 4 * 9];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut initial))
        .await
        .unwrap()
        .unwrap();
    let mut frames = payload(&initial[CLIENT_PREFACE.len()..]);
    decode_client_handshake(&mut frames);
    let _headers =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    let mut sent = 0;
    while !frames.is_empty() {
        let data = frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE)
            .unwrap()
            .unwrap();
        sent += data.payload.len();
        assert!(!data.header.flags.contains(FrameFlags::END_STREAM));
    }
    assert_eq!(sent, INITIAL_WINDOW_SIZE as usize);

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let connection_window = frame::encode(window_update_frame(0, REMAINDER as u32)).unwrap();
    let stream_window = frame::encode(window_update_frame(1, REMAINDER as u32)).unwrap();
    let mut updates = flatten(&settings);
    updates.extend_from_slice(&flatten(&connection_window));
    updates.extend_from_slice(&flatten(&stream_window));
    peer.write_all(&updates).await.unwrap();

    // SETTINGS ACK is emitted before the newly unblocked DATA tail.
    let mut resumed = vec![0; 9 + 9 + REMAINDER];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut resumed))
        .await
        .unwrap()
        .unwrap();
    let mut frames = payload(&resumed);
    let ack =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(ack.header.kind, FrameKind::Settings);
    assert!(ack.header.flags.contains(FrameFlags::ACK));
    let tail =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(tail.payload.len(), REMAINDER);
    assert!(tail.header.flags.contains(FrameFlags::END_STREAM));
    connection.close();
}

#[tokio::test]
async fn unary_direct_send_keeps_trailers_after_flow_control_resume() {
    const REMAINDER: usize = 10;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (mut send, _recv) = stream.split();
    let body = vec![9_u8; INITIAL_WINDOW_SIZE as usize + REMAINDER];

    // Prevent inline ownership so the producer-side representation can be
    // inspected before the connection consumes it.
    connection.writer_owned.store(true, Ordering::Release);
    send.send_complete_direct(request_headers(), Some(payload(&body)), Some(HeaderBlock::new()))
        .unwrap_or_else(|_| panic!("direct send failed"));
    assert!(send.shared.outbound_if_present().is_none());
    assert_ne!(send.shared.state.load(Ordering::Acquire) & STREAM_DIRECT_SEND_PENDING, 0);
    connection.writer_owned.store(false, Ordering::Release);
    H2Connection::try_drive(connection.clone());

    let mut initial = vec![0; CLIENT_HANDSHAKE_SIZE + 9 + 3 + INITIAL_WINDOW_SIZE as usize + 4 * 9];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut initial))
        .await
        .unwrap()
        .unwrap();
    let mut frames = payload(&initial[CLIENT_PREFACE.len()..]);
    decode_client_handshake(&mut frames);
    let _headers =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    while !frames.is_empty() {
        let data = frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE)
            .unwrap()
            .unwrap();
        assert_eq!(data.header.kind, FrameKind::Data);
        assert!(!data.header.flags.contains(FrameFlags::END_STREAM));
    }

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let connection_window = frame::encode(window_update_frame(0, REMAINDER as u32)).unwrap();
    let stream_window = frame::encode(window_update_frame(1, REMAINDER as u32)).unwrap();
    let mut updates = flatten(&settings);
    updates.extend_from_slice(&flatten(&connection_window));
    updates.extend_from_slice(&flatten(&stream_window));
    peer.write_all(&updates).await.unwrap();

    // SETTINGS ACK, the DATA remainder, then trailers carrying END_STREAM.
    let mut resumed = vec![0; 9 + 9 + REMAINDER + 9];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut resumed))
        .await
        .unwrap()
        .unwrap();
    let mut frames = payload(&resumed);
    let ack =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(ack.header.kind, FrameKind::Settings);
    assert!(ack.header.flags.contains(FrameFlags::ACK));
    let tail =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(tail.header.kind, FrameKind::Data);
    assert_eq!(tail.payload.len(), REMAINDER);
    assert!(!tail.header.flags.contains(FrameFlags::END_STREAM));
    let trailers =
        frame::decode(&mut frames, super::super::frame::DEFAULT_MAX_FRAME_SIZE).unwrap().unwrap();
    assert_eq!(trailers.header.kind, FrameKind::Headers);
    assert!(trailers.header.flags.contains(FrameFlags::END_HEADERS));
    assert!(trailers.header.flags.contains(FrameFlags::END_STREAM));
    connection.close();
}

#[tokio::test]
async fn large_streams_take_turns_at_the_data_quantum() {
    const BODY: usize = 20 * 1024;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let first = connection.open_stream().await.unwrap();
    let second = connection.open_stream().await.unwrap();
    let (mut first_send, _first_recv) = first.split();
    let (mut second_send, _second_recv) = second.split();

    // Hold the baton so both producers publish before either can drain.
    connection.writer_owned.store(true, Ordering::Release);
    first_send
        .send_headers(request_headers(), false)
        .unwrap_or_else(|_| panic!("first headers failed"));
    first_send
        .send_data(payload(&vec![1_u8; BODY]), true)
        .unwrap_or_else(|_| panic!("first data failed"));
    second_send
        .send_headers(request_headers(), false)
        .unwrap_or_else(|_| panic!("second headers failed"));
    second_send
        .send_data(payload(&vec![2_u8; BODY]), true)
        .unwrap_or_else(|_| panic!("second data failed"));
    connection.writer_owned.store(false, Ordering::Release);
    H2Connection::try_drive(connection.clone());

    let mut wire = vec![0; CLIENT_HANDSHAKE_SIZE + 2 * (9 + 3) + 4 * 9 + 2 * BODY];
    tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    let mut input = payload(&wire[CLIENT_PREFACE.len()..]);
    decode_client_handshake(&mut input);
    let mut sequence = Vec::new();
    while !input.is_empty() {
        let frame = frame::decode(&mut input, super::super::frame::DEFAULT_MAX_FRAME_SIZE)
            .unwrap()
            .unwrap();
        if frame.header.kind == FrameKind::Data {
            sequence.push((frame.header.stream_id.as_u32(), frame.payload.len()));
        }
    }
    assert_eq!(
        sequence,
        [
            (1, DEFAULT_MAX_FRAME_SIZE as usize),
            (3, DEFAULT_MAX_FRAME_SIZE as usize),
            (1, BODY - DEFAULT_MAX_FRAME_SIZE as usize),
            (3, BODY - DEFAULT_MAX_FRAME_SIZE as usize),
        ]
    );
    connection.close();
}

#[tokio::test]
async fn dropping_received_data_batches_connection_and_stream_window_updates() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new_with_options(
        super::ConnectionRole::Client,
        socket,
        Http2Options::default().stream_window_size(64 * 1024 * 1024),
    );
    let stream = connection.open_stream().await.unwrap();
    let (_send, mut recv) = stream.split();

    let mut client_handshake = vec![0; CLIENT_HANDSHAKE_SIZE];
    peer.read_exact(&mut client_handshake).await.unwrap();
    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let headers = frame::encode(response_headers_frame(1, false)).unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&headers));
    wire.extend_from_slice(&data_frames(1, CONNECTION_WINDOW_UPDATE_THRESHOLD));
    peer.write_all(&wire).await.unwrap();

    assert!(matches!(recv.recv().await.unwrap().unwrap(), ReceivedEvent::Headers { .. }));
    let mut received_bytes = 0;
    while received_bytes < CONNECTION_WINDOW_UPDATE_THRESHOLD {
        let event = recv.recv().await.unwrap().unwrap();
        let ReceivedEvent::Data(data) = event else { panic!("expected DATA") };
        received_bytes += data.payload.len();
        drop(data);
    }

    let ack = read_wire_frame(&mut peer).await;
    assert_eq!(ack.header.kind, FrameKind::Settings);
    let mut connection_credit = 0_u32;
    let mut stream_credit = 0_u32;
    while connection_credit < CONNECTION_WINDOW_UPDATE_THRESHOLD as u32
        || stream_credit < STREAM_WINDOW_UPDATE_THRESHOLD as u32
    {
        let update = read_wire_frame(&mut peer).await;
        assert_eq!(update.header.kind, FrameKind::WindowUpdate);
        let increment = u32::from_be_bytes(flatten(&update.payload).try_into().unwrap());
        if update.header.stream_id.is_connection() {
            connection_credit += increment;
        } else {
            assert_eq!(update.header.stream_id.as_u32(), 1);
            stream_credit += increment;
        }
    }
    assert_eq!(connection_credit, CONNECTION_WINDOW_UPDATE_THRESHOLD as u32);
    // Once END_STREAM is processed the stream no longer needs its final
    // half-window restored; only the still-live connection credit matters.
    assert!(stream_credit >= STREAM_WINDOW_UPDATE_THRESHOLD as u32);
    assert!(stream_credit <= CONNECTION_WINDOW_UPDATE_THRESHOLD as u32);
    connection.close();
}

#[tokio::test]
async fn read_continuation_delivers_data_and_remote_end_to_one_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (_send, mut recv) = stream.split();

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let headers = frame::encode(response_headers_frame(1, false)).unwrap();
    let response = frame::encode(Frame {
        header: FrameHeader {
            length: 8,
            kind: FrameKind::Data,
            flags: FrameFlags::new(FrameFlags::END_STREAM),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: payload(b"response"),
    })
    .unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&headers));
    wire.extend_from_slice(&flatten(&response));
    peer.write_all(&wire).await.unwrap();

    let received_headers =
        tokio::time::timeout(Duration::from_secs(2), recv.recv()).await.unwrap().unwrap().unwrap();
    assert!(matches!(
        received_headers,
        ReceivedEvent::Headers { headers, end_stream: false, trailers: false }
            if headers.pseudo.status == Some(200)
    ));
    let received = recv.recv().await.unwrap().unwrap();
    let ReceivedEvent::Data(received) = received else { panic!("expected DATA") };
    assert!(received.end_stream);
    assert_eq!(flatten(&received.payload), b"response");
    assert!(recv.recv().await.unwrap().is_none());
    connection.close();
}

#[tokio::test]
async fn inbound_data_beyond_old_queue_capacity_is_coalesced() {
    const DATA_FRAMES: usize = 40;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (_send, mut recv) = stream.split();

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let headers = frame::encode(response_headers_frame(1, false)).unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&headers));
    for index in 0..DATA_FRAMES {
        let data = frame::encode(Frame {
            header: FrameHeader {
                length: 1,
                kind: FrameKind::Data,
                flags: FrameFlags::new(if index + 1 == DATA_FRAMES {
                    FrameFlags::END_STREAM
                } else {
                    0
                }),
                stream_id: StreamId::new(1).unwrap(),
            },
            payload: payload(&[index as u8]),
        })
        .unwrap();
        wire.extend_from_slice(&flatten(&data));
    }
    peer.write_all(&wire).await.unwrap();

    let received = tokio::time::timeout(Duration::from_secs(2), async {
        let mut values = Vec::new();
        while let Some(event) = recv.recv().await.unwrap() {
            if let ReceivedEvent::Data(data) = event {
                values.extend(flatten(&data.payload));
            }
        }
        values
    })
    .await
    .unwrap();
    assert_eq!(received, (0..DATA_FRAMES).map(|value| value as u8).collect::<Vec<_>>());
    assert_eq!(connection.state.load(Ordering::Acquire), CONNECTION_OPEN);
    connection.close();
}

#[tokio::test]
async fn slow_stream_does_not_block_other_streams_on_the_connection() {
    const DATA_FRAMES: usize = 40;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let first = connection.open_stream().await.unwrap();
    let second = connection.open_stream().await.unwrap();
    let (_first_send, _first_recv) = first.split();
    let (_second_send, mut second_recv) = second.split();

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let first_headers = frame::encode(response_headers_frame(1, false)).unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&first_headers));
    for index in 0..DATA_FRAMES {
        let data = frame::encode(Frame {
            header: FrameHeader {
                length: 1,
                kind: FrameKind::Data,
                flags: FrameFlags::default(),
                stream_id: StreamId::new(1).unwrap(),
            },
            payload: payload(&[index as u8]),
        })
        .unwrap();
        wire.extend_from_slice(&flatten(&data));
    }
    wire.extend_from_slice(&flatten(&frame::encode(response_headers_frame(3, true)).unwrap()));
    peer.write_all(&wire).await.unwrap();

    let event = tokio::time::timeout(Duration::from_millis(250), second_recv.recv())
        .await
        .expect("a slow stream must not head-of-line block its HTTP/2 connection")
        .unwrap()
        .unwrap();
    assert!(matches!(event, ReceivedEvent::Headers { end_stream: true, .. }));
    connection.close();
}

#[tokio::test]
async fn excess_headers_fail_only_the_offending_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let first = connection.open_stream().await.unwrap();
    let second = connection.open_stream().await.unwrap();
    let (_first_send, mut first_recv) = first.split();
    let (_second_send, mut second_recv) = second.split();

    let mut wire = flatten(&frame::encode(Settings::default().frame(false)).unwrap());
    for _ in 0..(INBOUND_HEADER_ITEMS + 2) {
        wire.extend_from_slice(&flatten(
            &frame::encode(response_status_headers_frame(1, 103, false)).unwrap(),
        ));
    }
    wire.extend_from_slice(&flatten(&frame::encode(response_headers_frame(3, true)).unwrap()));
    peer.write_all(&wire).await.unwrap();

    let first_result = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match first_recv.recv().await {
                Err(error) => break error,
                Ok(Some(_)) => {}
                Ok(None) => panic!("header-flooded stream ended without an error"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(first_result, RecvStreamError::ResourceExhausted);
    let second_event = tokio::time::timeout(Duration::from_secs(2), second_recv.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(second_event, ReceivedEvent::Headers { end_stream: true, .. }));
    assert_eq!(connection.state.load(Ordering::Acquire), CONNECTION_OPEN);
    connection.close();
}

#[tokio::test]
async fn canceling_a_slow_stream_does_not_interrupt_connection_reads() {
    const DATA_FRAMES: usize = 40;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (mut send, _recv) = stream.split();
    assert!(send.send_headers(request_headers(), false).is_ok());

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let headers = frame::encode(response_headers_frame(1, false)).unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&headers));
    for index in 0..DATA_FRAMES {
        let data = frame::encode(Frame {
            header: FrameHeader {
                length: 1,
                kind: FrameKind::Data,
                flags: FrameFlags::default(),
                stream_id: StreamId::new(1).unwrap(),
            },
            payload: payload(&[index as u8]),
        })
        .unwrap();
        wire.extend_from_slice(&flatten(&data));
    }
    peer.write_all(&wire).await.unwrap();

    send.cancel_handle().cancel();

    let second = connection.open_stream().await.unwrap();
    let (mut second_send, mut second_recv) = second.split();
    assert_eq!(second_recv.id().as_u32(), 3);
    assert!(second_send.send_headers(request_headers(), false).is_ok());
    let response = frame::encode(response_headers_frame(3, true)).unwrap();
    peer.write_all(&flatten(&response)).await.unwrap();

    let event = tokio::time::timeout(Duration::from_secs(2), second_recv.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(event, ReceivedEvent::Headers { end_stream: true, .. }));
    assert_eq!(connection.state.load(Ordering::Acquire), CONNECTION_OPEN);
    connection.close();
}

#[tokio::test]
async fn socket_eof_broadcasts_connection_error_to_waiting_receiver() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (_send, mut recv) = stream.split();

    drop(peer);
    let result = tokio::time::timeout(Duration::from_secs(2), recv.recv()).await.unwrap();
    assert!(matches!(result, Err(RecvStreamError::ConnectionClosed)));
}

#[tokio::test]
async fn continuation_fragments_are_decoded_as_one_header_event() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (_send, mut recv) = stream.split();

    let mut headers = HeaderBlock::new();
    headers.pseudo.status = Some(200);
    headers.push(super::super::hpack::HeaderField {
        name: Bytes::from_static(b"content-type"),
        value: Bytes::from_static(b"application/grpc"),
        indexing: super::super::hpack::HeaderIndexing::WithoutIndexing,
    });
    let mut block = HpackEncoder::new(HpackConfig::default()).encode(&headers).unwrap();
    let first_payload = block.split_to(1);
    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let first = frame::encode(Frame {
        header: FrameHeader {
            length: first_payload.len() as u32,
            kind: FrameKind::Headers,
            flags: FrameFlags::new(FrameFlags::END_STREAM),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: first_payload,
    })
    .unwrap();
    let continuation = frame::encode(Frame {
        header: FrameHeader {
            length: block.len() as u32,
            kind: FrameKind::Continuation,
            flags: FrameFlags::new(FrameFlags::END_HEADERS),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: block,
    })
    .unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&first));
    wire.extend_from_slice(&flatten(&continuation));
    peer.write_all(&wire).await.unwrap();

    let event =
        tokio::time::timeout(Duration::from_secs(2), recv.recv()).await.unwrap().unwrap().unwrap();
    assert!(matches!(
        event,
        ReceivedEvent::Headers { headers, end_stream: true, trailers: false }
            if headers.pseudo.status == Some(200)
                && headers.fields().any(|field| field.name == "content-type")
    ));
    assert!(recv.recv().await.unwrap().is_none());
    connection.close();
}

#[tokio::test]
async fn interleaved_frame_during_continuation_fails_the_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let stream = connection.open_stream().await.unwrap();
    let (_send, mut recv) = stream.split();

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let headers = frame::encode(Frame {
        header: FrameHeader {
            length: 0,
            kind: FrameKind::Headers,
            flags: FrameFlags::default(),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: IoBuf::new(),
    })
    .unwrap();
    let data = frame::encode(Frame {
        header: FrameHeader {
            length: 0,
            kind: FrameKind::Data,
            flags: FrameFlags::new(FrameFlags::END_STREAM),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: IoBuf::new(),
    })
    .unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&headers));
    wire.extend_from_slice(&flatten(&data));
    peer.write_all(&wire).await.unwrap();

    let result = tokio::time::timeout(Duration::from_secs(2), recv.recv()).await.unwrap();
    assert!(matches!(result, Err(RecvStreamError::ProtocolError)));
}

#[tokio::test]
async fn reset_only_fails_its_target_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let first = connection.open_stream().await.unwrap();
    let second = connection.open_stream().await.unwrap();
    let (_first_send, mut first_recv) = first.split();
    let (_second_send, mut second_recv) = second.split();

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let reset = frame::encode(Frame {
        header: FrameHeader {
            length: 4,
            kind: FrameKind::RstStream,
            flags: FrameFlags::default(),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: payload(&8_u32.to_be_bytes()),
    })
    .unwrap();
    let second_headers = frame::encode(response_headers_frame(3, false)).unwrap();
    let second_data = frame::encode(Frame {
        header: FrameHeader {
            length: 2,
            kind: FrameKind::Data,
            flags: FrameFlags::new(FrameFlags::END_STREAM),
            stream_id: StreamId::new(3).unwrap(),
        },
        payload: payload(b"ok"),
    })
    .unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&reset));
    wire.extend_from_slice(&flatten(&second_headers));
    wire.extend_from_slice(&flatten(&second_data));
    peer.write_all(&wire).await.unwrap();

    let result = tokio::time::timeout(Duration::from_secs(2), first_recv.recv()).await.unwrap();
    assert!(matches!(result, Err(RecvStreamError::Reset(8))));
    assert!(matches!(second_recv.recv().await.unwrap().unwrap(), ReceivedEvent::Headers { .. }));
    let second_result = second_recv.recv().await.unwrap().unwrap();
    let ReceivedEvent::Data(second_result) = second_result else { panic!("expected DATA") };
    assert_eq!(flatten(&second_result.payload), b"ok");
    assert_eq!(connection.state.load(Ordering::Acquire), CONNECTION_OPEN);
    connection.close();
}

#[tokio::test]
async fn late_headers_for_failed_stream_do_not_fail_the_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let first = connection.open_stream().await.unwrap();
    let second = connection.open_stream().await.unwrap();
    let (_first_send, mut first_recv) = first.split();
    let (_second_send, mut second_recv) = second.split();

    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let reset = frame::encode(reset_frame(1)).unwrap();
    let late_headers = frame::encode(response_headers_frame(1, true)).unwrap();
    let second_headers = frame::encode(response_headers_frame(3, true)).unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&reset));
    wire.extend_from_slice(&flatten(&late_headers));
    wire.extend_from_slice(&flatten(&second_headers));
    peer.write_all(&wire).await.unwrap();

    let first_result =
        tokio::time::timeout(Duration::from_secs(2), first_recv.recv()).await.unwrap();
    assert!(matches!(first_result, Err(RecvStreamError::Reset(8))));
    let second_result =
        tokio::time::timeout(Duration::from_secs(2), second_recv.recv()).await.unwrap().unwrap();
    assert!(matches!(second_result, Some(ReceivedEvent::Headers { end_stream: true, .. })));
    assert_eq!(connection.state.load(Ordering::Acquire), CONNECTION_OPEN);
    connection.close();
}

#[tokio::test]
async fn fragmented_late_headers_for_failed_stream_keep_hpack_synchronized() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let connection = H2Connection::new(super::ConnectionRole::Client, socket);
    let first = connection.open_stream().await.unwrap();
    let second = connection.open_stream().await.unwrap();
    let (_first_send, mut first_recv) = first.split();
    let (_second_send, mut second_recv) = second.split();

    let mut headers = HeaderBlock::new();
    headers.pseudo.status = Some(200);
    let mut block = HpackEncoder::new(HpackConfig::default()).encode(&headers).unwrap();
    let first_byte = block.split_to(1);
    let late_headers = frame::encode(Frame {
        header: FrameHeader {
            length: first_byte.len() as u32,
            kind: FrameKind::Headers,
            flags: FrameFlags::new(FrameFlags::END_STREAM),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: first_byte,
    })
    .unwrap();
    let continuation = frame::encode(Frame {
        header: FrameHeader {
            length: block.len() as u32,
            kind: FrameKind::Continuation,
            flags: FrameFlags::new(FrameFlags::END_HEADERS),
            stream_id: StreamId::new(1).unwrap(),
        },
        payload: block,
    })
    .unwrap();
    let settings = frame::encode(Settings::default().frame(false)).unwrap();
    let reset = frame::encode(reset_frame(1)).unwrap();
    let second_headers = frame::encode(response_headers_frame(3, true)).unwrap();
    let mut wire = flatten(&settings);
    wire.extend_from_slice(&flatten(&reset));
    wire.extend_from_slice(&flatten(&late_headers));
    wire.extend_from_slice(&flatten(&continuation));
    wire.extend_from_slice(&flatten(&second_headers));
    peer.write_all(&wire).await.unwrap();

    let first_result =
        tokio::time::timeout(Duration::from_secs(2), first_recv.recv()).await.unwrap();
    assert!(matches!(first_result, Err(RecvStreamError::Reset(8))));
    let second_result =
        tokio::time::timeout(Duration::from_secs(2), second_recv.recv()).await.unwrap().unwrap();
    assert!(matches!(second_result, Some(ReceivedEvent::Headers { end_stream: true, .. })));
    assert_eq!(connection.state.load(Ordering::Acquire), CONNECTION_OPEN);
    connection.close();
}

#[tokio::test]
async fn grpc_streams_use_per_message_instead_of_cumulative_http_body_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let (_peer, _) = listener.accept().await.unwrap();
    let socket = TcpSocket::resource_pool()
        .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
        .unwrap();
    let mut encoder = HpackEncoder::new(HpackConfig::default());
    let mut wire = CLIENT_PREFACE.to_vec();
    wire.extend(flatten(&frame::encode(Settings::default().frame(false)).unwrap()));
    wire.extend(flatten(
        &frame::encode(request_headers_frame(&mut encoder, 1, Some(b"application/grpc+proto")))
            .unwrap(),
    ));
    for _ in 0..2 {
        wire.extend(flatten(
            &frame::encode(Frame {
                header: FrameHeader {
                    length: 4,
                    kind: FrameKind::Data,
                    flags: FrameFlags::default(),
                    stream_id: StreamId::new(1).unwrap(),
                },
                payload: payload(b"data"),
            })
            .unwrap(),
        ));
    }
    wire.extend(flatten(&frame::encode(request_headers_frame(&mut encoder, 3, None)).unwrap()));
    wire.extend(data_frames(3, 5));
    let (connection, reader) = H2Connection::new_server(
        socket,
        payload(&wire),
        H2ServerLimits {
            max_header_size: 32768,
            max_body_size: 4,
            max_concurrent_streams: None,
            http2: Http2Options::default(),
        },
    )
    .unwrap();
    tokio::spawn(reader.run());
    let accepted = [
        H2Connection::read_server_stream(&connection).await.unwrap(),
        H2Connection::read_server_stream(&connection).await.unwrap(),
    ];
    assert_eq!(accepted[1].stream.id().as_u32(), 3);
    assert_eq!(accepted[0].stream.shared().state.load(Ordering::Acquire) & STREAM_FAILED, 0);
    assert_ne!(accepted[1].stream.shared().state.load(Ordering::Acquire) & STREAM_FAILED, 0);
    connection.close();
}

#[tokio::test]
async fn cancel_packed_unary_writes_one_reset_and_releases_peer_quota() {
    tokio::time::timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        let socket = TcpSocket::resource_pool()
            .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
            .unwrap();
        let connection = H2Connection::new(ConnectionRole::Client, socket);
        peer.read_exact(&mut [0; CLIENT_HANDSHAKE_SIZE]).await.unwrap();

        let settings = Settings { max_concurrent_streams: Some(1), ..Settings::default() };
        peer.write_all(&flatten(&frame::encode(settings.frame(false)).unwrap())).await.unwrap();
        let ack = read_wire_frame(&mut peer).await;
        assert_eq!(ack.header.kind, FrameKind::Settings);
        assert!(ack.header.flags.contains(FrameFlags::ACK));

        let publish = || {
            let packed = PackedUnary::encode(&[0x83, 0x87, 0x84], 5, None, |wire| {
                wire.put_slice(&[0; 5]);
                Ok::<_, ()>(())
            })
            .unwrap()
            .unwrap();
            let (receiver, token) = UnaryReceiver::for_test_with_token();
            assert!(
                connection
                    .publish_open(PendingOpen::Unary(H2UnaryOpen {
                        request: H2UnaryRequest::Packed(packed),
                        receiver,
                    }))
                    .is_ok()
            );
            token
        };
        let first = publish();
        let _second = publish();
        connection.drive_published();
        let headers = read_wire_frame(&mut peer).await;
        let data = read_wire_frame(&mut peer).await;
        assert_eq!(headers.header.kind, FrameKind::Headers);
        assert_eq!(data.header.kind, FrameKind::Data);
        assert_eq!(headers.header.stream_id.as_u32(), 1);
        assert_eq!(data.header.stream_id, headers.header.stream_id);

        assert!(first.cancel());
        assert!(!first.cancel());
        let reset = read_wire_frame(&mut peer).await;
        assert_eq!(reset.header.kind, FrameKind::RstStream);
        assert_eq!(reset.header.stream_id, headers.header.stream_id);
        assert_eq!(flatten(&reset.payload), (ErrorCode::Cancel as u32).to_be_bytes());
        let next = read_wire_frame(&mut peer).await;
        assert_eq!(next.header.kind, FrameKind::Headers);
        assert_eq!(next.header.stream_id.as_u32(), 3);
        let next_data = read_wire_frame(&mut peer).await;
        assert_eq!(next_data.header.kind, FrameKind::Data);
        assert_eq!(next_data.header.stream_id, next.header.stream_id);
        peer.write_all(&flatten(&frame::encode(ping_frame([1; 8])).unwrap())).await.unwrap();
        let pong = read_wire_frame(&mut peer).await;
        assert_eq!(pong.header.kind, FrameKind::Ping);
        assert!(pong.header.flags.contains(FrameFlags::ACK));
        connection.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn producer_can_open_and_pack_streams_while_socket_is_owned() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        let socket = TcpSocket::resource_pool()
            .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
            .unwrap();
        let connection = H2Connection::new(ConnectionRole::Client, socket);
        peer.read_exact(&mut [0; CLIENT_HANDSHAKE_SIZE]).await.unwrap();

        // Hold a real batch outside the protocol owner, as if inside writev.
        const STREAMS: usize = 64;
        let mut core = window_update_core(ConnectionRole::Client);
        H2Connection::append_frame(&mut core, window_update_frame(0, 1)).unwrap();
        let first = connection.publish_batch(&mut core.batch, false).unwrap();
        for token in 0..STREAMS {
            let data = [token as u8; 25];
            let headers = [0x83, 0x87, 0x84];
            let request = if token % 2 == 0 {
                H2UnaryRequest::Packed(
                    PackedUnary::encode(&headers, data.len(), None, |wire| {
                        wire.put_slice(&data);
                        Ok::<_, ()>(())
                    })
                    .unwrap()
                    .unwrap(),
                )
            } else {
                H2UnaryRequest::Parts { headers: payload(&headers), body: payload(&data) }
            };
            assert!(
                connection
                    .publish_open(PendingOpen::Unary(H2UnaryOpen {
                        request,
                        receiver: UnaryReceiver::for_test(),
                    }))
                    .is_ok()
            );
        }
        connection.drive_published();
        {
            let queue = connection.socket_queue.lock().unwrap();
            assert_eq!(queue.pending.segments.len(), STREAMS);
            assert_eq!(queue.pending.bytes, STREAMS * (9 + 3 + 9 + 25));
            assert_eq!(queue.available(), WRITE_BYTES - first.bytes - queue.pending.bytes);
            for segment in &queue.pending.segments {
                assert!(segment.header.is_none());
                assert_eq!(segment.payload.chunks().count(), 1);
            }
        }
        connection.clone().write_batches(first);
        assert_eq!(read_wire_frame(&mut peer).await.header.kind, FrameKind::WindowUpdate);
        for token in 0..STREAMS {
            let headers = read_wire_frame(&mut peer).await;
            let data = read_wire_frame(&mut peer).await;
            assert_eq!(headers.header.kind, FrameKind::Headers);
            assert_eq!(headers.header.stream_id.as_u32(), 1 + 2 * token as u32);
            assert_eq!(data.header.stream_id, headers.header.stream_id);
            assert_eq!(data.header.kind, FrameKind::Data);
            assert!(data.header.flags.contains(FrameFlags::END_STREAM));
            assert_eq!(flatten(&data.payload), [token as u8; 25]);
        }
        assert_eq!(connection.socket_queue.lock().unwrap().available(), WRITE_BYTES);
        connection.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn prepared_unary_preserves_table_updates_and_flow_control() {
    tokio::time::timeout(Duration::from_secs(2), async {
        for window in [4, 6] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
            let (mut peer, _) = listener.accept().await.unwrap();
            let socket = TcpSocket::resource_pool()
                .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
                .unwrap();
            let connection = H2Connection::new(ConnectionRole::Client, socket);
            peer.read_exact(&mut [0; CLIENT_HANDSHAKE_SIZE]).await.unwrap();
            let settings = Settings {
                initial_window_size: window,
                header_table_size: 64,
                ..Settings::default()
            };
            peer.write_all(&flatten(&frame::encode(settings.frame(false)).unwrap())).await.unwrap();
            assert_eq!(read_wire_frame(&mut peer).await.header.kind, FrameKind::Settings);

            let (mut send, _recv) = connection.open_stream().await.unwrap().split();
            let trailers = &[0, 1, b'x', 1, b'y'];
            let packed = PackedUnary::encode(&[0x83, 0x87, 0x84], 6, Some(trailers), |wire| {
                wire.put_slice(b"abcdef");
                Ok::<_, ()>(())
            })
            .unwrap()
            .unwrap();
            send.send_direct(H2DirectSend::packed(packed)).unwrap();
            let headers = read_wire_frame(&mut peer).await;
            assert_eq!(headers.header.kind, FrameKind::Headers);
            assert_eq!(flatten(&headers.payload), [0x3f, 0x21, 0x83, 0x87, 0x84]);
            let first = read_wire_frame(&mut peer).await;
            assert_eq!(flatten(&first.payload), &b"abcdef"[..window as usize]);
            assert!(!first.header.flags.contains(FrameFlags::END_STREAM));
            if window == 4 {
                peer.write_all(&flatten(&frame::encode(window_update_frame(1, 2)).unwrap()))
                    .await
                    .unwrap();
                let last = read_wire_frame(&mut peer).await;
                assert_eq!(flatten(&last.payload), b"ef");
                assert!(!last.header.flags.contains(FrameFlags::END_STREAM));
            }
            let end = read_wire_frame(&mut peer).await;
            assert_eq!(end.header.kind, FrameKind::Headers);
            assert_eq!(flatten(&end.payload), trailers);
            assert!(end.header.flags.contains(FrameFlags::END_STREAM));
            connection.close();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn queued_encoded_trailers_follow_data_and_carry_table_update() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        let socket = TcpSocket::resource_pool()
            .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
            .unwrap();
        let connection = H2Connection::new(ConnectionRole::Client, socket);
        peer.read_exact(&mut [0; CLIENT_HANDSHAKE_SIZE]).await.unwrap();

        let mut settings = Settings { initial_window_size: 4, ..Settings::default() };
        peer.write_all(&flatten(&frame::encode(settings.frame(false)).unwrap())).await.unwrap();
        assert_eq!(read_wire_frame(&mut peer).await.header.kind, FrameKind::Settings);

        let (mut send, _recv) = connection.open_stream().await.unwrap().split();
        let block = payload(&[0x83, 0x87, 0x84]);
        assert!(send.send_headers(SendHeaders::Encoded { block, has_pseudo: true }, false).is_ok());
        assert!(send.send_data(payload(b"abcdef"), false).is_ok());
        let block = payload(&[0, 1, b'x', 1, b'y']);
        assert!(send.send_headers(SendHeaders::Encoded { block, has_pseudo: false }, true).is_ok());

        let headers = read_wire_frame(&mut peer).await;
        assert_eq!(headers.header.kind, FrameKind::Headers);
        assert_eq!(flatten(&headers.payload), [0x83, 0x87, 0x84]);
        let first = read_wire_frame(&mut peer).await;
        assert_eq!(first.header.kind, FrameKind::Data);
        assert_eq!(flatten(&first.payload), b"abcd");

        settings.header_table_size = 64;
        peer.write_all(&flatten(&frame::encode(settings.frame(false)).unwrap())).await.unwrap();
        assert_eq!(read_wire_frame(&mut peer).await.header.kind, FrameKind::Settings);
        peer.write_all(&flatten(&frame::encode(window_update_frame(1, 2)).unwrap())).await.unwrap();

        let last = read_wire_frame(&mut peer).await;
        assert_eq!(last.header.kind, FrameKind::Data);
        assert_eq!(flatten(&last.payload), b"ef");
        assert!(!last.header.flags.contains(FrameFlags::END_STREAM));
        let trailers = read_wire_frame(&mut peer).await;
        assert_eq!(trailers.header.kind, FrameKind::Headers);
        assert!(trailers.header.flags.contains(FrameFlags::END_STREAM));
        assert_eq!(flatten(&trailers.payload), [0x3f, 0x21, 0, 1, b'x', 1, b'y']);
        connection.close();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn backpressured_tcp_writer_resumes_without_another_submission() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        socket2::SockRef::from(&client).set_send_buffer_size(4096).unwrap();
        let socket = TcpSocket::resource_pool()
            .acquire_with_init(|| TcpSocket::new(TcpTransport::new(client)))
            .unwrap();
        let connection = H2Connection::new(ConnectionRole::Client, socket);
        peer.read_exact(&mut [0; CLIENT_HANDSHAKE_SIZE]).await.unwrap();
        let (mut send, _recv) = connection.open_stream().await.unwrap().split();
        let body = vec![42; WRITE_BYTES * 4];
        let mut updates = flatten(&frame::encode(Settings::default().frame(false)).unwrap());
        send.send_headers(request_headers(), false).unwrap_or_else(|_| panic!("headers"));
        assert_eq!(read_wire_frame(&mut peer).await.header.kind, FrameKind::Headers);
        for id in [0, 1] {
            updates.extend(flatten(
                &frame::encode(window_update_frame(id, body.len() as u32)).unwrap(),
            ));
        }
        peer.write_all(&updates).await.unwrap();
        assert_eq!(read_wire_frame(&mut peer).await.header.kind, FrameKind::Settings);
        send.send_data(payload(&body), true).unwrap_or_else(|_| panic!("data"));
        let mut received = Vec::new();
        loop {
            let frame = read_wire_frame(&mut peer).await;
            assert_eq!(frame.header.kind, FrameKind::Data);
            received.extend(flatten(&frame.payload));
            if frame.header.flags.contains(FrameFlags::END_STREAM) {
                break;
            }
        }
        assert_eq!(received, body);
        connection.close();
    })
    .await
    .unwrap();
}
