// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use super::{BrpcFrame, BrpcProtocol};
use crate::error::{Error, Result};
use crate::protocol::ResponseEncodeContext;
use crate::runtime::profile::{self, ProfileStage};
use crate::server::ServerSessionContext;
use crate::transport::tcp::{TcpConnection, WriteOptions};
use crate::{IoBuf, Resource, StaticResource};

pub(super) fn new_session(
    connection: Resource<TcpConnection>,
    protocol: &'static BrpcProtocol,
    context: ServerSessionContext,
) -> Result<Resource<ServerSession>> {
    ServerSession::resource_pool()
        .acquire_with_init(|| ServerSession { connection, protocol, services: context.services })
        .map_err(|_| Error::ResourceExhausted)
}

/// bRPC server session for one accepted TCP connection.
///
/// bRPC does not require response FIFO ordering. Each request carries a
/// correlation id and each response echoes that id, so handler tasks may finish
/// and write responses out of order.
///
/// The session owns protocol parsing and service dispatch only. It does not own
/// TCP lifecycle, write queueing, or transport buffers beyond the active read
/// continuation.
#[derive(vaelo_derive::StaticResource)]
pub(crate) struct ServerSession {
    connection: Resource<TcpConnection>,
    protocol: &'static BrpcProtocol,
    services: crate::ServiceRegistry,
}

impl ServerSession {
    /// Starts or resumes the bRPC reader.
    ///
    /// `input` contains bytes already read during protocol probing or by a
    /// previous reader task. At any time exactly one task owns this buffer;
    /// ownership is moved to the next reader before the current task invokes
    /// user service code.
    pub(crate) fn handle_read_event(self: Resource<Self>, input: IoBuf) {
        tokio::spawn(Self::read_next_request(self, input));
    }

    /// Drains buffered bRPC requests and resumes socket reads.
    ///
    /// Buffered requests are dispatched to independent handler tasks while this
    /// reader continues parsing. At a read boundary it publishes a successor
    /// reader before handling the final request locally.
    async fn read_next_request(self: Resource<Self>, mut input: IoBuf) {
        loop {
            let decode_start = profile::start_enabled();
            match self.protocol.cut_frame(&mut input) {
                Ok(Some(frame)) => {
                    let received = Instant::now();
                    let sample = profile::Sample::next();
                    let cut_time = decode_start
                        .filter(|_| sample.is_sampled())
                        .map(|start| received.duration_since(start));
                    if !input.is_empty() {
                        tokio::spawn(
                            self.clone().handle_request(frame, received, sample, cut_time),
                        );
                        continue;
                    }
                    Self::handle_read_event(self.clone(), input);
                    self.handle_request(frame, received, sample, cut_time).await;
                    return;
                }
                Ok(None) => match self.connection.read_more(&mut input).await {
                    Ok(0) => {
                        log::debug!(
                            "server peer closed connection: remote={}",
                            self.connection.remote_addr()
                        );
                        self.connection.close();
                        return;
                    }
                    Err(_) => {
                        // read_more logs the underlying I/O error.
                        self.connection.close();
                        return;
                    }
                    Ok(_) => {}
                },
                Err(error) => {
                    log::warn!(
                        "bRPC request decode failed: remote={}, error={error}",
                        self.connection.remote_addr()
                    );
                    self.connection.close();
                    return;
                }
            }
        }
    }

    /// Invokes the registered service method and writes one bRPC response.
    ///
    /// The payload and attachment stay opaque at the bRPC layer. Typed protobuf
    /// decoding belongs to the registered service implementation, while this
    /// method only wraps the returned payload into a bRPC response frame.
    async fn handle_request(
        self: Resource<Self>,
        frame: BrpcFrame,
        received: Instant,
        sample: profile::Sample,
        cut_time: Option<Duration>,
    ) {
        let decode_start = sample.start();
        let request = match frame.decode_request(received) {
            Ok(request) => request,
            Err(error) => {
                log::warn!(
                    "bRPC request metadata decode failed: remote={}, error={error}",
                    self.connection.remote_addr()
                );
                self.connection.close();
                return;
            }
        };
        if let (Some(cut), Some(start)) = (cut_time, decode_start) {
            // Exclude time spent waiting in the scheduler.
            sample.record(ProfileStage::ServerFrameDecode, cut + start.elapsed());
        }
        let correlation_id = request.correlation_id;
        let remote_addr = *self.connection.remote_addr();
        let dispatch_start = sample.start();
        let call = self.services.start(remote_addr, request);
        sample.record_elapsed(ProfileStage::ServerServiceDispatch, dispatch_start);
        let finish_start = sample.start();
        let response = call.finish().await;
        sample.record_elapsed(ProfileStage::ServerServiceFinish, finish_start);
        let encode_ctx = ResponseEncodeContext { correlation_id, status: response.status.as_ref() };
        let encode_start = sample.start();
        let frame = match self.protocol.encode_response(
            encode_ctx,
            response.body.into_unary(),
            response.attachment,
        ) {
            Ok(frame) => frame,
            Err(error) => {
                log::error!(
                    "bRPC response encode failed: remote={}, correlation_id={correlation_id}, error={error}",
                    self.connection.remote_addr()
                );
                self.connection.close();
                return;
            }
        };
        sample.record_elapsed(ProfileStage::ServerFrameEncode, encode_start);

        let submit_start = sample.start();
        if let Err(error) = TcpConnection::submit_write(
            self.connection.clone(),
            frame,
            WriteOptions::server().sample(sample),
        ) {
            log::error!(
                "bRPC response submission failed: remote={}, correlation_id={correlation_id}, error={error}",
                self.connection.remote_addr()
            );
            self.connection.close();
        }
        sample.record_elapsed(ProfileStage::ServerSubmitWrite, submit_start);
    }
}
