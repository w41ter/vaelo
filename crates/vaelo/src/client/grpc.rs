// SPDX-License-Identifier: Apache-2.0

use super::{Channel, ConnectionMode, ConnectionTag, Request as RequestEnvelope};
use crate::protocol::grpc::client::{
    GrpcClientRecvStream, GrpcClientSendStream, prepare_unary, submit_streaming, submit_unary,
};
use crate::runtime::TimeScheduler;
use crate::runtime::profile::h2::{Step, Timeline};
use crate::runtime::profile::{self, ProfileStage};
use crate::transport::inflight::{CallContext, CallToken};
use crate::{Encode, IoBuf, MethodDescriptor, StaticResource, Status, StatusCode};

const TIMELINE: Timeline = Timeline::client();

pub(crate) fn start_owned<RequestMessage>(
    channel: &Channel,
    method: &'static MethodDescriptor,
    request: RequestEnvelope<RequestMessage>,
    connection_tag: Option<ConnectionTag>,
) -> Result<CallToken, Status>
where
    RequestMessage: Encode,
{
    if channel.wire_protocol() != crate::Protocol::Grpc {
        return Err(Status::new(StatusCode::InvalidArgument, "channel protocol is not gRPC"));
    }
    let endpoint = channel.pick_endpoint()?;
    let sample = profile::Sample::next();
    let (message, mut options, attachment) = request.into_wire_parts();
    if options.request_id.is_some() || options.log_id.is_some() || !attachment.is_empty() {
        return Err(Status::new(
            StatusCode::InvalidArgument,
            "bRPC request options cannot be used on a gRPC channel",
        ));
    }
    options.sample = sample;
    let config = channel.options().grpc_options;
    let key = channel.connection_key_with_tag(endpoint, connection_tag);
    let send = prepare_unary(key.remote, method, &options, &message, config)?;
    let short_connection = channel.options().connection_mode == ConnectionMode::Short;
    let alloc_time = TIMELINE.scope(Step::WriteContextAlloc);
    let alloc_start = sample.start();
    let context = CallContext::resource_pool()
        .acquire_with_init(|| CallContext::new(options.deadline, sample))
        .map_err(|_| Status::new(StatusCode::ResourceExhausted, "call resources exhausted"))?;
    sample.record_elapsed(ProfileStage::ClientCallContextAlloc, alloc_start);
    drop(alloc_time);
    let token = CallToken::new(context.clone());
    let deadline_context = options.deadline.map(|_| context.clone());
    submit_unary(key, short_connection, send, config, channel.options().http2_options, context)?;
    if let Some(context) = deadline_context {
        TimeScheduler::register(context);
    }
    Ok(token)
}

pub(crate) fn start_streaming_owned(
    channel: &Channel,
    method: &'static MethodDescriptor,
    request: RequestEnvelope<()>,
    connection_tag: Option<ConnectionTag>,
    initial_payload: Option<IoBuf>,
) -> Result<(Option<GrpcClientSendStream>, GrpcClientRecvStream), Status> {
    if channel.wire_protocol() != crate::Protocol::Grpc {
        return Err(Status::new(StatusCode::InvalidArgument, "streaming RPC requires gRPC"));
    }
    let endpoint = channel.pick_endpoint()?;
    let sample = profile::Sample::next();
    let (_, mut options, attachment) = request.into_wire_parts();
    if options.request_id.is_some() || options.log_id.is_some() || !attachment.is_empty() {
        return Err(Status::new(
            StatusCode::InvalidArgument,
            "bRPC request options cannot be used on a gRPC channel",
        ));
    }
    options.sample = sample;
    let context = CallContext::resource_pool()
        .acquire_with_init(|| CallContext::new(options.deadline, sample))
        .map_err(|_| Status::new(StatusCode::ResourceExhausted, "call resources exhausted"))?;
    let key = channel.connection_key_with_tag(endpoint, connection_tag);
    let short_connection = channel.options().connection_mode == ConnectionMode::Short;
    let streams = submit_streaming(
        key,
        short_connection,
        method,
        options,
        channel.options().grpc_options,
        channel.options().http2_options,
        context.clone(),
        initial_payload,
    )?;
    TimeScheduler::register(context);
    Ok(streams)
}
