// SPDX-License-Identifier: Apache-2.0

use super::{Channel, ConnectionMode, ConnectionTag, Request as RequestEnvelope};
use crate::protocol::grpc::client::{
    GrpcClientRecvStream, GrpcClientSendStream, GrpcTarget, prepare_unary, submit_streaming,
    submit_unary,
};
use crate::request_options::RequestOptions;
use crate::runtime::TimeScheduler;
use crate::runtime::profile::h2::{Step, Timeline};
use crate::runtime::profile::{self, ProfileStage};
use crate::transport::inflight::{CallContext, CallToken};
use crate::{Encode, IoBuf, MethodDescriptor, Resource, StaticResource, Status, StatusCode};

const TIMELINE: Timeline = Timeline::client();

fn prepare<T>(
    channel: &Channel,
    request: RequestEnvelope<T>,
    tag: Option<ConnectionTag>,
) -> Result<(GrpcTarget, T, RequestOptions), Status> {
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
    let target = GrpcTarget {
        key: channel.connection_key_with_tag(endpoint, tag),
        short_connection: channel.options().connection_mode == ConnectionMode::Short,
        config: channel.options().grpc_options,
        http2_options: channel.options().http2_options,
    };
    Ok((target, message, options))
}

fn allocate_context(options: &RequestOptions) -> Result<Resource<CallContext>, Status> {
    CallContext::resource_pool()
        .acquire_with_init(|| CallContext::new(options.deadline, options.sample))
        .map_err(|_| Status::new(StatusCode::ResourceExhausted, "call resources exhausted"))
}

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
    let (target, message, options) = prepare(channel, request, connection_tag)?;
    let send = prepare_unary(target.key.remote, method, &options, &message, target.config)?;
    let sample = options.sample;
    let alloc_time = TIMELINE.scope(Step::WriteContextAlloc);
    let alloc_start = sample.start();
    let context = allocate_context(&options)?;
    sample.record_elapsed(ProfileStage::ClientCallContextAlloc, alloc_start);
    drop(alloc_time);
    let token = CallToken::new(context.clone());
    let deadline_context = options.deadline.map(|_| context.clone());
    submit_unary(target, send, context)?;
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
    let (target, (), options) = prepare(channel, request, connection_tag)?;
    let context = allocate_context(&options)?;
    let streams = submit_streaming(target, method, options, context.clone(), initial_payload)?;
    TimeScheduler::register(context);
    Ok(streams)
}
