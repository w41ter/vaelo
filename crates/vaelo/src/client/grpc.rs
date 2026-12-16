// SPDX-License-Identifier: Apache-2.0

use super::{Channel, ConnectionMode, ConnectionTag, Request as RequestEnvelope};
use crate::protocol::grpc::client::{
    GrpcClientRecvStream, GrpcClientSendStream, submit_streaming, submit_unary,
};
use crate::runtime::TimeScheduler;
use crate::runtime::profile::h2::{Step, Timeline};
use crate::runtime::profile::{self, ProfileStage};
use crate::transport::inflight::{CallContext, CallToken};
use crate::{Encode, IoBuf, IoBufBuilder, MethodDescriptor, StaticResource, Status, StatusCode};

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
    let payload = {
        let _time = TIMELINE.scope(Step::WriteProtobufEncode);
        encode_request(
            &message,
            channel.options().grpc_options.encoding_message_size_limit(),
            sample,
        )?
    };
    options.sample = sample;
    let config = channel.options().grpc_options;
    let key = channel.connection_key_with_tag(endpoint, connection_tag);
    let short_connection = channel.options().connection_mode == ConnectionMode::Short;
    let alloc_time = TIMELINE.scope(Step::WriteContextAlloc);
    let alloc_start = sample.start();
    let context = CallContext::resource_pool()
        .acquire_with_init(|| CallContext::new(options.deadline, sample))
        .map_err(|_| Status::new(StatusCode::ResourceExhausted, "call resources exhausted"))?;
    sample.record_elapsed(ProfileStage::ClientCallContextAlloc, alloc_start);
    drop(alloc_time);
    let token = CallToken::new(context.clone());
    submit_unary(key, short_connection, method, options, payload, config, context.clone())?;
    TimeScheduler::register(context.clone());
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
        context.clone(),
        initial_payload,
    )?;
    TimeScheduler::register(context);
    Ok(streams)
}

fn encode_request<RequestMessage: Encode>(
    request: &RequestMessage,
    max_size: usize,
    sample: profile::Sample,
) -> Result<IoBuf, Status> {
    let stage_start = sample.start();
    let mut builder = IoBufBuilder::new();
    crate::protocol::grpc::framing::encode_prefix(
        &mut builder,
        request.encoded_len(),
        max_size,
        crate::protocol::grpc::framing::MessageDirection::Request,
    )?;
    request.encode_to(&mut builder)?;
    let payload = builder.finish();
    sample.record_elapsed(ProfileStage::ClientPayloadEncode, stage_start);
    Ok(payload)
}
