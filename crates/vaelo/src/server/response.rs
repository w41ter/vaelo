// SPDX-License-Identifier: Apache-2.0

use std::pin::Pin;

use tokio_stream::Stream;

use crate::{IoBuf, MetadataMap, Status};

pub type BoxResponseStream = Pin<Box<dyn Stream<Item = Result<IoBuf, Status>> + Send + 'static>>;

pub enum ServerResponseBody {
    Unary(IoBuf),
    /// A unary protobuf response already encoded with its gRPC message prefix.
    GrpcUnary(IoBuf),
    Stream(Vec<IoBuf>),
    Incremental(BoxResponseStream),
}

impl ServerResponseBody {
    pub fn unary(payload: IoBuf) -> Self {
        Self::Unary(payload)
    }

    pub fn stream(messages: Vec<IoBuf>) -> Self {
        Self::Stream(messages)
    }

    pub fn into_unary(self) -> IoBuf {
        match self {
            Self::Unary(payload) => payload,
            Self::GrpcUnary(mut payload) => {
                payload.consume(5);
                payload
            }
            Self::Stream(mut messages) => messages.pop().unwrap_or_else(IoBuf::new),
            Self::Incremental(_) => IoBuf::new(),
        }
    }
}

pub struct ServerResponse {
    pub body: ServerResponseBody,
    pub attachment: IoBuf,
    pub status: Option<Status>,
    pub metadata: MetadataMap,
    pub trailing_metadata: MetadataMap,
}

impl ServerResponse {
    pub fn success(payload: IoBuf) -> Self {
        Self::success_body(ServerResponseBody::unary(payload))
    }

    pub fn streaming(messages: Vec<IoBuf>) -> Self {
        Self::success_body(ServerResponseBody::stream(messages))
    }

    pub(crate) fn incremental(stream: BoxResponseStream) -> Self {
        Self::success_body(ServerResponseBody::Incremental(stream))
    }

    pub(crate) fn success_body(body: ServerResponseBody) -> Self {
        Self {
            body,
            attachment: IoBuf::new(),
            status: None,
            metadata: MetadataMap::new(),
            trailing_metadata: MetadataMap::new(),
        }
    }

    pub(super) fn with_metadata(
        mut self,
        attachment: IoBuf,
        metadata: MetadataMap,
        trailers: MetadataMap,
    ) -> Self {
        self.attachment = attachment;
        self.metadata = metadata;
        self.trailing_metadata = trailers;
        self
    }

    pub fn failed(status: Status) -> Self {
        Self { status: Some(status), ..Self::success(IoBuf::new()) }
    }
}
