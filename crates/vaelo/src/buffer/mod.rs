// SPDX-License-Identifier: Apache-2.0

//! Network-oriented buffers and their allocation policy.

mod iobuf;

pub(crate) use iobuf::UnpublishedIoBuf;
pub use iobuf::{IoBuf, IoBufBuilder, IoBufChunks, IoBufCursor, IoBufMut};
