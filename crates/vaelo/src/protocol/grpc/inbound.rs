// SPDX-License-Identifier: Apache-2.0

//! Receive buffering shared by streaming requests and responses.

use std::collections::VecDeque;

use super::framing::{MessageDirection, MessageStreamDecoder};
use crate::protocol::http2::connection::{FlowCredit, ReceivedData};
use crate::{IoBuf, Status};

/// Drain complete messages before reading the next DATA event. This bounds
/// the queue to one event and lets all its messages share a single credit.
pub(super) struct InboundMessages {
    decoder: MessageStreamDecoder,
    ready: VecDeque<IoBuf>,
    credit: Option<FlowCredit>,
}

impl InboundMessages {
    pub(super) fn new(limit: usize, direction: MessageDirection) -> Self {
        Self {
            decoder: MessageStreamDecoder::new(limit, direction),
            ready: VecDeque::new(),
            credit: None,
        }
    }

    pub(super) fn push(&mut self, data: ReceivedData) -> Result<(), Status> {
        debug_assert!(self.ready.is_empty());
        let (payload, end_stream, credit) = data.into_parts_with_credit();
        self.decoder.push_each(payload, end_stream, |message| {
            self.ready.push_back(message);
            Ok(())
        })?;
        // Only complete messages apply backpressure. The decoder bounds partial
        // bytes by the message limit. Holding credit for them would stall a
        // message larger than the H2 window before its last fragment arrived.
        if !self.ready.is_empty() {
            self.credit = credit;
        }
        Ok(())
    }

    pub(super) fn pop(&mut self) -> Option<IoBuf> {
        let message = self.ready.pop_front()?;
        if self.ready.is_empty() {
            self.credit = None;
        }
        Some(message)
    }

    pub(super) fn finish(&self) -> Result<(), Status> {
        self.decoder.finish()
    }
}
