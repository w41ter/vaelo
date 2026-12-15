// SPDX-License-Identifier: Apache-2.0

//! Ordered byte submission for protocols that assign wire order under a
//! separate lock. Publish under the protocol lock, write only after release.

use std::io;
use std::sync::Mutex;

use super::TcpSocket;

pub(crate) trait Buffers: Default + Send + 'static {
    fn bytes(&self) -> usize;
    fn append(&mut self, next: &mut Self);
}

pub(crate) trait SocketWriter: Send + Sized + 'static {
    type Batch: Buffers;
    fn queue(&self) -> &Mutex<WriteQueue<Self::Batch>>;
    fn socket(&self) -> &TcpSocket;
    fn runtime(&self) -> &tokio::runtime::Handle;
    fn flush(&self, batch: &mut Self::Batch, budget: usize) -> io::Result<bool>;
    fn capacity_available(&self);
    fn failed(&self, error: io::Error);
}

pub(crate) struct WriteQueue<B> {
    pub(crate) pending: B,
    limit: usize,
    in_flight: usize,
    resume: bool,
    closed: bool,
}

impl<B: Buffers> WriteQueue<B> {
    pub(crate) fn new(limit: usize) -> Self {
        Self { pending: B::default(), limit, in_flight: 0, resume: false, closed: false }
    }

    pub(crate) fn available(&self) -> usize {
        self.limit.saturating_sub(self.in_flight + self.pending.bytes())
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
        self.pending = B::default();
    }

    // If capacity changed since the producer checked it, retry immediately.
    pub(crate) fn wait_for_capacity(&mut self) -> bool {
        self.resume = self.available() == 0;
        self.resume
    }

    pub(crate) fn publish(&mut self, batch: &mut B) -> Option<B> {
        if self.closed {
            return None;
        }
        if batch.bytes() != 0 {
            self.pending.append(batch);
        }
        if self.in_flight != 0 || self.pending.bytes() == 0 {
            return None;
        }
        Some(self.take())
    }

    pub(crate) fn take(&mut self) -> B {
        debug_assert!(self.in_flight == 0 && self.pending.bytes() != 0);
        self.in_flight = self.pending.bytes();
        std::mem::take(&mut self.pending)
    }

    // A partial prefix was written. Keep the suffix ahead of newer buffers.
    pub(crate) fn finish(&mut self, batch: &mut B) -> bool {
        debug_assert!(self.in_flight >= batch.bytes());
        self.in_flight = 0;
        if batch.bytes() != 0 {
            batch.append(&mut self.pending);
            std::mem::swap(batch, &mut self.pending);
        }
        self.available() != 0 && std::mem::take(&mut self.resume)
    }
}

/// Exactly one owner, including while suspended on writable readiness.
/// No protocol callback or syscall runs with the queue mutex held.
pub(crate) fn write<W: SocketWriter>(owner: W, mut batch: W::Batch, mut budget: usize) {
    loop {
        let before = batch.bytes();
        let blocked = match owner.flush(&mut batch, budget) {
            Ok(ready) => !ready,
            Err(error) => {
                owner.failed(error);
                return;
            }
        };
        budget = budget.saturating_sub(before - batch.bytes());
        let mut queue = owner.queue().lock().unwrap();
        if queue.closed {
            return;
        }
        let resume = queue.finish(&mut batch);
        let pending = queue.pending.bytes() != 0;
        if pending {
            std::mem::swap(&mut batch, &mut queue.pending);
            queue.in_flight = batch.bytes();
        } else {
            queue.pending = batch;
            drop(queue);
            if resume {
                owner.capacity_available();
            }
            return;
        }
        let limit = queue.limit;
        drop(queue);
        if resume {
            owner.capacity_available();
        }
        if blocked || budget == 0 {
            let runtime = owner.runtime().clone();
            runtime.spawn(async move {
                if blocked && let Err(error) = owner.socket().transport().writable().await {
                    owner.failed(error);
                    return;
                }
                write(owner, batch, limit);
            });
            return;
        }
    }
}
