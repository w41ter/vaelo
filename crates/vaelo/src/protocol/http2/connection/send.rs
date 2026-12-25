// SPDX-License-Identifier: Apache-2.0

//! Ordered handoff between the HTTP/2 state machine and the socket.
//! A nonzero in_flight reserves the socket for one caller. The mutex protects
//! only the handoff, never the syscall or the protocol state.

use super::*;
use crate::transport::tcp::write_queue::{self, Buffers, SocketWriter};
pub(super) type SocketQueue = write_queue::WriteQueue<WriteBatch>;

#[derive(Default)]
pub(crate) struct WriteBatch {
    pub(super) bytes: usize,
    pub(super) segments: VecDeque<WriteSegment>,
}

impl WriteBatch {
    fn consume(
        &mut self,
        _timeline: Timeline,
        mut bytes: usize,
        _written_at: Option<std::time::Instant>,
    ) -> (usize, usize) {
        #[cfg(not(any(test, feature = "profile")))]
        if bytes == self.bytes {
            // A complete write has no partial frame cursor to update.
            self.segments.clear();
            self.bytes = 0;
            return (0, 0);
        }
        #[cfg(any(test, feature = "profile"))]
        let mut application = 0;
        #[cfg(any(test, feature = "profile"))]
        let mut control = 0;
        self.bytes -= bytes;
        while bytes != 0 {
            let segment =
                self.segments.front_mut().expect("HTTP/2 write batch and segment ledger diverged");
            let header = segment
                .header
                .as_ref()
                .map_or(0, |header| frame::FRAME_HEADER_LEN - usize::from(header.pos));
            let remaining = header + segment.payload.len();
            let consumed = bytes.min(remaining);
            bytes -= consumed;
            #[cfg(any(test, feature = "profile"))]
            match segment.class {
                WriteClass::Application => application += consumed,
                WriteClass::Control => control += consumed,
            }
            if consumed == remaining {
                #[cfg(feature = "profile")]
                if let (Some(stream), Some(at)) = (segment.terminal_stream, _written_at) {
                    _timeline.point_at(stream, "written", at);
                }
                self.segments.pop_front();
            } else {
                let head = consumed.min(header);
                if let Some(prefix) = &mut segment.header {
                    if head == header {
                        segment.header = None;
                    } else {
                        prefix.pos += head as u8;
                    }
                }
                segment.payload.consume(consumed - head);
            }
        }
        #[cfg(any(test, feature = "profile"))]
        let totals = (application, control);
        #[cfg(not(any(test, feature = "profile")))]
        let totals = (0, 0);
        totals
    }
}
impl Buffers for WriteBatch {
    fn bytes(&self) -> usize {
        self.bytes
    }
    fn append(&mut self, next: &mut Self) {
        if self.bytes == 0 {
            std::mem::swap(self, next);
        } else {
            self.bytes += std::mem::take(&mut next.bytes);
            self.segments.append(&mut next.segments);
        }
    }
}

impl H2Connection {
    pub(super) fn publish_batch(&self, batch: &mut WriteBatch, more: bool) -> Option<WriteBatch> {
        let mut queue = self.socket_queue.lock().unwrap();
        let first = queue.publish(batch);
        if more && !queue.wait_for_capacity() {
            self.mark_work();
        }
        first
    }

    pub(super) fn write_batches(self: Resource<Self>, batch: WriteBatch) {
        write_queue::write(self, batch, WRITE_BYTES);
    }
}

impl SocketWriter for Resource<H2Connection> {
    type Batch = WriteBatch;
    fn queue(&self) -> &Mutex<SocketQueue> {
        &self.socket_queue
    }
    fn socket(&self) -> &TcpSocket {
        &self.socket
    }
    fn runtime(&self) -> &tokio::runtime::Handle {
        &self.runtime
    }
    fn capacity_available(&self) {
        self.mark_work();
        self.defer_writer();
    }
    fn failed(&self, error: io::Error) {
        log::warn!("HTTP/2 write failed: socket={}, error={error}", self.socket.id().as_u64());
        self.close();
    }

    fn flush(&self, batch: &mut WriteBatch, budget: usize) -> io::Result<bool> {
        let timeline = self.timeline;
        let _time = timeline.scope(Step::WriteFlush);
        let mut written = 0;
        while batch.bytes != 0 && written < budget {
            let iov_time = timeline.scope(Step::WriteIovBuild);
            let mut slots = [const { MaybeUninit::<IoSlice<'_>>::uninit() }; WRITEV_SLICES];
            let mut count = 0;
            for segment in &batch.segments {
                if let Some(header) = &segment.header {
                    slots[count].write(IoSlice::new(&header.bytes[usize::from(header.pos)..]));
                    count += 1;
                    if count == slots.len() {
                        break;
                    }
                }
                if let Some(chunk) = segment.payload.single_chunk() {
                    slots[count].write(IoSlice::new(chunk));
                    count += 1;
                } else {
                    for chunk in segment.payload.chunks() {
                        slots[count].write(IoSlice::new(chunk));
                        count += 1;
                        if count == slots.len() {
                            break;
                        }
                    }
                }
                if count == slots.len() {
                    break;
                }
            }
            // SAFETY: exactly the first `count` slots are initialized, and their
            // segment storage remains borrowed until the syscall returns.
            let slices =
                unsafe { std::slice::from_raw_parts(slots.as_ptr().cast::<IoSlice<'_>>(), count) };
            if let Some(events) = profile::events() {
                events.record(ProfileEvent::H2WriteIovCount, count as u64);
                events.record(
                    ProfileEvent::H2WriteAttemptBytes,
                    slices[..count].iter().map(|slice| slice.len() as u64).sum(),
                );
            }
            drop(iov_time);
            let syscall_time = timeline.scope(Step::WriteSyscall);
            let result = self.socket.transport().try_write_vectored(&slices[..count]);
            let written_at = timeline.now();
            drop(syscall_time);
            match result {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(count) => {
                    let consume_time = timeline.scope(Step::WriteConsume);
                    let (application, control) = batch.consume(timeline, count, written_at);
                    drop(consume_time);
                    written += count;
                    if let Some(events) = profile::events() {
                        events.record(ProfileEvent::H2WriteOk, 1);
                        events.record(ProfileEvent::H2WriteOkBytes, count as u64);
                        events.record(
                            match self.role {
                                ConnectionRole::Client => ProfileEvent::H2ClientWriteOk,
                                ConnectionRole::Server => ProfileEvent::H2ServerWriteOk,
                            },
                            1,
                        );
                        if application != 0 {
                            events.record(ProfileEvent::H2AppWriteBytes, application as u64);
                        }
                        if control != 0 {
                            events.record(ProfileEvent::H2ControlWriteBytes, control as u64);
                        }
                        events.record(
                            match (application != 0, control != 0) {
                                (true, false) => ProfileEvent::H2AppOnlyWrite,
                                (false, true) => ProfileEvent::H2ControlOnlyWrite,
                                (true, true) => ProfileEvent::H2MixedWrite,
                                (false, false) => {
                                    unreachable!("positive write consumed no segment")
                                }
                            },
                            1,
                        );
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if let Some(events) = profile::events() {
                        events.record(ProfileEvent::H2WriteWouldBlock, 1);
                    }
                    return Ok(false);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segment(header: u8, size: usize) -> WriteSegment {
        let mut body = IoBufBuilder::new();
        body.put_bytes(header + 1, size);
        WriteSegment {
            header: Some(WriteHeader { bytes: [header; 9], pos: 0 }),
            payload: body.finish(),
            _retired_stream: None,
            class: WriteClass::Application,
            #[cfg(feature = "profile")]
            terminal_stream: None,
        }
    }

    #[test]
    fn partial_frame_precedes_concurrent_publication_and_releases_budget_once() {
        for consumed in [0, 3, 9, 11] {
            let mut queue = SocketQueue::new(WRITE_BYTES);
            queue.pending.segments.push_back(segment(1, 4));
            queue.pending.bytes = 13;
            let mut first = queue.take();
            queue.pending.segments.push_back(segment(3, WRITE_BYTES - 13 - 9));
            queue.pending.bytes = WRITE_BYTES - 13;
            assert!(queue.wait_for_capacity());
            assert_eq!(queue.available(), 0);
            assert_eq!(first.consume(Timeline::client(), consumed, None), (consumed, 0));
            assert_eq!(queue.finish(&mut first), consumed > 0);
            assert_eq!(queue.available(), consumed);

            let mut resumed = queue.take();
            let head = &resumed.segments[0];
            assert_eq!(
                head.header.as_ref().map_or(9, |header| usize::from(header.pos)),
                consumed.min(9)
            );
            assert_eq!(head.payload.len(), 4 - consumed.saturating_sub(9));
            assert_eq!(resumed.segments[1].header.as_ref().unwrap().bytes[0], 3);
            resumed.consume(Timeline::client(), resumed.bytes, None);
            assert_eq!(queue.finish(&mut resumed), consumed == 0);
            assert_eq!(queue.available(), WRITE_BYTES);
        }
    }
}
