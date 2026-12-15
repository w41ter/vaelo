// SPDX-License-Identifier: Apache-2.0

//! Ordered handoff between the HTTP/2 state machine and the socket.
//! A nonzero in_flight reserves the socket for one caller. The mutex protects
//! only the handoff, never the syscall or the protocol state.

use super::*;

#[derive(Default)]
pub(super) struct WriteBatch {
    pub(super) bytes: usize,
    pub(super) segments: VecDeque<WriteSegment>,
}

impl WriteBatch {
    fn consume(
        &mut self,
        server: bool,
        mut bytes: usize,
        written_at: Option<std::time::Instant>,
    ) -> (usize, usize) {
        let mut application = 0;
        let mut control = 0;
        while bytes != 0 {
            let segment =
                self.segments.front_mut().expect("HTTP/2 write batch and segment ledger diverged");
            let head = bytes.min((segment.header_len - segment.header_pos) as usize);
            segment.header_pos += head as u8;
            bytes -= head;
            let body = bytes.min(segment.payload.len());
            segment.payload.consume(body);
            bytes -= body;
            let consumed = head + body;
            self.bytes -= consumed;
            match segment.class {
                WriteClass::Application => application += consumed,
                WriteClass::Control => control += consumed,
            }
            if segment.header_pos == segment.header_len && segment.payload.is_empty() {
                if let (Some(stream), Some(at)) = (segment.terminal_stream, written_at) {
                    timing::point_at(server, stream, "written", at);
                }
                self.segments.pop_front();
            }
        }
        (application, control)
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

#[derive(Default)]
pub(super) struct SocketQueue {
    pub(super) pending: WriteBatch,
    in_flight: usize,
    resume_protocol: bool,
}

impl SocketQueue {
    pub(super) fn available(&self) -> usize {
        WRITE_BYTES.saturating_sub(self.in_flight + self.pending.bytes)
    }

    // Restore any unsent suffix ahead of concurrently published frames.
    // Return true exactly once when a deferred protocol turn can resume.
    fn finish(&mut self, batch: &mut WriteBatch) -> bool {
        debug_assert!(self.in_flight >= batch.bytes);
        self.in_flight = 0;
        if batch.bytes != 0 {
            batch.append(&mut self.pending);
            std::mem::swap(batch, &mut self.pending);
        }
        self.available() != 0 && std::mem::take(&mut self.resume_protocol)
    }

    fn take(&mut self) -> WriteBatch {
        debug_assert!(self.in_flight == 0 && self.pending.bytes != 0);
        self.in_flight = self.pending.bytes;
        std::mem::take(&mut self.pending)
    }
}

impl H2Connection {
    // Called before releasing the protocol owner, so even racing producers
    // cannot overtake an earlier batch.
    pub(super) fn publish_batch(&self, batch: &mut WriteBatch, more: bool) -> Option<WriteBatch> {
        let mut queue = self.socket_queue.lock().unwrap();
        if batch.bytes != 0 {
            queue.pending.append(batch);
        }
        if more {
            if queue.available() == 0 {
                queue.resume_protocol = true;
            } else {
                self.mark_work();
            }
        }
        if queue.in_flight != 0
            || queue.pending.bytes == 0
            || self.write_waiting.load(Ordering::Acquire)
        {
            return None;
        }
        self.socket_busy.store(true, Ordering::Relaxed);
        Some(queue.take())
    }

    pub(super) fn write_batches(&self, mut batch: WriteBatch) {
        let mut budget = WRITE_BYTES;
        loop {
            let before = batch.bytes;
            let blocked = match self.flush(&mut batch, budget) {
                Ok(ready) => !ready,
                Err(error) => {
                    log::warn!(
                        "HTTP/2 write failed: socket={}, error={error}",
                        self.socket.id().as_u64()
                    );
                    self.state.store(CONNECTION_CLOSED, Ordering::Release);
                    self.shutdown_socket();
                    self.notify_driver();
                    false
                }
            };
            budget = budget.saturating_sub(before - batch.bytes);
            let mut queue = self.socket_queue.lock().unwrap();
            if self.state.load(Ordering::Acquire) == CONNECTION_CLOSED {
                queue.in_flight = 0;
                queue.pending = WriteBatch::default();
                self.socket_busy.store(false, Ordering::Relaxed);
                return;
            }
            if queue.finish(&mut batch) {
                self.notify_driver();
            }
            if blocked || budget == 0 || queue.pending.bytes == 0 {
                self.socket_busy.store(false, Ordering::Relaxed);
                if blocked {
                    self.write_waiting.store(true, Ordering::Release);
                    self.wake_driver();
                } else if queue.pending.bytes != 0 {
                    self.notify_driver();
                } else {
                    queue.pending = batch;
                }
                return;
            }
            std::mem::swap(&mut batch, &mut queue.pending);
            queue.in_flight = batch.bytes;
        }
    }

    fn flush(&self, batch: &mut WriteBatch, budget: usize) -> io::Result<bool> {
        let server = self.role == ConnectionRole::Server;
        let _time = Scope::new(server, Step::WriteFlush);
        let mut written = 0;
        while batch.bytes != 0 && written < budget {
            let iov_time = Scope::new(server, Step::WriteIovBuild);
            let mut slots = [const { MaybeUninit::<IoSlice<'_>>::uninit() }; WRITEV_SLICES];
            let mut count = 0;
            for segment in &batch.segments {
                if segment.header_pos != segment.header_len {
                    slots[count].write(IoSlice::new(
                        &segment.header[segment.header_pos as usize..segment.header_len as usize],
                    ));
                    count += 1;
                    if count == slots.len() {
                        break;
                    }
                }
                for chunk in segment.payload.chunks() {
                    slots[count].write(IoSlice::new(chunk));
                    count += 1;
                    if count == slots.len() {
                        break;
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
            if profile::enabled() {
                profile::record_event(ProfileEvent::H2WriteIovCount, count as u64);
                profile::record_event(
                    ProfileEvent::H2WriteAttemptBytes,
                    slices[..count].iter().map(|slice| slice.len() as u64).sum(),
                );
            }
            drop(iov_time);
            let syscall_time = Scope::new(server, Step::WriteSyscall);
            let result = self.socket.transport().try_write_vectored(&slices[..count]);
            let written_at = timing::active().then(std::time::Instant::now);
            drop(syscall_time);
            match result {
                Ok(0) => return Ok(false),
                Ok(count) => {
                    let consume_time = Scope::new(server, Step::WriteConsume);
                    let (application, control) = batch.consume(server, count, written_at);
                    drop(consume_time);
                    written += count;
                    if profile::enabled() {
                        profile::record_event(ProfileEvent::H2WriteOk, 1);
                        profile::record_event(ProfileEvent::H2WriteOkBytes, count as u64);
                        profile::record_event(
                            match self.role {
                                ConnectionRole::Client => ProfileEvent::H2ClientWriteOk,
                                ConnectionRole::Server => ProfileEvent::H2ServerWriteOk,
                            },
                            1,
                        );
                        if application != 0 {
                            profile::record_event(
                                ProfileEvent::H2AppWriteBytes,
                                application as u64,
                            );
                        }
                        if control != 0 {
                            profile::record_event(
                                ProfileEvent::H2ControlWriteBytes,
                                control as u64,
                            );
                        }
                        profile::record_event(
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
                    if profile::enabled() {
                        profile::record_event(ProfileEvent::H2WriteWouldBlock, 1);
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
            header: [header; 9],
            header_len: 9,
            header_pos: 0,
            payload: body.finish(),
            class: WriteClass::Application,
            terminal_stream: None,
        }
    }

    #[test]
    fn partial_frame_precedes_concurrent_publication_and_releases_budget_once() {
        for consumed in [0, 3, 9, 11] {
            let mut queue = SocketQueue::default();
            queue.pending.segments.push_back(segment(1, 4));
            queue.pending.bytes = 13;
            let mut first = queue.take();
            queue.pending.segments.push_back(segment(3, WRITE_BYTES - 13 - 9));
            queue.pending.bytes = WRITE_BYTES - 13;
            queue.resume_protocol = true;
            assert_eq!(queue.available(), 0);
            assert_eq!(first.consume(false, consumed, None), (consumed, 0));
            assert_eq!(queue.finish(&mut first), consumed > 0);
            assert_eq!(queue.available(), consumed);

            let mut resumed = queue.take();
            let head = &resumed.segments[0];
            assert_eq!(head.header_pos as usize, consumed.min(9));
            assert_eq!(head.payload.len(), 4 - consumed.saturating_sub(9));
            assert_eq!(resumed.segments[1].header[0], 3);
            resumed.consume(false, resumed.bytes, None);
            assert_eq!(queue.finish(&mut resumed), consumed == 0);
            assert_eq!(queue.available(), WRITE_BYTES);
        }
    }
}
