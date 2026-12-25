// SPDX-License-Identifier: Apache-2.0

use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::client::recycler::ClientActivityGuard;
use crate::foundation::intrusive_forward_list::IntrusiveForwardListLink;
use crate::protocol::grpc::client::DeferredResponseHeaders;
use crate::protocol::http2::connection::RetiredH2Stream;
use crate::runtime::profile::Sample;
use crate::runtime::rpc_variables::RpcCallGuard;
use crate::{IoBuf, MetadataMap, Resource, ResourceId, StaticResource, Status, StatusCode};

const ACTIVE: u8 = 1;
const COMPLETING: u8 = 2;
const COMPLETED: u8 = 3;

/// Protocol-neutral terminal data consumed by a typed call handle.
///
/// The protocol reader stores encoded payload bytes here. Decoding remains in
/// `CallHandle<T>`, so this pooled object never depends on an application type.
pub(crate) struct CallOutput {
    pub payload: IoBuf,
    pub attachment: IoBuf,
    pub metadata: MetadataMap,
    pub trailers: MetadataMap,
    pub status: Option<Status>,
    pub latency: Duration,
    pub sample: Sample,
    #[cfg(feature = "profile")]
    pub(crate) h2_trace_id: Option<u32>,
    deferred_headers: Option<DeferredResponseHeaders>,
    _retired_h2: Option<RetiredH2Stream>,
}

impl CallOutput {
    #[inline]
    pub(crate) fn decode_response_headers(&mut self) {
        if let Some(mut deferred) = self.deferred_headers.take()
            && let Err(error) = deferred.decode(&mut self.metadata, &mut self.trailers)
        {
            self.status = Some(error);
        }
    }
}

#[derive(Default)]
struct CallHeaders {
    metadata: MetadataMap,
    trailers: MetadataMap,
    deferred: Option<DeferredResponseHeaders>,
}

/// One pooled RPC lifecycle and completion target.
///
/// `CallContext` deliberately does not own request bytes. A serialized request
/// frame belongs to the transport write request and can be released once the
/// transport no longer needs it. During the in-flight period this object keeps
/// only call options, timing, completion data, and the waiter waker.
#[derive(StaticResource)]
pub(crate) struct CallContext {
    state: AtomicU8,
    deadline: Option<Instant>,
    sample: Sample,
    started: Instant,
    timer_link: IntrusiveForwardListLink<CallContext>,
    inner: Mutex<CallContextInner>,
}

struct CallContextInner {
    completion: Option<CallCompletion>,
    waiter: Option<Waker>,
    completion_notifier: Option<CompletionNotifier>,
    connection_activity: Option<ClientActivityGuard>,
    detached_variables: Option<RpcCallGuard>,
    #[cfg(feature = "profile")]
    h2_trace_id: Option<u32>,
}

enum CallCompletion {
    Full(CallOutput),
    Packed {
        payload: IoBuf,
        retired: Option<RetiredH2Stream>,
        latency: Duration,
        #[cfg(feature = "profile")]
        h2_trace_id: Option<u32>,
    },
}

impl CallCompletion {
    fn into_output(self, sample: Sample) -> CallOutput {
        match self {
            Self::Full(output) => output,
            Self::Packed {
                payload,
                retired,
                latency,
                #[cfg(feature = "profile")]
                h2_trace_id,
            } => CallOutput {
                payload,
                attachment: IoBuf::new(),
                metadata: MetadataMap::new(),
                trailers: MetadataMap::new(),
                status: None,
                latency,
                sample,
                #[cfg(feature = "profile")]
                h2_trace_id,
                deferred_headers: None,
                _retired_h2: retired,
            },
        }
    }
}

#[derive(Clone, Copy)]
struct CompletionNotifier {
    token: u64,
    notify: fn(u64),
}

impl CallContext {
    pub(crate) fn new(deadline: Option<Instant>, sample: impl Into<Sample>) -> Self {
        Self::new_with_activity(deadline, sample, None)
    }

    pub(crate) fn new_with_activity(
        deadline: Option<Instant>,
        sample: impl Into<Sample>,
        connection_activity: Option<ClientActivityGuard>,
    ) -> Self {
        let sample = sample.into();
        Self {
            state: AtomicU8::new(ACTIVE),
            deadline,
            sample,
            started: Instant::now(),
            timer_link: IntrusiveForwardListLink::new(),
            inner: Mutex::new(CallContextInner {
                completion: None,
                waiter: None,
                completion_notifier: None,
                connection_activity,
                detached_variables: None,
                #[cfg(feature = "profile")]
                h2_trace_id: None,
            }),
        }
    }

    /// Attaches activity acquired after this context was allocated but before
    /// the call is published to a transport.
    pub(crate) fn set_connection_activity(&self, activity: ClientActivityGuard) {
        let mut inner = self.inner.lock().expect("call context mutex poisoned");
        debug_assert_eq!(self.state.load(Ordering::Acquire), ACTIVE);
        debug_assert!(inner.connection_activity.is_none());
        inner.connection_activity = Some(activity);
    }

    #[cfg(feature = "profile")]
    pub(crate) fn set_h2_trace_id(&self, id: u32) {
        self.inner.lock().unwrap().h2_trace_id = Some(id);
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub(crate) fn sample(&self) -> Sample {
        self.sample
    }

    pub(crate) fn timer_link(&self) -> &IntrusiveForwardListLink<Self> {
        &self.timer_link
    }

    pub(crate) fn is_active(&self) -> bool {
        self.state.load(Ordering::Acquire) == ACTIVE
    }

    pub(crate) fn completed_status(&self) -> Option<Status> {
        if self.state.load(Ordering::Acquire) != COMPLETED {
            return None;
        }
        self.inner.lock().expect("call context mutex poisoned").completion.as_ref().and_then(
            |completion| match completion {
                CallCompletion::Full(output) => output.status.clone(),
                CallCompletion::Packed { .. } => None,
            },
        )
    }

    /// Installs one protocol cancellation hook. A false return means the call
    /// already completed and the protocol object must cancel itself instead.
    pub(crate) fn set_completion_notifier(&self, token: u64, notify: fn(u64)) -> bool {
        let mut inner = self.inner.lock().expect("call context mutex poisoned");
        if self.state.load(Ordering::Acquire) != ACTIVE {
            return false;
        }
        debug_assert!(inner.completion_notifier.is_none());
        inner.completion_notifier = Some(CompletionNotifier { token, notify });
        true
    }

    /// Removes the protocol hook before protocol-originated completion, so a
    /// normal response does not feed back into a spurious stream reset.
    pub(crate) fn clear_completion_notifier(&self) {
        self.inner.lock().expect("call context mutex poisoned").completion_notifier.take();
    }

    pub(crate) fn complete(
        &self,
        payload: IoBuf,
        attachment: IoBuf,
        status: Option<Status>,
    ) -> bool {
        self.finish(payload, attachment, status, CallHeaders::default(), true)
    }

    /// Protocol completion disarms the cancellation hook under the same
    /// lock that publishes the result. A competing timeout can still win.
    pub(crate) fn complete_from_protocol(
        &self,
        payload: IoBuf,
        status: Option<Status>,
        metadata: MetadataMap,
        trailers: MetadataMap,
    ) -> bool {
        self.complete_with_headers(payload, status, metadata, trailers, None)
    }

    pub(crate) fn complete_with_headers(
        &self,
        payload: IoBuf,
        status: Option<Status>,
        metadata: MetadataMap,
        trailers: MetadataMap,
        deferred: Option<DeferredResponseHeaders>,
    ) -> bool {
        self.finish(
            payload,
            IoBuf::new(),
            status,
            CallHeaders { metadata, trailers, deferred },
            false,
        )
    }

    pub(crate) fn complete_packed_success(
        &self,
        payload: IoBuf,
        retired: Option<RetiredH2Stream>,
    ) -> (bool, Option<ClientActivityGuard>) {
        #[cfg(feature = "profile")]
        let trace_id;
        let (waiter, activity, variables) = {
            let mut inner = self.inner.lock().expect("call context mutex poisoned");
            if self.state.load(Ordering::Relaxed) != ACTIVE {
                return (false, None);
            }
            #[cfg(feature = "profile")]
            {
                trace_id = inner.h2_trace_id;
            }
            inner.completion_notifier.take();
            inner.completion = Some(CallCompletion::Packed {
                payload,
                retired,
                latency: self.started.elapsed(),
                #[cfg(feature = "profile")]
                h2_trace_id: trace_id,
            });
            self.state.store(COMPLETED, Ordering::Release);
            (inner.waiter.take(), inner.connection_activity.take(), inner.detached_variables.take())
        };
        if let Some(variables) = variables {
            variables.finish(None);
        }
        #[cfg(feature = "profile")]
        if let Some(id) = trace_id {
            crate::runtime::profile::h2::Timeline::client().point(id, "completion_ready");
        }
        if let Some(waiter) = waiter {
            crate::runtime::sched::wake_lifo(waiter);
        }
        (true, activity)
    }

    fn finish(
        &self,
        payload: IoBuf,
        attachment: IoBuf,
        mut status: Option<Status>,
        mut headers: CallHeaders,
        notify_protocol: bool,
    ) -> bool {
        #[cfg(feature = "profile")]
        let trace_id;
        let (waker, notifier, connection_activity, detached_variables, status_code) = {
            let mut inner = self.inner.lock().expect("call context mutex poisoned");
            if self.state.load(Ordering::Relaxed) != ACTIVE {
                log::debug!("call completion ignored: call already completed");
                return false;
            }
            // A detached or never-polled call still needs a complete protocol
            // result. HPACK never runs under the CallContext mutex.
            if headers.deferred.is_some()
                && inner.waiter.is_none()
                && let Some(mut deferred) = headers.deferred.take()
            {
                self.state.store(COMPLETING, Ordering::Release);
                drop(inner);
                status = deferred.decode(&mut headers.metadata, &mut headers.trailers).err();
                inner = self.inner.lock().expect("call context mutex poisoned");
            }
            let status_code = status.as_ref().map(Status::code);
            #[cfg(feature = "profile")]
            {
                trace_id = inner.h2_trace_id;
            }
            inner.completion = Some(CallCompletion::Full(CallOutput {
                payload,
                attachment,
                metadata: headers.metadata,
                trailers: headers.trailers,
                status,
                latency: self.started.elapsed(),
                sample: self.sample,
                #[cfg(feature = "profile")]
                h2_trace_id: trace_id,
                deferred_headers: headers.deferred,
                _retired_h2: None,
            }));
            self.state.store(COMPLETED, Ordering::Release);
            (
                inner.waiter.take(),
                inner.completion_notifier.take(),
                inner.connection_activity.take(),
                inner.detached_variables.take(),
                status_code,
            )
        };
        drop(connection_activity);
        if let Some(variables) = detached_variables {
            variables.finish(status_code);
        }
        #[cfg(feature = "profile")]
        if let Some(id) = trace_id {
            crate::runtime::profile::h2::Timeline::client().point(id, "completion_ready");
        }
        if let Some(waker) = waker {
            crate::runtime::sched::wake_lifo(waker);
        }
        if notify_protocol && let Some(notifier) = notifier {
            (notifier.notify)(notifier.token);
        }
        true
    }

    fn detach_variables(&self, variables: RpcCallGuard) {
        let completion = {
            let mut inner = self.inner.lock().expect("call context mutex poisoned");
            if self.state.load(Ordering::Acquire) != COMPLETED {
                debug_assert!(inner.detached_variables.is_none());
                inner.detached_variables = Some(variables);
                inner.waiter.take();
                return;
            }
            let Some(CallCompletion::Full(completion)) = inner.completion.as_ref() else {
                drop(inner);
                variables.finish(None);
                return;
            };
            if completion.deferred_headers.is_none() {
                let code = completion.status.as_ref().map(Status::code);
                drop(inner);
                variables.finish(code);
                return;
            }
            inner.completion.take()
        };
        let status_code = completion.and_then(|completion| {
            let mut completion = completion.into_output(self.sample);
            completion.decode_response_headers();
            completion.status.as_ref().map(Status::code)
        });
        variables.finish(status_code);
    }

    pub(crate) fn complete_deadline_exceeded(&self) -> bool {
        self.complete(
            IoBuf::new(),
            IoBuf::new(),
            Some(Status::new(StatusCode::DeadlineExceeded, "deadline exceeded")),
        )
    }

    fn poll(&self, cx: &mut Context<'_>) -> Poll<CallOutput> {
        if self.state.load(Ordering::Acquire) == COMPLETED {
            let completion = self
                .inner
                .lock()
                .expect("call context mutex poisoned")
                .completion
                .take()
                .expect("completed call context must contain completion");
            return Poll::Ready(completion.into_output(self.sample));
        }
        let mut inner = self.inner.lock().expect("call context mutex poisoned");
        if self.state.load(Ordering::Acquire) == COMPLETED {
            let completion =
                inner.completion.take().expect("completed call context must contain completion");
            drop(inner);
            Poll::Ready(completion.into_output(self.sample))
        } else {
            crate::runtime::sched::register_waker(&mut inner.waiter, cx.waker());
            Poll::Pending
        }
    }
}

pub(crate) struct CallToken {
    context: Resource<CallContext>,
}

impl CallToken {
    pub(crate) fn new(context: Resource<CallContext>) -> Self {
        Self { context }
    }

    #[cfg(test)]
    pub(crate) fn correlation_id(&self) -> u64 {
        self.context.id().as_u64()
    }

    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<CallOutput> {
        self.context.poll(cx)
    }

    pub(crate) fn cancel(&self) -> bool {
        self.context.complete(
            IoBuf::new(),
            IoBuf::new(),
            Some(Status::new(StatusCode::Canceled, "call canceled")),
        )
    }

    pub(crate) fn detach(self, variables: RpcCallGuard) {
        self.context.detach_variables(variables);
    }
}

pub(crate) fn call_id(raw: u64) -> ResourceId<CallContext> {
    ResourceId::from_parts(raw as u32, (raw >> 32) as u32)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    use super::*;

    static EXTERNAL_NOTIFIED: AtomicUsize = AtomicUsize::new(0);
    static DISARMED_NOTIFIED: AtomicUsize = AtomicUsize::new(0);

    fn record_external_notification(token: u64) {
        EXTERNAL_NOTIFIED.fetch_add(token as usize, Ordering::Relaxed);
    }

    fn record_disarmed_notification(token: u64) {
        DISARMED_NOTIFIED.fetch_add(token as usize, Ordering::Relaxed);
    }

    #[test]
    fn cancellation_wins_completion_exactly_once() {
        let context = CallContext::new(None, false);

        assert!(context.complete(
            IoBuf::new(),
            IoBuf::new(),
            Some(Status::new(StatusCode::Canceled, "call canceled")),
        ));
        assert!(!context.complete(IoBuf::new(), IoBuf::new(), None));

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let Poll::Ready(output) = context.poll(&mut cx) else {
            panic!("canceled call must be ready");
        };
        assert_eq!(output.status.as_ref().map(Status::code), Some(StatusCode::Canceled));
    }

    #[test]
    fn successful_completion_wins_late_cancellation() {
        let context = CallContext::new(None, false);

        assert!(context.complete(IoBuf::new(), IoBuf::new(), None));
        assert!(!context.complete(
            IoBuf::new(),
            IoBuf::new(),
            Some(Status::new(StatusCode::Canceled, "call canceled")),
        ));

        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let Poll::Ready(output) = context.poll(&mut cx) else {
            panic!("completed call must be ready");
        };
        assert!(output.status.is_none());
    }

    #[test]
    fn external_completion_notifies_the_protocol_once() {
        EXTERNAL_NOTIFIED.store(0, Ordering::Relaxed);
        let context = CallContext::new(None, false);
        assert!(context.set_completion_notifier(7, record_external_notification));

        assert!(context.complete_deadline_exceeded());
        assert!(!context.complete_deadline_exceeded());
        assert_eq!(EXTERNAL_NOTIFIED.load(Ordering::Relaxed), 7);
    }

    #[test]
    fn protocol_result_and_timeout_only_notify_the_winning_side() {
        for timeout_first in [true, false] {
            let context = CallContext::new(None, false);
            static NOTIFICATIONS: AtomicUsize = AtomicUsize::new(0);
            NOTIFICATIONS.store(0, Ordering::Relaxed);
            assert!(context.set_completion_notifier(1, |_| {
                NOTIFICATIONS.fetch_add(1, Ordering::Relaxed);
            }));
            if timeout_first {
                assert!(context.complete_deadline_exceeded());
            }
            assert_eq!(
                context.complete_from_protocol(
                    IoBuf::new(),
                    None,
                    MetadataMap::new(),
                    MetadataMap::new()
                ),
                !timeout_first
            );
            assert!(!context.complete_deadline_exceeded());
            assert_eq!(NOTIFICATIONS.load(Ordering::Relaxed), usize::from(timeout_first));
        }
    }

    #[test]
    fn protocol_completion_can_disarm_cancellation_notification() {
        DISARMED_NOTIFIED.store(0, Ordering::Relaxed);
        let context = CallContext::new(None, false);
        assert!(context.set_completion_notifier(7, record_disarmed_notification));

        context.clear_completion_notifier();
        assert!(context.complete(IoBuf::new(), IoBuf::new(), None));
        assert_eq!(DISARMED_NOTIFIED.load(Ordering::Relaxed), 0);
    }
}
