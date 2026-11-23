// SPDX-License-Identifier: Apache-2.0

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use crate::foundation::intrusive_forward_list::{
    IntrusiveForwardList, IntrusiveForwardListAdapter, IntrusiveForwardListLink,
};
use crate::transport::inflight::CallContext;
use crate::{Resource, ResourceId, ResourcePoolError, StaticResource};

const TIMER_BUCKETS: usize = 64;
const NEAR_WINDOW: Duration = Duration::from_secs(1);
const WHEEL_TICK: Duration = Duration::from_millis(100);
const WHEEL_SLOTS: usize = 256;
const WAKEUP_SENT: u64 = 0;
const NO_WAKEUP: u64 = u64::MAX;

static TIME_SCHEDULER: LazyLock<TimeScheduler> = LazyLock::new(TimeScheduler::new);

pub(crate) struct TimeScheduler {
    origin: Instant,
    buckets: [TimerBucket; TIMER_BUCKETS],
    wake_lock: Mutex<()>,
    wake: Condvar,
    thread_started: AtomicBool,
}

struct TimerBucket {
    calls: IntrusiveForwardList<CallBucketAdapter>,
    deadlines: IntrusiveForwardList<DeadlineBucketAdapter>,
    wakeup_tick: AtomicU64,
}

struct CallBucketAdapter;
struct DeadlineBucketAdapter;

#[derive(StaticResource)]
struct DeadlineState {
    deadline: Instant,
    active: AtomicBool,
    elapsed: Notify,
    timer_link: IntrusiveForwardListLink<Self>,
}

struct DeadlineRegistration {
    state: Resource<DeadlineState>,
}

impl Drop for DeadlineRegistration {
    fn drop(&mut self) {
        self.state.active.store(false, Ordering::Release);
    }
}

struct TimerThread {
    near_heap: BinaryHeap<Reverse<TimerEntry>>,
    wheel: TimerWheel,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TimerEntry {
    deadline: Instant,
    target: TimerTarget,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TimerTarget {
    Call(ResourceId<CallContext>),
    Deadline(ResourceId<DeadlineState>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct WheelEntry {
    target: TimerTarget,
    remaining_rounds: u64,
}

struct TimerWheel {
    slots: Box<[Vec<WheelEntry>]>,
    cursor: usize,
    next_tick: Instant,
    entries: usize,
}

impl TimeScheduler {
    pub(crate) fn global() -> &'static Self {
        &TIME_SCHEDULER
    }

    pub(crate) fn register(context: Resource<CallContext>) {
        let Some(deadline) = context.deadline() else {
            return;
        };
        if !context.is_active() {
            return;
        }

        let scheduler = Self::global();
        scheduler.ensure_thread();
        let bucket = &scheduler.buckets[bucket_index(context.id())];
        bucket.calls.push(context);
        scheduler.wake_for_registration(bucket, deadline);
    }

    /// Waits for a deadline without tying expiry to client call completion.
    /// Dropping the wait invalidates the registration.
    pub(crate) async fn wait_until(deadline: Instant) -> Result<(), ResourcePoolError> {
        if deadline <= Instant::now() {
            return Ok(());
        }

        let state = DeadlineState::resource_pool().acquire_with_init(|| DeadlineState {
            deadline,
            active: AtomicBool::new(true),
            elapsed: Notify::new(),
            timer_link: IntrusiveForwardListLink::new(),
        })?;
        let registration = DeadlineRegistration { state };
        let scheduler = Self::global();
        scheduler.ensure_thread();
        let bucket = &scheduler.buckets[bucket_index(registration.state.id())];
        bucket.deadlines.push(registration.state.clone());
        scheduler.wake_for_registration(bucket, deadline);
        registration.state.elapsed.notified().await;
        Ok(())
    }

    fn wake_for_registration(&self, bucket: &TimerBucket, deadline: Instant) {
        if bucket.relax_wakeup(self.encode_instant(deadline)) {
            self.notify_thread();
        }
    }

    fn new() -> Self {
        let origin = Instant::now();
        Self {
            origin,
            buckets: std::array::from_fn(|_| TimerBucket::new()),
            wake_lock: Mutex::new(()),
            wake: Condvar::new(),
            thread_started: AtomicBool::new(false),
        }
    }

    fn ensure_thread(&'static self) {
        if self
            .thread_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            std::thread::Builder::new()
                .name("time-scheduler".into())
                .spawn(move || TimerThread::new(self.origin).run(self))
                .expect("failed to spawn time scheduler");
        }
    }

    fn encode_instant(&self, instant: Instant) -> u64 {
        instant
            .checked_duration_since(self.origin)
            .unwrap_or_default()
            .as_nanos()
            .saturating_add(1)
            .min(u64::MAX as u128 - 1) as u64
    }

    fn wait_for_work(&self, wait_until: Option<Instant>) {
        let guard = self.wake_lock.lock().expect("time scheduler wake mutex poisoned");
        if self.publish_bucket_wakeups(wait_until) {
            return;
        }
        match wait_until {
            Some(deadline) => {
                let timeout = deadline.saturating_duration_since(Instant::now());
                let wait_result = self
                    .wake
                    .wait_timeout(guard, timeout)
                    .expect("time scheduler wake condvar wait failed");
                drop(wait_result);
            }
            None => {
                let wait_result =
                    self.wake.wait(guard).expect("time scheduler wake condvar wait failed");
                drop(wait_result);
            }
        }
    }

    fn notify_thread(&self) {
        let _guard = self.wake_lock.lock().expect("time scheduler wake mutex poisoned");
        self.wake.notify_one();
    }

    fn publish_bucket_wakeups(&self, wait_until: Option<Instant>) -> bool {
        let wait_tick = wait_until.map_or(NO_WAKEUP, |instant| self.encode_instant(instant));
        self.buckets.iter().any(|bucket| bucket.publish_wakeup(wait_tick))
    }
}

impl TimerBucket {
    fn new() -> Self {
        Self {
            calls: IntrusiveForwardList::new(),
            deadlines: IntrusiveForwardList::new(),
            wakeup_tick: AtomicU64::new(NO_WAKEUP),
        }
    }

    fn prepare_drain(&self) {
        self.wakeup_tick.store(NO_WAKEUP, Ordering::Release);
    }

    fn relax_wakeup(&self, tick: u64) -> bool {
        let mut old = self.wakeup_tick.load(Ordering::Acquire);
        loop {
            if old == WAKEUP_SENT || tick >= old {
                return false;
            }
            match self.wakeup_tick.compare_exchange_weak(
                old,
                WAKEUP_SENT,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => old = actual,
            }
        }
    }

    fn publish_wakeup(&self, tick: u64) -> bool {
        let mut old = self.wakeup_tick.load(Ordering::Acquire);
        loop {
            if old == WAKEUP_SENT {
                return true;
            }
            if old == tick {
                return false;
            }
            match self.wakeup_tick.compare_exchange_weak(
                old,
                tick,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return false,
                Err(actual) => old = actual,
            }
        }
    }
}

impl IntrusiveForwardListAdapter for CallBucketAdapter {
    type Value = CallContext;

    fn link(value: &Self::Value) -> &IntrusiveForwardListLink<Self::Value> {
        value.timer_link()
    }
}

impl IntrusiveForwardListAdapter for DeadlineBucketAdapter {
    type Value = DeadlineState;

    fn link(value: &Self::Value) -> &IntrusiveForwardListLink<Self::Value> {
        &value.timer_link
    }
}

impl TimerThread {
    fn new(now: Instant) -> Self {
        Self { near_heap: BinaryHeap::new(), wheel: TimerWheel::new(now) }
    }

    fn run(mut self, scheduler: &'static TimeScheduler) {
        loop {
            let now = Instant::now();
            self.drain_buckets(scheduler, now);
            self.fire_expired(now);

            let wait_until = self.next_wait_until();
            scheduler.wait_for_work(wait_until);
        }
    }

    fn drain_buckets(&mut self, scheduler: &TimeScheduler, now: Instant) {
        for bucket in &scheduler.buckets {
            bucket.prepare_drain();
            for context in bucket.calls.take() {
                let Some(deadline) = context.deadline() else {
                    continue;
                };
                if !context.is_active() {
                    continue;
                }
                self.insert_entry(
                    TimerEntry { deadline, target: TimerTarget::Call(context.id()) },
                    now,
                );
            }
            for state in bucket.deadlines.take() {
                if state.active.load(Ordering::Acquire) {
                    self.insert_entry(
                        TimerEntry {
                            deadline: state.deadline,
                            target: TimerTarget::Deadline(state.id()),
                        },
                        now,
                    );
                }
            }
        }
    }

    fn insert_entry(&mut self, entry: TimerEntry, now: Instant) {
        if entry.deadline <= now {
            entry.target.expire();
            return;
        }

        if entry.deadline.saturating_duration_since(now) <= NEAR_WINDOW {
            self.near_heap.push(Reverse(entry));
        } else {
            self.wheel.insert(entry, now);
        }
    }

    fn fire_expired(&mut self, now: Instant) {
        while matches!(self.near_heap.peek(), Some(Reverse(entry)) if entry.deadline <= now) {
            let entry = self
                .near_heap
                .pop()
                .expect("near timer heap must contain entry after successful peek")
                .0;
            entry.target.expire();
        }

        while self.wheel.should_advance(now) {
            self.wheel.advance();
        }
    }

    fn next_wait_until(&self) -> Option<Instant> {
        let heap_deadline = self.near_heap.peek().map(|entry| entry.0.deadline);
        match (heap_deadline, self.wheel.has_entries()) {
            (Some(deadline), true) => Some(deadline.min(self.wheel.next_tick)),
            (Some(deadline), false) => Some(deadline),
            (None, true) => Some(self.wheel.next_tick),
            (None, false) => None,
        }
    }
}

impl TimerWheel {
    fn new(now: Instant) -> Self {
        let mut slots = Vec::with_capacity(WHEEL_SLOTS);
        slots.resize_with(WHEEL_SLOTS, Vec::new);
        Self { slots: slots.into_boxed_slice(), cursor: 0, next_tick: now + WHEEL_TICK, entries: 0 }
    }

    fn should_advance(&self, now: Instant) -> bool {
        self.entries != 0 && self.next_tick <= now
    }

    fn has_entries(&self) -> bool {
        self.entries != 0
    }

    fn insert(&mut self, timer: TimerEntry, now: Instant) {
        if self.entries == 0 && self.next_tick <= now {
            self.next_tick = now + WHEEL_TICK;
        }
        // Anchor to the wheel's next tick so a deadline rounds only upward,
        // including when registration happens between ticks.
        let ticks_after_next = timer
            .deadline
            .saturating_duration_since(self.next_tick)
            .as_nanos()
            .div_ceil(WHEEL_TICK.as_nanos());
        let offset = (ticks_after_next % WHEEL_SLOTS as u128) as usize + 1;
        let remaining_rounds = (ticks_after_next / WHEEL_SLOTS as u128) as u64;
        let slot = (self.cursor + offset) % WHEEL_SLOTS;
        self.slots[slot].push(WheelEntry { target: timer.target, remaining_rounds });
        self.entries += 1;
    }

    fn advance(&mut self) {
        self.cursor = (self.cursor + 1) % WHEEL_SLOTS;
        self.next_tick += WHEEL_TICK;

        let slot = &mut self.slots[self.cursor];
        self.entries -= slot.len();
        slot.retain_mut(|entry| {
            if entry.remaining_rounds == 0 {
                entry.target.expire();
                false
            } else if entry.target.is_live() {
                entry.remaining_rounds -= 1;
                true
            } else {
                false
            }
        });
        self.entries += slot.len();
        if slot.len() <= slot.capacity() / 4 {
            slot.shrink_to(slot.len().saturating_mul(2));
        }
    }
}

impl Ord for TimerEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.deadline
            .cmp(&other.deadline)
            .then_with(|| self.target.order_key().cmp(&other.target.order_key()))
    }
}

impl PartialOrd for TimerEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

fn bucket_index<T>(id: ResourceId<T>) -> usize {
    id.as_u64() as usize & (TIMER_BUCKETS - 1)
}

impl TimerTarget {
    fn order_key(self) -> (u64, bool) {
        match self {
            Self::Call(id) => (id.as_u64(), false),
            Self::Deadline(id) => (id.as_u64(), true),
        }
    }

    fn is_live(self) -> bool {
        match self {
            Self::Call(id) => {
                CallContext::resource_pool().get(id).is_some_and(|call| call.is_active())
            }
            Self::Deadline(id) => DeadlineState::resource_pool()
                .get(id)
                .is_some_and(|state| state.active.load(Ordering::Acquire)),
        }
    }

    fn expire(self) {
        match self {
            Self::Call(id) => {
                if let Some(call) = CallContext::resource_pool().get(id) {
                    call.complete_deadline_exceeded();
                }
            }
            Self::Deadline(id) => {
                if let Some(state) = DeadlineState::resource_pool().get(id)
                    && state.active.swap(false, Ordering::AcqRel)
                {
                    state.elapsed.notify_one();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_wakeup_is_sent_once_per_published_wait() {
        let bucket = TimerBucket::new();

        assert!(!bucket.publish_wakeup(100));
        assert!(!bucket.relax_wakeup(150));
        assert!(bucket.relax_wakeup(50));
        assert!(!bucket.relax_wakeup(25));
        assert!(bucket.publish_wakeup(100));

        bucket.prepare_drain();
        assert!(!bucket.publish_wakeup(100));
        assert!(bucket.relax_wakeup(75));
        assert!(!bucket.relax_wakeup(50));
    }

    #[test]
    fn pending_tick_prevents_indefinite_wait() {
        let bucket = TimerBucket::new();

        assert!(bucket.relax_wakeup(50));
        assert!(bucket.publish_wakeup(NO_WAKEUP));
        bucket.prepare_drain();
        assert!(!bucket.publish_wakeup(NO_WAKEUP));
    }

    #[test]
    fn wheel_deadline_rounds_up_without_entering_the_near_heap() {
        let start = Instant::now();
        let now = start + WHEEL_TICK / 2;
        let deadline = now + NEAR_WINDOW + WHEEL_TICK * 3 / 4;
        let call = CallContext::resource_pool()
            .acquire_with_init(|| CallContext::new(Some(deadline), false))
            .unwrap();
        let entry = TimerEntry { deadline, target: TimerTarget::Call(call.id()) };
        let mut timer = TimerThread::new(start);
        timer.insert_entry(entry, now);
        let rounded = start + NEAR_WINDOW + WHEEL_TICK * 2;
        timer.fire_expired(rounded - Duration::from_millis(1));
        assert!(timer.near_heap.is_empty());
        assert!(call.is_active());
        timer.fire_expired(rounded);
        assert!(!call.is_active());
        assert!(timer.next_wait_until().is_none());
    }

    #[test]
    fn wheel_reclaims_inactive_timers_when_revisiting_a_slot() {
        let now = Instant::now();
        let first_visit = now + WHEEL_TICK * 2;
        let deadline = first_visit + WHEEL_TICK * WHEEL_SLOTS as u32;
        let active = CallContext::resource_pool()
            .acquire_with_init(|| CallContext::new(Some(deadline), false))
            .unwrap();
        let inactive = CallContext::resource_pool()
            .acquire_with_init(|| CallContext::new(Some(deadline), false))
            .unwrap();
        let mut timer = TimerThread::new(now);
        for call in [&active, &inactive] {
            timer.insert_entry(TimerEntry { deadline, target: TimerTarget::Call(call.id()) }, now);
        }
        inactive.complete_deadline_exceeded();

        timer.fire_expired(first_visit);
        assert_eq!(timer.wheel.entries, 1);
        assert!(active.is_active());
        timer.fire_expired(deadline);
        assert!(!active.is_active());
        assert!(timer.next_wait_until().is_none());
    }
}
