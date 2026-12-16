// SPDX-License-Identifier: Apache-2.0

//! Sampled wall-time scopes and stream timelines for local H2 experiments.
//! Workers buffer records locally; only buffer flushes take the collection
//! lock.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex, OnceLock};
use std::time::Instant;

pub use super::h2_types::{Point, STEPS, Step, Summary};

const COUNT: usize = STEPS.len() * 2;
const BUFFER: usize = 1024;
static SAMPLE: AtomicU64 = AtomicU64::new(0);
static ORIGIN: OnceLock<Instant> = OnceLock::new();
static RECORDS: LazyLock<Mutex<Records>> = LazyLock::new(|| Mutex::new(Records::default()));

struct Records {
    spans: Vec<(usize, u64)>,
    points: Vec<Point>,
    counts: [u64; COUNT],
}

impl Default for Records {
    fn default() -> Self {
        Self { spans: Vec::new(), points: Vec::new(), counts: [0; COUNT] }
    }
}

struct Local {
    spans: Vec<(usize, u64)>,
    points: Vec<Point>,
    counts: [u64; COUNT],
}

impl Default for Local {
    fn default() -> Self {
        Self { spans: Vec::new(), points: Vec::new(), counts: [0; COUNT] }
    }
}

impl Local {
    fn flush(&mut self) {
        let mut records = RECORDS.lock().unwrap();
        records.spans.append(&mut self.spans);
        records.points.append(&mut self.points);
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        self.flush();
        let mut records = RECORDS.lock().unwrap();
        for (total, count) in records.counts.iter_mut().zip(self.counts) {
            *total += count;
        }
    }
}

thread_local! {
    static LOCAL: RefCell<Local> = RefCell::new(Local::default());
}

pub fn begin(sample_every: u64) {
    LazyLock::force(&RECORDS);
    ORIGIN.get_or_init(Instant::now);
    SAMPLE.store(sample_every, Ordering::Relaxed);
}

pub fn end() {
    SAMPLE.store(0, Ordering::Relaxed);
}

fn active() -> bool {
    SAMPLE.load(Ordering::Relaxed) != 0
}

fn sampled(stream: u32) -> bool {
    let every = SAMPLE.load(Ordering::Relaxed);
    every != 0 && u64::from(stream.div_ceil(2)).is_multiple_of(every)
}

pub struct Scope {
    index: usize,
    start: Option<Instant>,
}

/// Timeline handle bound to one connection role. It keeps call sites free of
/// repeated role checks and becomes a zero-sized no-op without the feature.
#[derive(Clone, Copy, Debug)]
pub struct Timeline {
    server: bool,
}

impl Timeline {
    pub const fn new(server: bool) -> Self {
        Self { server }
    }

    pub const fn client() -> Self {
        Self { server: false }
    }

    pub const fn server() -> Self {
        Self { server: true }
    }

    #[inline]
    pub fn scope(self, step: Step) -> Scope {
        Scope::new(self.server, step)
    }

    #[inline]
    pub fn point(self, stream: u32, event: &'static str) {
        point(self.server, stream, event);
    }

    #[inline]
    pub fn point_at(self, stream: u32, event: &'static str, at: Instant) {
        point_at(self.server, stream, event, at);
    }

    #[inline]
    pub fn sampled(self, stream: u32) -> bool {
        sampled(stream)
    }

    #[inline]
    pub fn now(self) -> Option<Instant> {
        active().then(Instant::now)
    }
}

impl Scope {
    fn new(server: bool, step: Step) -> Self {
        let index = usize::from(server) * STEPS.len() + step as usize;
        let every = SAMPLE.load(Ordering::Relaxed);
        let sample = every != 0
            && LOCAL.with(|local| {
                let mut local = local.borrow_mut();
                local.counts[index] += 1;
                local.counts[index].is_multiple_of(every)
            });
        Self { index, start: sample.then(Instant::now) }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        let Some(start) = self.start else { return };
        if !active() {
            return;
        }
        let ns = start.elapsed().as_nanos() as u64;
        LOCAL.with(|local| {
            let mut local = local.borrow_mut();
            local.spans.push((self.index, ns));
            if local.spans.len() + local.points.len() >= BUFFER {
                local.flush();
            }
        });
    }
}

fn point(server: bool, stream: u32, event: &'static str) {
    if sampled(stream) {
        point_sampled(server, stream, event, Instant::now());
    }
}

fn point_at(server: bool, stream: u32, event: &'static str, at: Instant) {
    if !sampled(stream) {
        return;
    }
    point_sampled(server, stream, event, at);
}

fn point_sampled(server: bool, stream: u32, event: &'static str, at: Instant) {
    let ns = at.saturating_duration_since(*ORIGIN.get().unwrap()).as_nanos() as u64;
    LOCAL.with(|local| {
        let mut local = local.borrow_mut();
        local.points.push(Point { server, stream, event, ns });
        if local.spans.len() + local.points.len() >= BUFFER {
            local.flush();
        }
    });
}

/// Called after both runtimes stop, including their worker TLS destructors.
pub fn snapshot() -> (Vec<Summary>, Vec<Point>) {
    let records = RECORDS.lock().unwrap();
    let mut summaries = Vec::new();
    for index in 0..COUNT {
        let mut values: Vec<_> =
            records.spans.iter().filter_map(|&(i, ns)| (i == index).then_some(ns)).collect();
        if values.is_empty() {
            continue;
        }
        values.sort_unstable();
        summaries.push(Summary {
            server: index >= STEPS.len(),
            step: STEPS[index % STEPS.len()],
            calls: records.counts[index],
            samples: values.len(),
            average_ns: values.iter().map(|&v| v as f64).sum::<f64>() / values.len() as f64,
            p50_ns: values[values.len() / 2],
            p99_ns: values[(values.len() - 1) * 99 / 100],
            max_ns: *values.last().unwrap(),
        });
    }
    (summaries, records.points.clone())
}
