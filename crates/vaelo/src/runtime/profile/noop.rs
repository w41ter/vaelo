// SPDX-License-Identifier: Apache-2.0

//! No-op profiling API compiled when the `profile` feature is disabled.

use std::time::{Duration, Instant};

use super::types::{ProfileEvent, ProfileEventSnapshot, ProfileStage, ProfileStageSnapshot};

#[inline(always)]
pub fn configure(_sample_every: u64) {}

#[inline(always)]
pub fn start_enabled() -> Option<Instant> {
    None
}

#[derive(Clone, Copy)]
pub struct EventRecorder;

#[inline(always)]
pub fn events() -> Option<EventRecorder> {
    None
}

impl EventRecorder {
    #[inline(always)]
    pub fn record(self, _event: ProfileEvent, _value: u64) {}
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Sample;

impl Sample {
    #[inline(always)]
    pub fn next() -> Self {
        Self
    }

    #[inline(always)]
    pub fn new(_sampled: bool) -> Self {
        Self
    }

    #[inline(always)]
    pub fn is_sampled(self) -> bool {
        false
    }

    #[inline(always)]
    pub fn start(self) -> Option<Instant> {
        None
    }

    #[inline(always)]
    pub fn record_elapsed(self, _stage: ProfileStage, _start: Option<Instant>) {}

    #[inline(always)]
    pub fn record(self, _stage: ProfileStage, _duration: Duration) {}

    #[inline(always)]
    pub fn event(self, _event: ProfileEvent, _value: u64) {}
}

impl From<bool> for Sample {
    #[inline(always)]
    fn from(_sampled: bool) -> Self {
        Self
    }
}

pub fn snapshot() -> Vec<ProfileStageSnapshot> {
    Vec::new()
}

pub fn event_snapshot() -> Vec<ProfileEventSnapshot> {
    Vec::new()
}
