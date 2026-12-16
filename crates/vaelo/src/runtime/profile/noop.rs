// SPDX-License-Identifier: Apache-2.0

//! No-op profiling API compiled when the `profile` feature is disabled.

use std::time::{Duration, Instant};

use super::types::{ProfileEvent, ProfileEventSnapshot, ProfileStage, ProfileStageSnapshot};

#[inline(always)]
pub fn configure(_sample_every: u64) {}

#[inline(always)]
pub fn enabled() -> bool {
    false
}

#[inline(always)]
pub fn sample_next() -> bool {
    false
}

#[inline(always)]
pub fn sample_key(_key: u64) -> bool {
    false
}

#[inline(always)]
pub fn start_if(_sample: bool) -> Option<Instant> {
    None
}

#[inline(always)]
pub fn record_elapsed(_stage: ProfileStage, _start: Instant) {}

#[inline(always)]
pub fn record(_stage: ProfileStage, _duration: Duration) {}

#[inline(always)]
pub fn record_event(_event: ProfileEvent, _value: u64) {}

pub fn snapshot() -> Vec<ProfileStageSnapshot> {
    Vec::new()
}

pub fn event_snapshot() -> Vec<ProfileEventSnapshot> {
    Vec::new()
}
