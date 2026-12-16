// SPDX-License-Identifier: Apache-2.0

//! No-op HTTP/2 timeline API compiled when the `profile` feature is disabled.

use std::time::Instant;

pub use super::h2_types::{Point, STEPS, Step, Summary};

pub struct Scope;

impl Scope {
    #[inline(always)]
    pub fn new(_server: bool, _step: Step) -> Self {
        Self
    }
}

impl Drop for Scope {
    #[inline(always)]
    fn drop(&mut self) {}
}

#[inline(always)]
pub fn begin(_sample_every: u64) {}

#[inline(always)]
pub fn end() {}

#[inline(always)]
pub fn active() -> bool {
    false
}

#[inline(always)]
pub fn sampled(_stream: u32) -> bool {
    false
}

#[inline(always)]
pub fn point(_server: bool, _stream: u32, _event: &'static str) {}

#[inline(always)]
pub fn point_at(_server: bool, _stream: u32, _event: &'static str, _at: Instant) {}

pub fn snapshot() -> (Vec<Summary>, Vec<Point>) {
    (Vec::new(), Vec::new())
}
