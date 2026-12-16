// SPDX-License-Identifier: Apache-2.0

//! No-op HTTP/2 timeline API compiled when the `profile` feature is disabled.

use std::time::Instant;

pub use super::h2_types::{Point, STEPS, Step, Summary};

pub struct Scope;

#[derive(Clone, Copy, Debug)]
pub struct Timeline;

impl Timeline {
    #[inline(always)]
    pub const fn new(_server: bool) -> Self {
        Self
    }

    #[inline(always)]
    pub const fn client() -> Self {
        Self
    }

    #[inline(always)]
    pub const fn server() -> Self {
        Self
    }

    #[inline(always)]
    pub fn scope(self, _step: Step) -> Scope {
        Scope
    }

    #[inline(always)]
    pub fn point(self, _stream: u32, _event: &'static str) {}

    #[inline(always)]
    pub fn point_at(self, _stream: u32, _event: &'static str, _at: Instant) {}

    #[inline(always)]
    pub fn sampled(self, _stream: u32) -> bool {
        false
    }

    #[inline(always)]
    pub fn now(self) -> Option<Instant> {
        None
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

pub fn snapshot() -> (Vec<Summary>, Vec<Point>) {
    (Vec::new(), Vec::new())
}
