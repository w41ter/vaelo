// SPDX-License-Identifier: Apache-2.0

//! Process-wide runtime tuning switches that are independent of profiling.

use std::sync::atomic::{AtomicBool, Ordering};

static COALESCE_SMALL_FRAMES: AtomicBool = AtomicBool::new(false);

#[inline]
pub(crate) fn coalesce_small_frames_enabled() -> bool {
    COALESCE_SMALL_FRAMES.load(Ordering::Acquire)
}

/// Enables one-buffer coalescing for small bRPC frames.
pub fn configure_coalesce_small_frames(enabled: bool) {
    COALESCE_SMALL_FRAMES.store(enabled, Ordering::Release);
}
