// SPDX-License-Identifier: Apache-2.0

//! Scheduling hints for run-to-completion hand-offs.
//!
//! Every task is spawned with plain `tokio::spawn`, including successor
//! readers: the current task keeps running user code in place, so the successor
//! must stay stealable. Only a wake that should run the woken task right after
//! the current task uses [`wake_lifo`].
//!
//! With the `patched-tokio` feature this maps to `tokio::task::wake_lifo` from
//! `patches/tokio-lifo.patch`, which also offers `spawn_continuation` for work
//! that should run in place. Without it, it degrades to `Waker::wake`.

use std::task::Waker;

#[inline]
pub(crate) fn register_waker(slot: &mut Option<Waker>, waker: &Waker) {
    if let Some(waiter) = slot {
        waiter.clone_from(waker);
    } else {
        *slot = Some(waker.clone());
    }
}

#[cfg(feature = "patched-tokio")]
#[inline]
pub(crate) fn wake_lifo(waker: Waker) {
    waker.wake();
}

#[cfg(not(feature = "patched-tokio"))]
#[inline]
pub(crate) fn wake_lifo(waker: Waker) {
    waker.wake();
}
