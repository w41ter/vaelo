// SPDX-License-Identifier: Apache-2.0

//! Sampled stage, event, and HTTP/2 timeline probes for perf experiments.
//!
//! Instrumentation is compiled only with the `profile` Cargo feature. Without
//! it this module exposes the same API with inline no-op implementations so
//! call sites stay readable and the optimizer removes every probe from
//! production builds.

mod h2_types;
mod types;

pub use types::{ProfileEvent, ProfileEventSnapshot, ProfileStage, ProfileStageSnapshot};

#[cfg(feature = "profile")]
mod stage;
#[cfg(feature = "profile")]
pub use stage::{
    configure, enabled, event_snapshot, record, record_elapsed, record_event, sample_key,
    sample_next, snapshot, start_if,
};

#[cfg(not(feature = "profile"))]
mod noop;
#[cfg(not(feature = "profile"))]
pub use noop::{
    configure, enabled, event_snapshot, record, record_elapsed, record_event, sample_key,
    sample_next, snapshot, start_if,
};

#[cfg(feature = "profile")]
pub mod h2;
#[cfg(not(feature = "profile"))]
#[path = "profile/noop_h2.rs"]
pub mod h2;
