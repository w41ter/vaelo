// SPDX-License-Identifier: Apache-2.0

//! Sampled stage, event, and HTTP/2 timeline probes for perf experiments.
//!
//! Instrumentation is compiled only with the `profile` Cargo feature. Without
//! it this module exposes the same API with inline no-op implementations so
//! call sites stay readable and the optimizer removes every probe from
//! production builds.
//!
//! Call sites use small handles instead of touching counters directly:
//! [`Sample`] carries one request's sampling decision, [`EventRecorder`]
//! records connection-scoped events, and [`h2::Timeline`] carries a
//! connection's role for HTTP/2 timeline probes. All handles are zero-sized
//! and inert when the feature is disabled.

mod h2_types;
mod types;

pub use types::{ProfileEvent, ProfileEventSnapshot, ProfileStage, ProfileStageSnapshot};

#[cfg(feature = "profile")]
mod stage;
#[cfg(feature = "profile")]
pub use stage::{
    EventRecorder, Sample, configure, event_snapshot, events, snapshot, start_enabled,
};

#[cfg(not(feature = "profile"))]
mod noop;
#[cfg(not(feature = "profile"))]
pub use noop::{EventRecorder, Sample, configure, event_snapshot, events, snapshot, start_enabled};

#[cfg(feature = "profile")]
pub mod h2;
#[cfg(not(feature = "profile"))]
#[path = "profile/noop_h2.rs"]
pub mod h2;
