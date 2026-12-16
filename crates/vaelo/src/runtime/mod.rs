// SPDX-License-Identifier: Apache-2.0

//! Runtime primitives shared by clients, servers, and transports.

mod config;
pub mod profile;
pub(crate) mod rpc_variables;
pub(crate) mod sched;
pub(crate) mod time_scheduler;
pub mod variables;

pub(crate) use config::coalesce_small_frames_enabled;
pub use config::configure_coalesce_small_frames;
pub(crate) use time_scheduler::TimeScheduler;
