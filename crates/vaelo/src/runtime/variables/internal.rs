// SPDX-License-Identifier: Apache-2.0

//! Internal metrics share a sampling window and log registration failures.
//! Application registrations continue to return errors to the caller.

use super::{Balance, Counter, DEFAULT_WINDOW, ExposeError, LatencyRecorder};

fn report(result: Result<(), ExposeError>) {
    if let Err(error) = result {
        log::error!("failed to expose internal metric: {error}");
    }
}

pub(crate) fn expose_counter(name: impl Into<String>, value: Counter) {
    report(super::expose_counter(name, value));
}

pub(crate) fn expose_balance(name: impl Into<String>, value: Balance) {
    report(super::expose_balance(name, value));
}

pub(crate) fn expose_latency(name: impl Into<String>, value: LatencyRecorder) {
    report(super::expose_latency(name, value));
}

pub(crate) fn expose_counter_per_second(name: impl Into<String>, value: Counter) {
    report(super::expose_counter_per_second(name, value, DEFAULT_WINDOW));
}

pub(crate) fn expose_counter_window(name: impl Into<String>, value: Counter) {
    report(super::expose_counter_window(name, value, DEFAULT_WINDOW));
}

pub(crate) fn expose_latency_window(name: impl Into<String>, value: LatencyRecorder) {
    report(super::expose_latency_window(name, value, DEFAULT_WINDOW));
}

#[cfg(feature = "profile")]
pub(crate) fn expose_gauge(name: impl Into<String>, value: super::Gauge) {
    report(super::expose_gauge(name, value));
}

#[cfg(feature = "profile")]
pub(crate) fn expose_max(name: impl Into<String>, value: super::MaxRecorder) {
    report(super::expose_max(name, value));
}

pub(crate) fn push_sanitized(output: &mut String, input: &str) {
    let mut previous_underscore = output.ends_with('_');
    for byte in input.bytes() {
        let normalized = match byte {
            b'a'..=b'z' | b'0'..=b'9' => byte as char,
            b'A'..=b'Z' => byte.to_ascii_lowercase() as char,
            _ => '_',
        };
        if normalized == '_' {
            if !previous_underscore {
                output.push('_');
                previous_underscore = true;
            }
        } else {
            output.push(normalized);
            previous_underscore = false;
        }
    }
    if output.ends_with('_') {
        output.pop();
    }
}
