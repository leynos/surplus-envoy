//! Publish bounded Envoy counters and correlated diagnostics. The released
//! stream sink owns only observation state and cannot rewrite the response.

use crate::stream_observer::{Observation, StreamOutcome};
use crate::thinking::{Decision, Phase};
use proxy_wasm::{
    hostcalls,
    types::{LogLevel, MetricType},
};
use std::{cell::RefCell, collections::BTreeMap};

thread_local! {
    static COUNTERS: RefCell<BTreeMap<String, u32>> = const { RefCell::new(BTreeMap::new()) };
}

/// Counter errors must not change replay eligibility or delivery.
fn count(name: String) {
    COUNTERS.with_borrow_mut(|ids| {
        let id = match ids.entry(name) {
            std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let Ok(id) = hostcalls::define_metric(MetricType::Counter, entry.key()) else {
                    return;
                };
                *entry.insert(id)
            }
        };
        let _ = hostcalls::increment_metric(id, 1);
    });
}

#[derive(Default)]
pub struct Correlation {
    pub id: Option<String>,
    pub attempt: Option<u32>,
}

impl Correlation {
    // A failed journal write cannot justify replaying a response.
    fn log(&self, level: LogLevel, message: &str) {
        let id = self.id.as_deref().unwrap_or("unknown");
        let attempt = self
            .attempt
            .map_or_else(|| "unknown".to_owned(), |n| n.to_string());
        let _ = hostcalls::log(
            level,
            &format!("Surplus {message} request_id={id} attempt={attempt}"),
        );
    }

    pub fn warn(&self, message: &str) {
        self.log(LogLevel::Warn, message);
    }

    pub fn record_decision(
        &self,
        reason: crate::stream_policy::Reason,
        phase: Phase,
        decision: Decision,
    ) {
        if let Some((metric, message)) = crate::diagnostic::fields(reason, phase, decision) {
            count(metric);
            self.warn(&message);
        }
    }

    /// The error type stays out of the metric name: the seller chooses it,
    /// so it could create any number of counters.
    pub fn record_outcome(&self, report: &Observation) {
        let result = report.outcome.as_str();
        count(format!("surplus.stream_outcome.{result}"));
        let level = if report.outcome == StreamOutcome::Complete {
            LogLevel::Info
        } else {
            LogLevel::Warn
        };
        self.log(level, &crate::diagnostic::outcome(report));
    }
}
