//! Publish bounded Envoy counters and correlated diagnostics. The released
//! stream sink owns only observation state and cannot rewrite the response.

use crate::stream_observer::{Observation, StreamObserver, StreamOutcome};
use crate::thinking::{Decision, Phase};
use proxy_wasm::{
    hostcalls,
    types::{LogLevel, MetricType},
};
use std::{cell::RefCell, collections::BTreeMap};

thread_local! {
    static COUNTERS: RefCell<BTreeMap<String, u32>> = const { RefCell::new(BTreeMap::new()) };
}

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

    pub fn decision(&self, reason: &'static str, phase: Phase, decision: Decision) {
        let phase = match phase {
            Phase::BadRequest => "http_400",
            Phase::HeldStream => "held_sse",
            Phase::ReleasedStream => "released_sse",
            Phase::Json => "http_200",
            Phase::Pass => return,
        };
        let action = if decision == Decision::Retry {
            "retry"
        } else {
            "pass"
        };
        count(format!("surplus.{reason}.{phase}.{action}"));
        self.warn(&format!("{reason} phase={phase} decision={action}"));
    }
}

#[derive(Default)]
pub struct StreamSink {
    observer: StreamObserver,
    pub reported: bool,
}

impl StreamSink {
    pub fn new(reported: bool) -> Self {
        Self {
            reported,
            ..Self::default()
        }
    }
    pub const fn finished(&self) -> bool {
        self.observer.is_finished()
    }

    pub fn push(&mut self, bytes: &[u8], context: &Correlation) {
        if let Some(result) = self.observer.push(bytes) {
            self.report(result, context);
        }
    }

    pub fn finish(&mut self, context: &Correlation) {
        if let Some(result) = self.observer.finish() {
            self.report(result, context);
        }
    }

    fn report(&self, observation: Observation, context: &Correlation) {
        if observation.thinking_history && !self.reported {
            context.decision("thinking_history", Phase::ReleasedStream, Decision::Pass);
        }
        let result = observation.outcome.as_str();
        count(format!("surplus.stream_outcome.{result}"));
        let level = if observation.outcome == StreamOutcome::Complete {
            LogLevel::Info
        } else {
            LogLevel::Warn
        };
        context.log(level, &format!("stream_outcome result={result}"));
    }
}
