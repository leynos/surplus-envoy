//! Envoy upstream HTTP filter that makes Surplus "No available sellers"
//! stream failures retryable.
//!
//! Upstream filters run on every attempt, before the router decides whether
//! to retry. For a `200 text/event-stream` response this filter holds the
//! headers and buffers the leading heartbeats until the first `data:` line.
//! If that line is a no-sellers error and the retry budget allows, the
//! status becomes 503 so the route's 5xx retry policy tries again; otherwise
//! the held prefix is released unchanged and the rest streams through. A
//! stream held for `MAX_HOLD_SECS` without a decision is also released, so
//! Envoy's stream idle timeout cannot fire while nothing reaches the client.
//!
//! A non-streaming `200 application/json` reply to `POST /v1/messages` is
//! held the same way until its body shows a `"type":"message"` member. A
//! complete body without one is what Claude Code rejects as "JSON but not a
//! Message", so it becomes a 503 and is retried too, within the same budget.
//!
//! An exact thinking-history rejection on a Messages request gets at most
//! one replay, whether it arrives as HTTP 400 or a held first SSE event.
//! Released SSE bodies are observed only for redacted diagnostics.
//!
//! Holding headers while reading the body needs the Wasm filter's
//! `allow_on_headers_stop_iteration: true`; without it Envoy turns the
//! header pause into "stop all iteration" and never delivers the body.

pub mod anthropic_wire;
pub mod classify;
#[cfg(any(test, target_arch = "wasm32"))]
mod diagnostic;
#[cfg(test)]
mod properties;
mod sse;
pub mod stream_observer;
#[cfg(any(test, target_arch = "wasm32"))]
mod stream_policy;
#[cfg(target_arch = "wasm32")]
mod telemetry;
pub mod thinking;

pub mod budget;
pub mod http_translation;

#[cfg(target_arch = "wasm32")]
mod filter {
    //! Each upstream attempt has its own proxy-wasm HttpContext. It buffers
    //! prefixes for classify, applies thinking decisions within RETRY_BUDGET_SECS
    //! and delegates released bytes to the telemetry stream observer.

    use std::time::UNIX_EPOCH;

    use proxy_wasm::traits::{Context, HttpContext};
    use proxy_wasm::types::{Action, LogLevel};

    use crate::anthropic_wire::valid_id;

    use crate::classify::{BodyKind, MAX_HELD_BYTES, Prefix, Verdict, body_kind, classify};
    use crate::http_translation;
    use crate::stream_observer::{Observation, StreamSink};
    use crate::stream_policy::{Hold, Inspection, Outcome, Reason, decide_body, decide_stream};
    use crate::telemetry::Correlation;
    use crate::thinking::{Decision, Phase, Request};

    // Response filters run in reverse order. Lua strips this internal
    // marker before its legacy rules can override a Wasm pass decision.
    const CHECKED: &str = "x-surplus-thinking-checked";

    // `proxy_wasm::main!` defines `_initialize`, which current Rust already
    // links in from the WASI reactor start-up code, so the two collide.
    // Register from a constructor instead: the reactor's `_initialize` runs
    // every `.init_array` entry before Envoy creates any context.
    extern "C" fn register() {
        proxy_wasm::set_log_level(LogLevel::Info);
        proxy_wasm::set_http_context(|_, _| -> Box<dyn HttpContext> { Box::new(Guard::default()) });
    }

    #[used]
    #[unsafe(link_section = ".init_array")]
    static REGISTER: extern "C" fn() = register;

    #[derive(Default)]
    struct Guard {
        started_at: Option<u64>,
        phase: Phase,
        context: Correlation,
        /// Whether this request is a `POST` to the Messages endpoint.
        messages_request: bool,
        /// When this attempt's response headers were paused.
        held_since: Option<u64>,
        stream: Option<StreamSink>,
    }

    impl Guard {
        fn now(&self) -> u64 {
            self.get_current_time()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs())
        }

        fn apply_decision(&self, reason: Reason, decision: Decision) {
            self.context.record_decision(reason, self.phase, decision);
            if decision == Decision::Retry {
                self.set_http_response_header(":status", Some("503"));
            }
        }

        fn request(&self) -> Request {
            http_translation::request(self.messages_request, self.context.attempt, self.started_at)
        }

        fn on_buffered(&mut self, size: usize, done: bool) -> Action {
            let now = self.now();
            let hold = Hold {
                size,
                done,
                since: self.held_since,
            };
            let state = hold.inspect(now);
            let decision = match state {
                Inspection::Wait => return Action::Pause,
                Inspection::Limit => return self.unclassified(),
                Inspection::Read => {
                    let Some(body) = self.read_prefix(size) else {
                        return self.unclassified();
                    };
                    decide_body(self.phase, body_kind(&body), self.request(), now)
                }
            };
            if let Outcome::Report(reason, decision) = decision {
                if self.phase == Phase::Rejected {
                    self.set_http_response_header(CHECKED, Some("1"));
                }
                self.apply_decision(reason, decision);
            }
            self.release()
        }

        fn unclassified(&mut self) -> Action {
            if self.phase == Phase::Rejected {
                self.pass_unclassified()
            } else {
                self.context.warn("passing unclassified buffered response");
                self.release()
            }
        }

        // A partial body cannot rule out an overlap. Suppress the Lua
        // fallback also when the size or hold budget prevented inspection.
        fn pass_unclassified(&mut self) -> Action {
            self.set_http_response_header(CHECKED, Some("1"));
            self.context
                .warn("passing unclassified 400 at inspection limit");
            self.release()
        }

        fn release(&mut self) -> Action {
            self.phase = Phase::Pass;
            Action::Continue
        }

        fn on_released_stream(&mut self, size: usize, end_of_stream: bool) -> Action {
            self.observe_buffered_stream(size, end_of_stream);
            Action::Continue
        }

        fn release_stream(
            &mut self,
            body_size: usize,
            end_of_stream: bool,
            reported: bool,
        ) -> Action {
            self.phase = Phase::ReleasedStream;
            self.stream = Some(StreamSink::new(reported));
            self.observe_buffered_stream(body_size, end_of_stream);
            Action::Continue
        }

        fn observe_buffered_stream(&mut self, body_size: usize, end_of_stream: bool) {
            let mut offset = 0;
            while offset < body_size {
                let requested = (body_size - offset).min(MAX_HELD_BYTES);
                let Some(chunk) = self
                    .get_http_response_body(offset, requested)
                    .filter(|bytes| !bytes.is_empty())
                else {
                    self.context
                        .warn("stopping observation after a stream read failure");
                    self.finish_stream();
                    return;
                };
                let Some(sink) = self.stream.as_mut() else {
                    break;
                };
                if let Some(report) = sink.push(&chunk) {
                    self.record_report(report);
                    return;
                }
                offset += chunk.len();
                if sink.finished() {
                    break;
                }
                if chunk.len() < requested {
                    break;
                }
            }
            if end_of_stream {
                self.finish_stream();
            }
        }

        fn record_report(&self, report: Observation) {
            if report.thinking_history {
                self.context.record_decision(
                    Reason::Thinking,
                    Phase::ReleasedStream,
                    Decision::Pass,
                );
            }
            self.context.record_outcome(report.outcome);
        }

        fn finish_stream(&mut self) {
            if let Some(report) = self.stream.as_mut().and_then(StreamSink::finish) {
                self.record_report(report);
            }
        }

        fn read_prefix(&self, size: usize) -> Option<Vec<u8>> {
            let bytes = self.get_http_response_body(0, size.min(MAX_HELD_BYTES));
            if bytes.is_none() {
                self.context
                    .warn("passing unclassified response after a body read failure");
            }
            bytes
        }

        fn on_held_stream(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            let Some(prefix) = self.read_prefix(body_size) else {
                return self.release();
            };
            let now = self.now();
            let can_hold = Hold {
                size: body_size,
                done: end_of_stream,
                since: self.held_since,
            }
            .inspect(now)
                == Inspection::Wait;
            let verdict = classify(&prefix);
            match decide_stream(verdict, can_hold, self.request(), now) {
                Outcome::Hold => return Action::Pause,
                Outcome::Pass(Some(message)) => {
                    self.context.warn(crate::diagnostic::warning(message))
                }
                Outcome::Pass(None) => {}
                Outcome::Report(reason, decision) => {
                    self.apply_decision(reason, decision);
                    if decision == Decision::Retry {
                        return self.release();
                    }
                }
            }
            self.release_stream(
                body_size,
                end_of_stream,
                verdict == Prefix::Rejection(Verdict::ThinkingHistory),
            )
        }
    }

    impl Context for Guard {}

    impl HttpContext for Guard {
        fn on_http_request_headers(&mut self, _: usize, _: bool) -> Action {
            // `request.time` is when the downstream request began, so it is
            // the same on every attempt: a little-endian i64 of Unix nanos.
            self.started_at = self
                .get_property(vec!["request", "time"])
                .and_then(|bytes| <[u8; 8]>::try_from(bytes.as_slice()).ok())
                .and_then(|nanos| u64::try_from(i64::from_le_bytes(nanos)).ok())
                .map(|nanos| nanos / 1_000_000_000);
            self.context.attempt = self
                .get_http_request_header("x-envoy-attempt-count")
                .and_then(|value| value.parse::<u32>().ok().filter(|n| n.to_string() == value));
            self.context.id = self
                .get_http_request_header("x-request-id")
                .filter(|id| valid_id(id));
            self.messages_request = http_translation::messages_post(
                self.get_http_request_header(":method").as_deref(),
                self.get_http_request_header(":path").as_deref(),
            );
            Action::Continue
        }

        fn on_http_response_headers(&mut self, _: usize, end_of_stream: bool) -> Action {
            let phase = Phase::from_headers(
                self.get_http_response_header(":status").as_deref(),
                &self
                    .get_http_response_header("content-type")
                    .unwrap_or_default(),
                self.messages_request,
            );
            self.phase = phase;
            if phase == Phase::Pass || end_of_stream {
                if let Outcome::Report(reason, decision) =
                    decide_body(phase, BodyKind::Other, self.request(), self.now())
                {
                    self.apply_decision(reason, decision);
                }
                return Action::Continue;
            }
            self.held_since = Some(self.now());
            Action::Pause
        }

        fn on_http_response_body(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            match self.phase {
                Phase::Pass => Action::Continue,
                Phase::ReleasedStream => self.on_released_stream(body_size, end_of_stream),

                Phase::Rejected | Phase::BufferedReply => {
                    self.on_buffered(body_size, end_of_stream)
                }
                Phase::HeldStream => self.on_held_stream(body_size, end_of_stream),
            }
        }

        fn on_log(&mut self) {
            self.finish_stream();
        }
    }
}
