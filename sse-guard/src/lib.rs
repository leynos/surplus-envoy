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
#[cfg(test)]
mod properties;
pub mod stream_observer;
#[cfg(target_arch = "wasm32")]
mod telemetry;
pub mod thinking;

const RETRY_BUDGET_SECS: u64 = 300;

#[cfg(target_arch = "wasm32")]
mod filter {
    //! Each upstream attempt has its own proxy-wasm HttpContext. It buffers
    //! prefixes for classify, applies thinking decisions within RETRY_BUDGET_SECS
    //! and delegates released bytes to the telemetry stream observer.

    use std::time::UNIX_EPOCH;

    use proxy_wasm::traits::{Context, HttpContext};
    use proxy_wasm::types::{Action, LogLevel};

    use crate::classify::{
        JsonVerdict, MAX_HELD_BYTES, MAX_HOLD_SECS, Verdict, classify, classify_json,
        is_messages_path, within_budget,
    };

    use crate::RETRY_BUDGET_SECS;
    use crate::anthropic_wire::{thinking_error, valid_id};
    use crate::telemetry::{Correlation, StreamSink};
    use crate::thinking::{Decision, Phase, Request, retry_thinking};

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

    impl Phase {
        /// Select the response parser before any body bytes are released.
        fn from_headers(status: Option<&str>, content_type: &str, messages: bool) -> Self {
            match status {
                Some("400") if messages => Self::BadRequest,
                Some("200") if content_type.starts_with("text/event-stream") => Self::HeldStream,
                Some("200") if messages && content_type.starts_with("application/json") => {
                    Self::Json
                }
                _ => Self::Pass,
            }
        }
    }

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

        fn apply_decision(&self, reason: &'static str, decision: Decision) {
            self.context.decision(reason, self.phase, decision);
            if decision == Decision::Retry {
                self.set_http_response_header(":status", Some("503"));
            }
        }

        fn apply_thinking_decision(&self, now: u64) -> Decision {
            let request = Request {
                messages: self.messages_request,
                attempt: self.context.attempt,
                started: self.started_at,
            };
            let decision = retry_thinking(self.phase, request, now);
            self.apply_decision("thinking_history", decision);
            decision
        }

        fn on_bad_request(&mut self, size: usize, done: bool) -> Action {
            if size > MAX_HELD_BYTES || !within_budget(self.held_since, self.now(), MAX_HOLD_SECS) {
                return self.pass_unclassified();
            }
            if !done {
                return if size == MAX_HELD_BYTES {
                    self.pass_unclassified()
                } else {
                    Action::Pause
                };
            }
            let Some(body) = self.get_http_response_body(0, size) else {
                return self.pass_unclassified();
            };
            if thinking_error(&body) {
                // Lua consumes this marker before applying its legacy 400
                // rules. Extra error fields must never override our decision.
                self.set_http_response_header(CHECKED, Some("1"));
                self.apply_thinking_decision(self.now());
            }
            self.release()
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

        fn apply_legacy_decision(&self, reason: &'static str, now: u64) -> Decision {
            let decision = if within_budget(self.started_at, now, RETRY_BUDGET_SECS) {
                Decision::Retry
            } else {
                Decision::Pass
            };
            self.apply_decision(reason, decision);
            decision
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
                let chunk = self
                    .get_http_response_body(offset, requested)
                    .unwrap_or_default();
                if chunk.is_empty() {
                    break;
                }
                let Some(sink) = self.stream.as_mut() else {
                    break;
                };
                sink.push(&chunk, &self.context);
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

        fn finish_stream(&mut self) {
            if let Some(sink) = self.stream.as_mut() {
                sink.finish(&self.context);
            }
        }

        fn wait_for_prefix(&mut self) -> Action {
            if within_budget(self.held_since, self.now(), MAX_HOLD_SECS) {
                Action::Pause
            } else {
                self.context
                    .warn("releasing Surplus response held too long without a decision");
                self.release()
            }
        }

        fn on_held_stream(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            let prefix = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            let verdict = classify(&prefix);
            let decision = self.decide_stream(verdict, body_size, end_of_stream);
            match decision {
                None => Action::Pause,
                Some(Decision::Retry) => self.release(),
                Some(Decision::Pass) => self.release_stream(
                    body_size,
                    end_of_stream,
                    verdict == Verdict::ThinkingHistory,
                ),
            }
        }

        fn decide_stream(
            &self,
            verdict: Verdict,
            body_size: usize,
            end_of_stream: bool,
        ) -> Option<Decision> {
            let now = self.now();
            match verdict {
                Verdict::NeedMore if !end_of_stream && body_size < MAX_HELD_BYTES => {
                    if within_budget(self.held_since, now, MAX_HOLD_SECS) {
                        return None;
                    }
                    self.context
                        .warn("releasing stream held too long without an event");
                }
                Verdict::NoSellers => return Some(self.apply_legacy_decision("no_sellers", now)),
                Verdict::RejectedContent => {
                    return Some(self.apply_legacy_decision("rejected_content", now));
                }
                Verdict::RejectedWithoutReason => {
                    return Some(self.apply_legacy_decision("unexplained_422", now));
                }
                Verdict::ThinkingHistory => return Some(self.apply_thinking_decision(now)),
                Verdict::OtherError => self.context.warn("passing stream error through"),
                Verdict::Unrecognised => self
                    .context
                    .warn("passing stream with an unrecognised first event"),
                Verdict::NeedMore | Verdict::Pass => {}
            }
            Some(Decision::Pass)
        }

        fn on_json_body(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            let prefix = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            match classify_json(&prefix, end_of_stream) {
                JsonVerdict::NeedMore => self.wait_for_prefix(),
                JsonVerdict::NotAMessage if thinking_error(&prefix) => {
                    self.apply_thinking_decision(self.now());
                    self.release()
                }
                JsonVerdict::NotAMessage => {
                    self.apply_legacy_decision("non_message", self.now());
                    self.release()
                }
                JsonVerdict::Pass => self.release(),
            }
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
            self.messages_request = self.get_http_request_header(":method").as_deref()
                == Some("POST")
                && self
                    .get_http_request_header(":path")
                    .is_some_and(|path| is_messages_path(&path));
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
                if phase == Phase::Json {
                    self.apply_legacy_decision("non_message", self.now());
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
                Phase::BadRequest => self.on_bad_request(body_size, end_of_stream),
                Phase::Json => self.on_json_body(body_size, end_of_stream),
                Phase::HeldStream => self.on_held_stream(body_size, end_of_stream),
            }
        }

        fn on_log(&mut self) {
            self.finish_stream();
        }
    }
}
