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

pub mod classify;
pub mod stream_observer;
pub mod thinking;

const RETRY_BUDGET_SECS: u64 = 300;

#[cfg(target_arch = "wasm32")]
mod filter {
    use std::time::UNIX_EPOCH;

    use proxy_wasm::hostcalls;
    use proxy_wasm::traits::{Context, HttpContext};
    use proxy_wasm::types::{Action, LogLevel};

    use crate::classify::{
        JsonVerdict, MAX_HELD_BYTES, MAX_HOLD_SECS, Verdict, classify, classify_json,
        is_messages_path, within_budget,
    };

    use crate::RETRY_BUDGET_SECS;
    use crate::stream_observer::{Observation, StreamObserver};
    use crate::thinking::{retry_thinking, thinking_error, valid_id};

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

    #[derive(Default, PartialEq, Eq, Clone, Copy)]
    enum Phase {
        #[default]
        Pass,
        BadRequest,
        Json,
        HeldStream,
        ReleasedStream,
    }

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
        attempt: Option<String>,
        request_id: Option<String>,
        /// Whether this request is a `POST` to the Messages endpoint.
        messages_request: bool,
        /// When this attempt's response headers were paused.
        held_since: Option<u64>,
        stream_observer: Option<StreamObserver>,
        thinking_history_reported: bool,
    }

    impl Guard {
        fn now(&self) -> u64 {
            self.get_current_time()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs())
        }

        fn thinking(&self) {
            let phase = match self.phase {
                Phase::BadRequest => "http_400",
                Phase::HeldStream => "held_sse",
                Phase::ReleasedStream => "released_sse",
                Phase::Json => "http_200",
                Phase::Pass => return,
            };
            let retry = self.phase != Phase::ReleasedStream
                && retry_thinking(
                    self.messages_request,
                    self.attempt.as_deref(),
                    self.started_at,
                    self.now(),
                );
            let decision = if retry { "retry" } else { "pass" };
            let id = self.request_id.as_deref().unwrap_or("unknown");
            warn(&format!(
                "Surplus thinking_history phase={phase} decision={decision} request_id={id}"
            ));
            if retry {
                self.set_http_response_header(":status", Some("503"));
            }
        }

        fn on_bad_request(&mut self, size: usize, done: bool) -> Action {
            if size > MAX_HELD_BYTES || !within_budget(self.held_since, self.now(), MAX_HOLD_SECS) {
                return self.release();
            }
            if !done && size < MAX_HELD_BYTES {
                return Action::Pause;
            }
            if done
                && self
                    .get_http_response_body(0, size)
                    .is_some_and(|body| thinking_error(&body))
            {
                // Lua consumes this marker before applying its legacy 400
                // rules. Extra error fields must never override our decision.
                self.set_http_response_header("x-surplus-thinking-checked", Some("1"));
                self.thinking();
            }
            self.release()
        }

        fn release(&mut self) -> Action {
            self.phase = Phase::Pass;
            Action::Continue
        }

        /// Make a reply that is not a Message retryable, within the budget.
        fn retry_not_a_message(&mut self) {
            if within_budget(self.started_at, self.now(), RETRY_BUDGET_SECS) {
                warn("retrying Surplus JSON reply that is not a Message");
                self.set_http_response_header(":status", Some("503"));
            } else {
                warn("passing non-Message JSON through: retry budget spent");
            }
        }

        fn on_released_stream(&mut self, size: usize, end_of_stream: bool) -> Action {
            self.observe_buffered_stream(size, end_of_stream);
            Action::Continue
        }

        fn release_stream(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            self.phase = Phase::ReleasedStream;
            self.stream_observer = Some(StreamObserver::default());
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
                let observation = self
                    .stream_observer
                    .as_mut()
                    .and_then(|observer| observer.push(&chunk));
                self.report_stream_outcome(observation);
                offset += chunk.len();
                if self
                    .stream_observer
                    .as_ref()
                    .is_some_and(StreamObserver::is_finished)
                {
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
            let observation = self
                .stream_observer
                .as_mut()
                .and_then(StreamObserver::finish);
            self.report_stream_outcome(observation);
        }

        fn report_stream_outcome(&mut self, observation: Option<Observation>) {
            let Some(observation) = observation else {
                return;
            };
            if observation.thinking_history && !self.thinking_history_reported {
                self.thinking();
            }
            let request_id = self.request_id.as_deref().unwrap_or("unknown");
            let message = format!(
                "Surplus stream_outcome result={} request_id={request_id}",
                observation.outcome.as_str()
            );
            if observation.outcome == crate::stream_observer::StreamOutcome::Complete {
                info(&message);
            } else {
                warn(&message);
            }
        }

        fn wait_for_prefix(&mut self) -> Action {
            if within_budget(self.held_since, self.now(), MAX_HOLD_SECS) {
                Action::Pause
            } else {
                warn("releasing Surplus response held too long without a decision");
                self.release()
            }
        }

        fn retry_seller_error(&mut self, what: &str) {
            if within_budget(self.started_at, self.now(), RETRY_BUDGET_SECS) {
                warn(&format!("retrying Surplus stream that {what}"));
                self.set_http_response_header(":status", Some("503"));
            } else {
                warn(&format!(
                    "passing Surplus stream that {what} through: retry budget spent"
                ));
            }
        }

        fn on_held_stream(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            let prefix = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            match classify(&prefix) {
                Verdict::NeedMore if !end_of_stream && body_size < MAX_HELD_BYTES => {
                    if within_budget(self.held_since, self.now(), MAX_HOLD_SECS) {
                        return Action::Pause;
                    }
                    warn("releasing Surplus response held too long without an event");
                }
                Verdict::NoSellers => self.retry_seller_error("found no available sellers"),
                Verdict::RejectedContent => {
                    self.retry_seller_error("rejected list-form message content")
                }
                Verdict::RejectedWithoutReason => {
                    self.retry_seller_error("was rejected upstream with an unexplained 422")
                }
                Verdict::ThinkingHistory => {
                    self.thinking();
                    self.thinking_history_reported = true;
                }
                Verdict::OtherError => warn("passing Surplus stream error through"),
                Verdict::Unrecognised => {
                    warn("passing Surplus stream with an unrecognised first event")
                }
                Verdict::NeedMore | Verdict::Pass => {}
            }
            if self.get_http_response_header(":status").as_deref() == Some("503") {
                self.release()
            } else {
                self.release_stream(body_size, end_of_stream)
            }
        }

        fn on_json_body(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            let prefix = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            match classify_json(&prefix, end_of_stream) {
                JsonVerdict::NeedMore => self.wait_for_prefix(),
                JsonVerdict::NotAMessage if thinking_error(&prefix) => {
                    self.thinking();
                    self.release()
                }
                JsonVerdict::NotAMessage => {
                    self.retry_not_a_message();
                    self.release()
                }
                JsonVerdict::Pass => self.release(),
            }
        }
    }

    fn warn(message: &str) {
        // Logging must never fail the request.
        let _ = hostcalls::log(LogLevel::Warn, message);
    }

    fn info(message: &str) {
        let _ = hostcalls::log(LogLevel::Info, message);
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
            self.attempt = self.get_http_request_header("x-envoy-attempt-count");
            self.request_id = self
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
            if phase == Phase::Pass || end_of_stream {
                if phase == Phase::Json {
                    self.retry_not_a_message();
                }
                return Action::Continue;
            }
            self.phase = phase;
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
