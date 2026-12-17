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
//! Holding headers while reading the body needs the Wasm filter's
//! `allow_on_headers_stop_iteration: true`; without it Envoy turns the
//! header pause into "stop all iteration" and never delivers the body.

pub mod classify;

#[cfg(target_arch = "wasm32")]
mod filter {
    use std::time::UNIX_EPOCH;

    use proxy_wasm::hostcalls;
    use proxy_wasm::traits::{Context, HttpContext};
    use proxy_wasm::types::{Action, LogLevel};

    use crate::classify::{
        JsonVerdict, MAX_HELD_BYTES, MAX_HOLD_SECS, Verdict, classify, classify_json,
        first_data_line, is_error_event, is_messages_path, within_budget,
    };

    /// Stop retrying no-sellers failures after this many seconds, so one more
    /// attempt of a few minutes still ends inside Claude Code's ten-minute
    /// request timeout.
    const RETRY_BUDGET_SECS: u64 = 300;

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
        holding: bool,
        /// Whether the held response is a non-streaming JSON reply rather
        /// than an event stream.
        holding_json: bool,
        /// Whether this request is a `POST` to the Messages endpoint.
        messages_request: bool,
        /// When this attempt's response headers were paused.
        held_since: Option<u64>,
        /// Whether an error after release has been logged; one is enough.
        logged_late_error: bool,
    }

    impl Guard {
        fn now(&self) -> u64 {
            self.get_current_time()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs())
        }

        /// Log the first error event that arrives after the stream was
        /// released. By then the status has gone, so it cannot be retried,
        /// but the log records the exact shape for a future rule.
        fn log_late_error(&mut self, body_size: usize) {
            if self.logged_late_error || body_size == 0 {
                return;
            }
            let chunk = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            if is_error_event(&chunk) {
                self.logged_late_error = true;
                warn(&format!(
                    "Surplus stream failed after release: {}",
                    shown(&chunk)
                ));
            }
        }

        fn release(&mut self) -> Action {
            self.holding = false;
            self.holding_json = false;
            Action::Continue
        }

        /// Make a reply that is not a Message retryable, within the budget.
        fn retry_not_a_message(&mut self, body: &[u8]) {
            if within_budget(self.started_at, self.now(), RETRY_BUDGET_SECS) {
                warn(&format!(
                    "retrying Surplus JSON reply that is not a Message: {}",
                    shown(body)
                ));
                self.set_http_response_header(":status", Some("503"));
            } else {
                warn(&format!(
                    "passing Surplus JSON reply that is not a Message through: retry budget spent: {}",
                    shown(body)
                ));
            }
        }

        fn on_json_body(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            let prefix = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            match classify_json(&prefix, end_of_stream) {
                JsonVerdict::NeedMore => {
                    if within_budget(self.held_since, self.now(), MAX_HOLD_SECS) {
                        Action::Pause
                    } else {
                        warn("releasing Surplus JSON reply held too long without a decision");
                        self.release()
                    }
                }
                JsonVerdict::NotAMessage => {
                    self.retry_not_a_message(&prefix);
                    self.release()
                }
                JsonVerdict::Pass => self.release(),
            }
        }
    }

    /// The first 300 bytes of `bytes`, for a log line.
    fn shown(bytes: &[u8]) -> String {
        // One log line per event: newlines would split it in the journal.
        String::from_utf8_lossy(&bytes[..bytes.len().min(300)]).replace('\n', "\\n")
    }

    fn warn(message: &str) {
        // Logging must never fail the request.
        let _ = hostcalls::log(LogLevel::Warn, message);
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
            self.messages_request = self.get_http_request_header(":method").as_deref()
                == Some("POST")
                && self
                    .get_http_request_header(":path")
                    .is_some_and(|path| is_messages_path(&path));
            Action::Continue
        }

        fn on_http_response_headers(&mut self, _: usize, end_of_stream: bool) -> Action {
            let is_ok = self.get_http_response_header(":status").as_deref() == Some("200");
            let content_type = self.get_http_response_header("content-type");
            let is_stream = is_ok
                && content_type
                    .as_deref()
                    .is_some_and(|value| value.starts_with("text/event-stream"));
            let is_json_reply = is_ok
                && self.messages_request
                && content_type
                    .as_deref()
                    .is_some_and(|value| value.starts_with("application/json"));
            if is_json_reply && end_of_stream {
                // An empty body is not a Message either.
                self.retry_not_a_message(b"");
                return Action::Continue;
            }
            if !(is_stream || is_json_reply) || end_of_stream {
                return Action::Continue;
            }
            self.holding = true;
            self.holding_json = is_json_reply;
            self.held_since = Some(self.now());
            Action::Pause
        }

        fn on_http_response_body(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            if !self.holding {
                self.log_late_error(body_size);
                return Action::Continue;
            }
            if self.holding_json {
                return self.on_json_body(body_size, end_of_stream);
            }
            let prefix = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            match classify(&prefix) {
                Verdict::NeedMore if !end_of_stream && body_size < MAX_HELD_BYTES => {
                    if within_budget(self.held_since, self.now(), MAX_HOLD_SECS) {
                        Action::Pause
                    } else {
                        warn("releasing Surplus stream held too long without an event");
                        self.release()
                    }
                }
                retryable @ (Verdict::NoSellers
                | Verdict::RejectedContent
                | Verdict::RejectedWithoutReason) => {
                    let what = match retryable {
                        Verdict::NoSellers => "found no available sellers",
                        Verdict::RejectedContent => "rejected list-form message content",
                        _ => "was rejected upstream with an unexplained 422",
                    };
                    if within_budget(self.started_at, self.now(), RETRY_BUDGET_SECS) {
                        warn(&format!("retrying Surplus stream that {what}"));
                        self.set_http_response_header(":status", Some("503"));
                    } else {
                        warn(&format!(
                            "passing Surplus stream that {what} through: retry budget spent"
                        ));
                    }
                    self.release()
                }
                Verdict::OtherError => {
                    warn(&format!(
                        "passing Surplus stream error through: {}",
                        shown(first_data_line(&prefix).unwrap_or(&prefix))
                    ));
                    self.release()
                }
                Verdict::Unrecognised => {
                    warn(&format!(
                        "passing Surplus stream with an unrecognised first event: {}",
                        shown(first_data_line(&prefix).unwrap_or(&prefix))
                    ));
                    self.release()
                }
                Verdict::NeedMore | Verdict::Pass => self.release(),
            }
        }
    }
}
