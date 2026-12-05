//! Envoy upstream HTTP filter that makes Surplus "No available sellers"
//! stream failures retryable.
//!
//! Upstream filters run on every attempt, before the router decides whether
//! to retry. For a `200 text/event-stream` response this filter holds the
//! headers and buffers the leading heartbeats until the first `data:` line.
//! If that line is a no-sellers error and the retry budget allows, the
//! status becomes 503 so the route's 5xx retry policy tries again; otherwise
//! the held prefix is released unchanged and the rest streams through.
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

    use crate::classify::{MAX_HELD_BYTES, Verdict, classify, within_budget};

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
    }

    impl Guard {
        fn now(&self) -> u64 {
            self.get_current_time()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| elapsed.as_secs())
        }

        fn release(&mut self) -> Action {
            self.holding = false;
            Action::Continue
        }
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
            Action::Continue
        }

        fn on_http_response_headers(&mut self, _: usize, end_of_stream: bool) -> Action {
            let is_stream = self.get_http_response_header(":status").as_deref() == Some("200")
                && self
                    .get_http_response_header("content-type")
                    .is_some_and(|value| value.starts_with("text/event-stream"));
            if !is_stream || end_of_stream {
                return Action::Continue;
            }
            self.holding = true;
            Action::Pause
        }

        fn on_http_response_body(&mut self, body_size: usize, end_of_stream: bool) -> Action {
            if !self.holding {
                return Action::Continue;
            }
            let prefix = self
                .get_http_response_body(0, body_size.min(MAX_HELD_BYTES))
                .unwrap_or_default();
            match classify(&prefix) {
                Verdict::NeedMore if !end_of_stream && body_size < MAX_HELD_BYTES => Action::Pause,
                Verdict::NoSellers
                    if within_budget(self.started_at, self.now(), RETRY_BUDGET_SECS) =>
                {
                    warn("retrying Surplus stream that found no available sellers");
                    self.set_http_response_header(":status", Some("503"));
                    self.release()
                }
                Verdict::NoSellers => {
                    warn("passing Surplus no-sellers stream through: retry budget spent");
                    self.release()
                }
                Verdict::Pass if prefix.windows(7).any(|w| w == b"\"error\"") => {
                    let shown = &prefix[..prefix.len().min(300)];
                    warn(&format!(
                        "passing Surplus stream error through: {}",
                        String::from_utf8_lossy(shown)
                    ));
                    self.release()
                }
                Verdict::NeedMore | Verdict::Pass => self.release(),
            }
        }
    }
}
