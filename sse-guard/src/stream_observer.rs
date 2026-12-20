//! Bounded observation of a response stream after Envoy has released it.
//! The Wasm stream sink correlates a complete, error or incomplete outcome
//! with a request ID. It logs no response excerpts.

use serde_json::Value;

const MAX_LINE_BYTES: usize = crate::classify::MAX_HELD_BYTES;

/// A redacted conclusion about a released stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamOutcome {
    Complete,
    Error,
    Incomplete,
}

impl StreamOutcome {
    /// Stable value for the structured proxy diagnostic.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Error => "error",
            Self::Incomplete => "incomplete",
        }
    }
}

/// One terminal observation, with the specific rejection retained for logging.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation {
    pub outcome: StreamOutcome,
    pub thinking_history: bool,
}

/// Incrementally reads SSE lines while retaining no more than one bounded line.
#[derive(Default)]
pub struct StreamObserver {
    line: Vec<u8>,
    overlong_line: bool,
    error_event: bool,
    pending_stop: bool,
    data_seen: bool,
    finished: bool,
}

impl StreamObserver {
    /// Whether a terminal outcome has already been returned.
    #[must_use]
    pub const fn is_finished(&self) -> bool {
        self.finished
    }

    /// Consume bytes without delaying or changing the response body.
    pub fn push(&mut self, bytes: &[u8]) -> Option<Observation> {
        if self.finished {
            return None;
        }
        bytes.iter().find_map(|&byte| self.accept_byte(byte))
    }

    fn accept_byte(&mut self, byte: u8) -> Option<Observation> {
        match byte {
            b'\n' => return self.finish_line(),
            _ if self.overlong_line => {}
            _ if self.line.len() < MAX_LINE_BYTES => self.line.push(byte),
            _ => {
                self.overlong_line = true;
                self.line.clear();
            }
        }
        None
    }

    /// Finish after downstream EOF or filter teardown.
    pub fn finish(&mut self) -> Option<Observation> {
        if self.finished {
            return None;
        }
        if !self.line.is_empty() || self.overlong_line {
            if let Some(observation) = self.process_line() {
                return Some(observation);
            }
            self.line.clear();
            self.overlong_line = false;
        }
        let outcome = if self.error_event {
            StreamOutcome::Error
        } else {
            StreamOutcome::Incomplete
        };
        Some(self.complete(outcome, false))
    }

    /// Current retained bytes, exposed for the boundedness regression test.
    #[cfg(test)]
    fn retained_bytes(&self) -> usize {
        self.line.len()
    }

    fn finish_line(&mut self) -> Option<Observation> {
        if self.overlong_line {
            self.overlong_line = false;
            self.pending_stop = false;
            self.line.clear();
            return None;
        }
        let observation = self.process_line();
        self.line.clear();
        observation
    }

    fn process_line(&mut self) -> Option<Observation> {
        let line = self.line.strip_suffix(b"\r").unwrap_or(&self.line);
        if line.is_empty() {
            self.data_seen = false;
            if self.error_event {
                return Some(self.complete(StreamOutcome::Error, false));
            }
            return self
                .pending_stop
                .then(|| self.complete(StreamOutcome::Complete, false));
        }
        if let Some(value) = line.strip_prefix(b"event:") {
            self.error_event = value.trim_ascii() == b"error";
            return None;
        }
        let data = line.strip_prefix(b"data:")?;
        // A second data field changes the event payload. It cannot confirm
        // a terminal object parsed from the first line alone.
        if self.data_seen {
            self.pending_stop = false;
            return None;
        }
        self.data_seen = true;
        let data = data.strip_prefix(b" ").unwrap_or(data);
        let Ok(value) = serde_json::from_slice::<Value>(data) else {
            return None;
        };
        match value["type"].as_str() {
            Some("message_stop") => {
                self.pending_stop = true;
                None
            }
            Some("error") => Some(self.complete(
                StreamOutcome::Error,
                crate::anthropic_wire::thinking_envelope(&value),
            )),
            _ => None,
        }
    }

    fn complete(&mut self, outcome: StreamOutcome, thinking_history: bool) -> Observation {
        self.finished = true;
        Observation {
            outcome,
            thinking_history,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_terminal_event_reports_complete_once() {
        let stream = b"event: message_start\ndata: {\"type\":\"message_start\"}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let mut observer = StreamObserver::default();
        let mut actual = None;
        for byte in stream {
            actual = observer.push(std::slice::from_ref(byte)).or(actual);
        }
        assert_eq!(
            actual,
            Some(Observation {
                outcome: StreamOutcome::Complete,
                thinking_history: false,
            })
        );
        assert_eq!(observer.finish(), None);
    }

    #[test]
    fn truncated_stop_needs_a_blank_delimiter() {
        for suffix in ["", "\n", "\r\n", "\ndata: garbage\n\n"] {
            let mut observer = StreamObserver::default();
            let event = format!("data: {{\"type\":\"message_stop\"}}{suffix}");
            assert!(observer.push(event.as_bytes()).is_none());
            assert_eq!(
                observer.finish().unwrap().outcome,
                StreamOutcome::Incomplete
            );
        }
    }

    #[test]
    fn split_error_event_keeps_thinking_classification() {
        let stream = b"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"The `reasoning_content` in the thinking mode must be passed back to the API.\"}}\n\n";
        let mut observer = StreamObserver::default();
        let mut actual = None;
        let padded = [
            b"data: ".as_slice(),
            &vec![b' '; 16384],
            &stream[b"event: error\ndata: ".len()..],
        ]
        .concat();
        for byte in padded.chunks(3) {
            actual = observer.push(byte).or(actual);
        }
        assert_eq!(
            actual,
            Some(Observation {
                outcome: StreamOutcome::Error,
                thinking_history: true,
            })
        );
    }

    #[test]
    fn teardown_without_terminal_event_reports_incomplete_once() {
        let mut observer = StreamObserver::default();
        assert_eq!(observer.push(b"event: message_start\n\ndata: {}\n\n"), None);
        assert_eq!(
            observer.finish(),
            Some(Observation {
                outcome: StreamOutcome::Incomplete,
                thinking_history: false,
            })
        );
        assert_eq!(observer.finish(), None);
    }

    #[test]
    fn overlong_line_is_discarded_and_later_terminal_event_is_seen() {
        let mut observer = StreamObserver::default();
        let overlong = vec![b'x'; MAX_LINE_BYTES + 10];
        assert_eq!(observer.push(&overlong), None);
        assert!(observer.retained_bytes() <= MAX_LINE_BYTES);
        assert_eq!(
            observer.push(b"\n\ndata: {\"type\":\"message_stop\"}\n\n"),
            Some(Observation {
                outcome: StreamOutcome::Complete,
                thinking_history: false,
            })
        );
    }

    #[test]
    fn message_stop_event_name_without_data_is_not_completion() {
        let mut observer = StreamObserver::default();
        assert_eq!(observer.push(b"event: message_stop\n\n"), None);
        assert_eq!(
            observer.finish(),
            Some(Observation {
                outcome: StreamOutcome::Incomplete,
                thinking_history: false,
            })
        );
    }
}
