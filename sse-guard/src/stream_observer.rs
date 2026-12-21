//! Bounded observation of a response stream after Envoy has released it.
//! The Wasm stream sink correlates a complete, error or incomplete outcome
//! with a request ID. It logs no response excerpts.

use crate::anthropic_wire::decode_event;
use crate::response::EventKind;

#[cfg(test)]
const MAX_LINE_BYTES: usize = crate::buffering::MAX_HELD_BYTES;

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

/// Consume framed events without holding the downstream response.
#[derive(Default)]
pub struct StreamObserver {
    decoder: crate::sse::Decoder,
    finished: bool,
}

impl StreamObserver {
    #[must_use]
    pub const fn is_finished(&self) -> bool {
        self.finished
    }

    pub fn push(&mut self, bytes: &[u8]) -> Option<Observation> {
        if self.finished {
            return None;
        }
        bytes
            .iter()
            .filter_map(|&b| self.decoder.accept(b))
            .find_map(terminal)
            .map(|(outcome, thinking)| {
                self.finished = true;
                Observation {
                    outcome,
                    thinking_history: thinking,
                }
            })
    }

    pub fn finish(&mut self) -> Option<Observation> {
        (!self.finished).then(|| self.complete(StreamOutcome::Incomplete, false))
    }

    #[cfg(test)]
    fn retained_bytes(&self) -> usize {
        self.decoder.retained_bytes()
    }

    fn complete(&mut self, outcome: StreamOutcome, thinking_history: bool) -> Observation {
        self.finished = true;
        Observation {
            outcome,
            thinking_history,
        }
    }
}

fn terminal(event: crate::sse::Event) -> Option<(StreamOutcome, bool)> {
    let kind = decode_event(&event);
    if event.error || matches!(kind, EventKind::Error | EventKind::Thinking) {
        return Some((StreamOutcome::Error, kind == EventKind::Thinking));
    }
    (kind == EventKind::Stop).then_some((StreamOutcome::Complete, false))
}

/// Suppress duplicate rejection diagnostics without changing the outcome.
#[derive(Default)]
pub struct StreamSink {
    observer: StreamObserver,
    reported: bool,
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
    pub fn push(&mut self, bytes: &[u8]) -> Option<Observation> {
        let mut report = self.observer.push(bytes)?;
        report.thinking_history &= !self.reported;
        Some(report)
    }
    pub fn finish(&mut self) -> Option<Observation> {
        self.observer.finish()
    }
}

#[cfg(test)]
mod tests {
    //! Check terminal event framing and bounded observation across chunks.
    use super::*;

    #[test]
    fn header_only_stream_has_one_incomplete_report() {
        let mut sink = StreamSink::new(false);
        assert_eq!(sink.finish().unwrap().outcome, StreamOutcome::Incomplete);
        assert_eq!(sink.finish(), None);
    }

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

    #[rstest::rstest]
    #[case::stop("data: {\"type\":\"message_stop\"}")]
    #[case::error("event: error\ndata: {\"type\":\"error\"}")]
    fn truncated_events_need_a_blank_delimiter(#[case] field: &str) {
        for suffix in ["", "\n", "\r\n"] {
            assert_incomplete(&format!("{field}{suffix}"));
        }
    }

    fn assert_incomplete(wire: &str) {
        let mut observer = StreamObserver::default();
        assert_eq!(observer.push(wire.as_bytes()), None);
        assert_eq!(
            observer.finish(),
            Some(Observation {
                outcome: StreamOutcome::Incomplete,
                thinking_history: false
            })
        );
        assert_eq!(observer.finish(), None);
    }

    #[test]
    fn split_error_event_keeps_thinking_classification() {
        let stream = b"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"The `reasoning_content` in the thinking mode must be passed back to the API.\"}}\n\n";
        let mut observer = StreamSink::new(false);
        let mut actual = None;
        let padded = [
            b"data: ".as_slice(),
            &vec![b' '; 16384],
            &stream[b"event: error\ndata: ".len()..],
        ]
        .concat();
        let already_reported = StreamSink::new(true).push(&padded).unwrap();
        assert_eq!(already_reported.outcome, StreamOutcome::Error);
        assert!(!already_reported.thinking_history);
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

    #[rstest::rstest]
    #[case::start("event: message_start\n\ndata: {}\n\n")]
    #[case::missing_data("event: message_stop\n\n")]
    #[case::extra_data("data: {\"type\":\"message_stop\"}\ndata: garbage\n\n")]
    fn incomplete_payloads_at_teardown(#[case] wire: &str) {
        assert_incomplete(wire);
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
}
