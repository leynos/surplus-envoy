//! Bounded observation of a response stream after Envoy has released it.
//! The Wasm stream sink correlates a complete, error or incomplete outcome
//! with a request ID. The only response text it keeps is an error type that
//! passes `ErrorType`'s identifier check.

use crate::anthropic_wire::{decode_event, error_type};
use crate::response::{ErrorType, EventKind};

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation {
    pub outcome: StreamOutcome,
    /// Set for `StreamOutcome::Error` only.
    pub error_type: Option<ErrorType>,
    pub thinking_history: bool,
}

impl Observation {
    const fn without_error(outcome: StreamOutcome) -> Self {
        Self {
            outcome,
            error_type: None,
            thinking_history: false,
        }
    }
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
            .inspect(|_| self.finished = true)
    }

    pub fn finish(&mut self) -> Option<Observation> {
        if self.finished {
            return None;
        }
        self.finished = true;
        Some(Observation::without_error(StreamOutcome::Incomplete))
    }

    #[cfg(test)]
    fn retained_bytes(&self) -> usize {
        self.decoder.retained_bytes()
    }
}

fn terminal(event: crate::sse::Event) -> Option<Observation> {
    let kind = decode_event(&event);
    if event.error || matches!(kind, EventKind::Error | EventKind::Thinking) {
        return Some(Observation {
            outcome: StreamOutcome::Error,
            error_type: Some(error_type(&event)),
            thinking_history: kind == EventKind::Thinking,
        });
    }
    (kind == EventKind::Stop).then(|| Observation::without_error(StreamOutcome::Complete))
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
            Some(Observation::without_error(StreamOutcome::Complete))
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
            Some(Observation::without_error(StreamOutcome::Incomplete))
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
                error_type: Some(ErrorType::Identifier("invalid_request_error".into())),
                thinking_history: true,
            })
        );
    }

    #[rstest::rstest]
    #[case::typed(
        r#"{"type":"error","error":{"type":"api_error","message":"secret"}}"#,
        "api_error"
    )]
    #[case::prose(r#"{"type":"error","error":{"type":"some secret"}}"#, "<redacted>")]
    #[case::untyped(r#"{"type":"error","error":{"message":"secret"}}"#, "<missing>")]
    #[case::string_error(r#"{"type":"error","error":"secret"}"#, "<missing>")]
    #[case::not_a_string(r#"{"type":"error","error":{"type":500}}"#, "<missing>")]
    #[case::plain_text("secret", "<missing>")]
    #[case::malformed(r#"{"error":{"type":"api_error""#, "<missing>")]
    fn error_after_release_reports_only_its_type(#[case] data: &str, #[case] logged: &str) {
        let wire =
            format!("data: {{\"type\":\"message_start\"}}\n\nevent: error\ndata: {data}\n\n");
        let report = StreamObserver::default()
            .push(wire.as_bytes())
            .expect("an error event should end observation");
        assert_eq!(report.outcome, StreamOutcome::Error);
        let error_type = report
            .error_type
            .expect("an error outcome should carry an error type");
        assert_eq!(error_type.as_str(), logged);
    }

    /// The decoder keeps the first data line of an oversized event, so that
    /// line alone must not supply the type.
    #[test]
    fn oversized_error_does_not_report_a_type_from_its_kept_data() {
        let wire = format!(
            "event: error\ndata: {}\ndata: {}\n\n",
            r#"{"type":"error","error":{"type":"api_error"}}"#,
            "x".repeat(MAX_LINE_BYTES + 1)
        );
        let report = StreamObserver::default()
            .push(wire.as_bytes())
            .expect("an oversized error event should still end observation");
        assert_eq!(report.outcome, StreamOutcome::Error);
        assert_eq!(report.error_type, Some(ErrorType::Missing));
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
            Some(Observation::without_error(StreamOutcome::Complete))
        );
    }
}
