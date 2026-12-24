//! Recognize a complete Anthropic thinking-history rejection in JSON or
//! an SSE data field. The filter uses thinking_error for buffered bodies.
//! The prefix classifier and released-stream observer share thinking_envelope.

use crate::buffering::MAX_HELD_BYTES;
use crate::response::{BodyKind, ErrorType, EventKind, Prefix, Verdict, classify_event};

/// Text that marks a stream which failed before any seller produced output.
const NO_SELLERS: &[u8] = b"No available sellers";

/// Texts that together mark a backend that rejected list-form message
/// `content`. Other backends accept the same request, so it is worth
/// retrying. Surplus sends this either as a 400, which the Lua filter
/// handles, or as the first event of a 200 stream, handled here.
const REJECTED_CONTENT: [&[u8]; 2] = [b"string_type", b"Input should be a valid string"];

/// Texts that together mark a backend that refused the request with an
/// unexplained 422. Surplus reports it as "upstream rejected the request
/// (HTTP 422 Unprocessable Entity) without a reason"; the same request
/// succeeds on another backend, so it is worth retrying. Like the content
/// rejection, it arrives either as a 400 (the Lua filter) or as the first
/// event of a 200 stream (here).
const REJECTED_WITHOUT_REASON: [&[u8]; 2] = [b"HTTP 422 Unprocessable Entity", b"without a reason"];

/// A complete SSE data field. Some older sellers send plain text here.
struct FirstEvent<'a>(&'a [u8]);

impl FirstEvent<'_> {
    fn contains(&self, marker: &[u8]) -> bool {
        self.0.windows(marker.len()).any(|window| window == marker)
    }

    fn classify_legacy(&self) -> Prefix {
        if self.contains(NO_SELLERS) {
            Prefix::Rejection(Verdict::NoSellers)
        } else if REJECTED_CONTENT.iter().all(|text| self.contains(text)) {
            Prefix::Rejection(Verdict::RejectedContent)
        } else if REJECTED_WITHOUT_REASON
            .iter()
            .all(|text| self.contains(text))
        {
            Prefix::Rejection(Verdict::RejectedWithoutReason)
        } else if is_error_event(self.0) {
            Prefix::Rejection(Verdict::OtherError)
        } else if has_type(self.0, b"message_start") || has_type(self.0, b"ping") {
            Prefix::Pass
        } else {
            Prefix::Rejection(Verdict::Unrecognised)
        }
    }
}

/// Whether an SSE `data:` line, or any chunk, carries an error event.
///
/// Matches the event's `"type":"error"` field rather than the bare word
/// `error`, which ordinary model output can contain.
#[must_use]
pub(crate) fn is_error_event(chunk: &[u8]) -> bool {
    has_type(chunk, b"error")
}

/// Whether `chunk` contains a JSON `"type"` member whose value is `name`,
/// allowing whitespace around the colon, as in `"type": "ping"`.
fn has_type(chunk: &[u8], name: &[u8]) -> bool {
    const KEY: &[u8] = b"\"type\"";
    let mut rest = chunk;
    while let Some(at) = rest.windows(KEY.len()).position(|window| window == KEY) {
        rest = &rest[at + KEY.len()..];
        let value = rest.trim_ascii_start();
        let Some(value) = value.strip_prefix(b":") else {
            continue;
        };
        let value = value.trim_ascii_start();
        if let Some(value) = value.strip_prefix(b"\"")
            && value
                .strip_prefix(name)
                .is_some_and(|tail| tail.starts_with(b"\""))
        {
            return true;
        }
    }
    false
}

/// Share one interpretation of the event payload before and after release.
pub(crate) fn decode_event(event: &crate::sse::Event) -> EventKind {
    if event.oversized {
        return EventKind::Malformed;
    }
    match serde_json::from_slice::<serde_json::Value>(&event.data) {
        Ok(value) => match value["type"].as_str() {
            Some("message_start" | "ping") => EventKind::Start,
            Some("message_stop") => EventKind::Stop,
            Some("error") if thinking_envelope(&value) => EventKind::Thinking,
            Some("error") => EventKind::Error,
            _ => EventKind::Other,
        },
        Err(_)
            if matches!(
                event.data.trim_ascii_start().first(),
                Some(b'{' | b'[' | b'"')
            ) =>
        {
            EventKind::Malformed
        }
        Err(_) => EventKind::Other,
    }
}

/// Read the loggable `error.type` from an event already known to be an error.
pub(crate) fn error_type(event: &crate::sse::Event) -> ErrorType {
    let value = if event.oversized {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&event.data).unwrap_or_default()
    };
    ErrorType::from_wire(value["error"]["type"].as_str())
}

/// Classify the buffered start of an event stream.
///
/// Only dispatch complete events. A second data field can change the
/// meaning of an otherwise complete JSON line.
#[must_use]
pub fn classify_prefix(prefix: &[u8]) -> Prefix {
    let mut decoder = crate::sse::Decoder::default();
    if let Some(event) = prefix
        .iter()
        .take(MAX_HELD_BYTES)
        .find_map(|&b| decoder.accept(b))
    {
        return classify_event(decode_event(&event))
            .unwrap_or_else(|| FirstEvent(&event.data).classify_legacy());
    }
    if prefix.len() >= MAX_HELD_BYTES {
        Prefix::Pass
    } else {
        Prefix::NeedMore
    }
}

/// Translate the complete buffered body before applying either policy.
pub fn body_kind(body: &[u8]) -> BodyKind {
    if body.is_empty() {
        return BodyKind::Other;
    }
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(value) if thinking_envelope(&value) => BodyKind::ThinkingHistory,
        Ok(value) if value["type"] == "message" => BodyKind::Message,
        Ok(_) => BodyKind::Other,
        // A parse error can also mean a valid, deeply nested tool input.
        // Never reinterpret an inspection failure as permission to replay.
        Err(_) => BodyKind::Unclassified,
    }
}

const MESSAGE: &str =
    "The `reasoning_content` in the thinking mode must be passed back to the API.";

/// Match the error envelope and the exact diagnostic, with optional request ID.
/// This is classification only. Malformed or incomplete JSON does not match
/// and is left to the existing response policy.
/// Never treat a quoted example in a message or tool result as a rejection.
#[must_use]
pub fn thinking_error(body: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return false;
    };
    thinking_envelope(&value)
}

pub(crate) fn thinking_envelope(value: &serde_json::Value) -> bool {
    let error = &value["error"];
    value["type"] == "error"
        && error["type"] == "invalid_request_error"
        && error["message"].as_str().is_some_and(|message| {
            message == MESSAGE
                || message
                    .strip_prefix(MESSAGE)
                    .and_then(|suffix| suffix.strip_prefix(" (request_id: "))
                    .and_then(|suffix| suffix.strip_suffix(")."))
                    .is_some_and(valid_id)
        })
}

pub(crate) fn valid_id(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

#[cfg(test)]
mod tests {
    //! Check exact envelope recognition and rejection of malformed JSON.
    use super::classify_prefix as classify;
    use super::*;
    use serde_json::json;

    #[test]
    fn only_a_complete_error_envelope_qualifies() {
        let rejection = json!({
            "type": "error",
            "error": {"type": "invalid_request_error", "message": MESSAGE}
        });
        let body = rejection.to_string();
        assert!(thinking_error(body.as_bytes()));
        assert!(!thinking_error(&body.as_bytes()[..body.len() - 1]));
        for (field, replacement) in [
            ("type", "api_error"),
            ("message", "reasoning_content"),
            ("message", &format!("{MESSAGE} (request_id: unrelated).")),
        ] {
            let mut other = rejection.clone();
            other["error"][field] = json!(replacement);
            assert!(!thinking_error(other.to_string().as_bytes()));
        }
        let quoted = json!({"type":"message_start", "message": rejection});
        assert!(!thinking_error(quoted.to_string().as_bytes()));
        let event = format!(": heartbeat\n\nevent: error\ndata: {body}\r\n");
        assert_eq!(classify(event.trim_end().as_bytes()), Prefix::NeedMore);
        assert_eq!(classify(event.as_bytes()), Prefix::NeedMore);
        let extra = format!("{event}data: junk\n\n");
        assert_ne!(
            classify(extra.as_bytes()),
            Prefix::Rejection(Verdict::ThinkingHistory)
        );
        let event = format!("{event}\r\n");
        assert_eq!(
            classify(event.as_bytes()),
            Prefix::Rejection(Verdict::ThinkingHistory)
        );
        let coalesced = format!("data: {quoted}\n\n{event}");
        assert_eq!(classify(coalesced.as_bytes()), Prefix::Pass);
    }
}
