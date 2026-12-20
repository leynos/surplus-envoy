//! Recognize a complete Anthropic thinking-history rejection in JSON or
//! an SSE data field. The filter uses thinking_error for buffered bodies.
//! The prefix classifier and released-stream observer share thinking_envelope.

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
    use super::*;
    use crate::classify::{Prefix, Verdict, classify};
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
