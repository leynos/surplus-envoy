//! The same seller rejection can arrive as JSON or as an SSE error event.

use crate::classify::within_budget;

const MESSAGE: &str =
    "The `reasoning_content` in the thinking mode must be passed back to the API.";

/// Match the error envelope and the exact diagnostic, with optional request ID.
/// Never treat a quoted example in a message or tool result as a rejection.
#[must_use]
pub fn thinking_error(body: &[u8]) -> bool {
    const FIELD: &[u8] = b"reasoning_content";
    if !body.windows(FIELD.len()).any(|w| w == FIELD) {
        return false;
    }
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

/// The router supplies the attempt number. Missing evidence fails closed.
#[must_use]
pub fn retry_thinking(
    messages: bool,
    attempt: Option<&str>,
    started: Option<u64>,
    now: u64,
) -> bool {
    messages
        && attempt == Some("1")
        && started.is_some_and(|s| s <= now)
        && within_budget(started, now, crate::RETRY_BUDGET_SECS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::classify::{Verdict, classify};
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
        assert_eq!(classify(event.trim_end().as_bytes()), Verdict::NeedMore);
        assert_eq!(classify(event.as_bytes()), Verdict::ThinkingHistory);
        let coalesced = format!("data: {quoted}\n\n{event}");
        assert_eq!(classify(coalesced.as_bytes()), Verdict::Pass);
    }

    #[test]
    fn require_first_attempt_and_a_trustworthy_clock() {
        assert!(retry_thinking(true, Some("1"), Some(10), 309));
        assert!(!retry_thinking(true, Some("1"), Some(10), 310));
        assert!(!retry_thinking(true, Some("1"), Some(10), 9));
        assert!(!retry_thinking(true, Some("1"), None, 10));
        assert!(!retry_thinking(false, Some("1"), Some(10), 10));
        for attempt in [None, Some("0"), Some("2"), Some("21"), Some("1,1")] {
            assert!(!retry_thinking(true, attempt, Some(10), 10));
        }
    }
}
