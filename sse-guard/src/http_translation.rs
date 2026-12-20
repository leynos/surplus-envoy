//! Translate Envoy request and response headers into retry policy facts.
use crate::thinking::{Phase, Request};
/// Whether an upstream request path is the Messages endpoint, after the
/// route's `/anthropic/` prefix rewrite and ignoring any query string such
/// as `?beta=true`. `count_tokens` and other endpoints return other shapes.
#[must_use]
pub fn is_messages_path(path: &str) -> bool {
    path.split('?')
        .next()
        .is_some_and(|path| path.ends_with("/v1/messages"))
}

impl Phase {
    /// Select the response parser before any body bytes are released.
    pub fn from_headers(status: Option<&str>, content_type: &str, messages: bool) -> Self {
        match status {
            Some("400") if messages => Self::Rejected,
            Some("200") if content_type.starts_with("text/event-stream") => Self::HeldStream,
            Some("200") if messages && content_type.starts_with("application/json") => {
                Self::BufferedReply
            }
            _ => Self::Pass,
        }
    }
}

pub fn messages_post(method: Option<&str>, path: Option<&str>) -> bool {
    method == Some("POST") && path.is_some_and(is_messages_path)
}

pub fn request(messages: bool, attempt: Option<u32>, started: Option<u64>) -> Request {
    Request {
        first_message: messages && attempt == Some(1),
        started,
    }
}

#[cfg(test)]
mod tests {
    //! Check path, method, attempt and response translation independently of Wasm.
    use super::*;
    use rstest::rstest;
    #[test]
    fn only_messages_posts_supply_the_first_attempt_fact() {
        assert!(!messages_post(Some("GET"), Some("/v1/messages")));
        let messages = messages_post(Some("POST"), Some("/anthropic/v1/messages?beta=true"));
        assert!(request(messages, Some(1), None).first_message);
        for attempt in [None, Some(0), Some(2), Some(21)] {
            assert!(!request(messages, attempt, None).first_message);
        }
        assert!(!request(false, Some(1), None).first_message);
    }
    #[test]
    fn response_headers_select_a_candidate() {
        assert_eq!(Phase::from_headers(Some("400"), "", true), Phase::Rejected);
        assert_eq!(Phase::from_headers(Some("400"), "", false), Phase::Pass);
        assert_eq!(
            Phase::from_headers(Some("200"), "application/json", true),
            Phase::BufferedReply
        );
        assert_eq!(
            Phase::from_headers(Some("200"), "text/event-stream", true),
            Phase::HeldStream
        );
        assert_eq!(Phase::from_headers(None, "", true), Phase::Pass);
    }
    #[rstest]
    #[case::rewritten("/anthropic/v1/messages", true)]
    #[case::beta_query("/anthropic/v1/messages?beta=true", true)]
    #[case::count_tokens("/anthropic/v1/messages/count_tokens?beta=true", false)]
    #[case::models("/anthropic/v1/models", false)]
    fn recognises_messages_path(#[case] path: &str, #[case] expected: bool) {
        assert_eq!(is_messages_path(path), expected);
    }
}
