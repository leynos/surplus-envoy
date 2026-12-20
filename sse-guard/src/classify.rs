//! Decide what to do with the start of a Surplus server-sent event stream.
//!
//! Surplus answers `200 text/event-stream` at once, then sends `: heartbeat`
//! comments while it looks for a seller. When none is available, the first
//! event it sends is an error naming "No available sellers". By then the
//! status line has gone, so Envoy cannot retry it. The filter holds the
//! headers back until the first event arrives and decides with [`classify`].

/// Text that marks a stream which failed before any seller produced output.
pub const NO_SELLERS: &[u8] = b"No available sellers";

/// Texts that together mark a backend that rejected list-form message
/// `content`. Other backends accept the same request, so it is worth
/// retrying. Surplus sends this either as a 400, which the Lua filter
/// handles, or as the first event of a 200 stream, handled here.
pub const REJECTED_CONTENT: [&[u8]; 2] = [b"string_type", b"Input should be a valid string"];

/// Texts that together mark a backend that refused the request with an
/// unexplained 422. Surplus reports it as "upstream rejected the request
/// (HTTP 422 Unprocessable Entity) without a reason"; the same request
/// succeeds on another backend, so it is worth retrying. Like the content
/// rejection, it arrives either as a 400 (the Lua filter) or as the first
/// event of a 200 stream (here).
pub const REJECTED_WITHOUT_REASON: [&[u8]; 2] =
    [b"HTTP 422 Unprocessable Entity", b"without a reason"];

/// Release a held stream once this many bytes have arrived without a
/// decision. Heartbeats are a few bytes each, so this is only a safety valve
/// that bounds the memory one held stream can use.
pub const MAX_HELD_BYTES: usize = 64 * 1024;

/// What to do with a held stream after reading its buffered prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prefix {
    /// Only comments, blank lines or non-data fields so far; keep holding.
    NeedMore,
    /// The first event is an ordinary start (`message_start` or `ping`), or
    /// the prefix grew too large to keep holding. Release it unchanged.
    Pass,
    Rejection(Verdict),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The first event is a no-sellers error. Present it as retryable.
    NoSellers,
    /// The first event rejects list-form message content. Present it as
    /// retryable.
    RejectedContent,
    /// The first event is an unexplained upstream 422. Present it as
    /// retryable.
    RejectedWithoutReason,
    /// The seller requires thinking history on an Anthropic request.
    ThinkingHistory,
    /// The first event is some other error. Release it unchanged, but log it.
    OtherError,
    /// The first event is neither an ordinary start nor a known error.
    /// Release it unchanged, but log it so its shape can be studied.
    Unrecognised,
}

/// Classify the buffered start of an event stream.
///
/// Only dispatch complete events. A second data field can change the
/// meaning of an otherwise complete JSON line.
#[must_use]
pub fn classify(prefix: &[u8]) -> Prefix {
    let mut decoder = crate::sse::Decoder::default();
    if let Some(event) = prefix
        .iter()
        .take(MAX_HELD_BYTES)
        .find_map(|&b| decoder.accept(b))
    {
        return FirstEvent(&event.data).classify();
    }
    if prefix.len() >= MAX_HELD_BYTES {
        Prefix::Pass
    } else {
        Prefix::NeedMore
    }
}

/// The first complete `data:` line in `prefix`, if one has arrived.
#[must_use]
pub fn first_data_line(prefix: &[u8]) -> Option<&[u8]> {
    // Only lines ended by a newline are complete; drop the trailing fragment.
    let complete = &prefix[..prefix.iter().rposition(|&b| b == b'\n')?];
    complete
        .split(|&b| b == b'\n')
        .find(|line| line.starts_with(b"data:"))
}

/// A complete SSE data field. Some older sellers send plain text here.
struct FirstEvent<'a>(&'a [u8]);

impl FirstEvent<'_> {
    fn classify(&self) -> Prefix {
        // A stream start can itself quote a rejection. Inspect the envelope
        // before falling back to the older string-based seller diagnostics.
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(self.0) {
            match value["type"].as_str() {
                Some("message_start" | "ping") => return Prefix::Pass,
                Some("error") if crate::anthropic_wire::thinking_envelope(&value) => {
                    return Prefix::Rejection(Verdict::ThinkingHistory);
                }
                _ => {}
            }
        } else if matches!(self.0.trim_ascii_start().first(), Some(b'{' | b'[' | b'"')) {
            return Prefix::Rejection(Verdict::Unrecognised);
        }
        self.classify_legacy()
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyKind {
    ThinkingHistory,
    Message,
    Other,
}

/// Translate the complete buffered body before applying either policy.
pub fn body_kind(body: &[u8]) -> BodyKind {
    if crate::anthropic_wire::thinking_error(body) {
        BodyKind::ThinkingHistory
    } else if classify_json(body, true) == JsonVerdict::Pass {
        BodyKind::Message
    } else {
        BodyKind::Other
    }
}

/// What to do with the held start of a non-streaming `200 application/json`
/// reply to `POST /v1/messages`.
///
/// Claude Code falls back to a non-streaming request when its stream fails.
/// Surplus has answered that request with `200` and a JSON body that is not
/// a Message, which Claude Code rejects as "body is JSON but not a Message"
/// and ends the turn. The status line is still held, so it can be retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonVerdict {
    /// No `"type":"message"` member yet and the body is not complete.
    NeedMore,
    /// The body is a Message, or grew too large to keep holding.
    Pass,
    /// The whole body arrived and it is not a Message. Present it as
    /// retryable.
    NotAMessage,
}

/// Classify the buffered start of a non-streaming JSON reply.
///
/// A Message carries a top-level `"type":"message"` member; an error object
/// carries `"type":"error"` and nested members such as `"message":"..."`,
/// whose key is never a `type` value, so the two cannot be confused.
#[must_use]
pub fn classify_json(prefix: &[u8], complete: bool) -> JsonVerdict {
    if prefix.len() >= MAX_HELD_BYTES {
        return JsonVerdict::Pass;
    }
    if !complete {
        return JsonVerdict::NeedMore;
    }
    if serde_json::from_slice::<serde_json::Value>(prefix).is_ok_and(|v| v["type"] == "message") {
        JsonVerdict::Pass
    } else {
        JsonVerdict::NotAMessage
    }
}

/// Whether an SSE `data:` line, or any chunk, carries an error event.
///
/// Matches the event's `"type":"error"` field rather than the bare word
/// `error`, which ordinary model output can contain.
#[must_use]
pub fn is_error_event(chunk: &[u8]) -> bool {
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

#[cfg(test)]
mod tests {
    //! Exercise seller prefixes and complete response classification.
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::empty(b"", Prefix::NeedMore)]
    #[case::heartbeats_only(b": heartbeat\n\n: heartbeat\n\n", Prefix::NeedMore)]
    #[case::partial_data_line(
        b": heartbeat\n\ndata: {\"error\":{\"message\":\"No avail",
        Prefix::NeedMore
    )]
    #[case::event_field_without_data(b"event: error\n", Prefix::NeedMore)]
    #[case::no_sellers_after_heartbeats(
        b": heartbeat\n\n: heartbeat\n\nevent: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"No available sellers for model 'deepseek-v4.1-flash-1017' (5 offer(s) skipped)\"}}\n\n",
        Prefix::Rejection(Verdict::NoSellers)
    )]
    #[case::no_sellers_without_heartbeats(
        b"data: {\"error\":{\"message\":\"No available sellers for model 'x'\"}}\n\n",
        Prefix::Rejection(Verdict::NoSellers)
    )]
    #[case::message_start(
        b": heartbeat\n\nevent: message_start\ndata: {\"type\":\"message_start\"}\n\n",
        Prefix::Pass
    )]
    #[case::rejected_content_in_stream(
        b"data: {\"detail\":[{\"type\":\"string_type\",\"loc\":[\"body\",\"messages\",19,\"user\",\"content\",\"str\"],\"msg\":\"Input should be a valid string\"}]}\n\n",
        Prefix::Rejection(Verdict::RejectedContent)
    )]
    #[case::rejected_content_as_error_event(
        b"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"[{'type': 'string_type', 'msg': 'Input should be a valid string'}]\"}}\n\n",
        Prefix::Rejection(Verdict::RejectedContent)
    )]
    #[case::rejected_without_reason_in_stream(
        b"data: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"upstream rejected the request (HTTP 422 Unprocessable Entity) without a reason\"}}\n\n",
        Prefix::Rejection(Verdict::RejectedWithoutReason)
    )]
    #[case::rejected_without_reason_with_support_note(
        b"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"upstream rejected the request (HTTP 422 Unprocessable Entity) without a reason. Unusual bug? Email support\"}}\n\n",
        Prefix::Rejection(Verdict::RejectedWithoutReason)
    )]
    #[case::explained_422_is_not_retried(
        b"data: {\"type\":\"error\",\"error\":{\"message\":\"upstream rejected the request (HTTP 422 Unprocessable Entity): max_tokens too large\"}}\n\n",
        Prefix::Rejection(Verdict::OtherError)
    )]
    #[case::spaced_ping(b"event: ping\ndata: {\"type\": \"ping\"}\n\n", Prefix::Pass)]
    #[case::spaced_error(
        b"data: {\"type\": \"error\", \"error\": {\"type\": \"overloaded_error\"}}\n\n",
        Prefix::Rejection(Verdict::OtherError)
    )]
    #[case::unrecognised(
        b"data: {\"detail\":\"something new\"}\n\n",
        Prefix::Rejection(Verdict::Unrecognised)
    )]
    #[case::other_error(
        b"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}\n\n",
        Prefix::Rejection(Verdict::OtherError)
    )]
    #[case::content_mentioning_error_is_not_an_error(
        b"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"the \\\"error\\\" field\"}}\n\n",
        Prefix::Rejection(Verdict::Unrecognised)
    )]
    #[case::later_no_sellers_is_not_first_event(
        b"data: {\"type\":\"message_start\"}\n\ndata: No available sellers\n\n",
        Prefix::Pass
    )]
    fn classifies_stream_prefix(#[case] prefix: &[u8], #[case] expected: Prefix) {
        assert_eq!(classify(prefix), expected);
    }

    #[test]
    fn releases_oversized_undecided_prefix() {
        let prefix = b": heartbeat\n\n".repeat(MAX_HELD_BYTES / 13 + 1);
        assert!(prefix.len() >= MAX_HELD_BYTES);
        assert_eq!(classify(&prefix), Prefix::Pass);
    }

    #[rstest]
    #[case::after_heartbeats(b": ping\n\nevent: x\ndata: {\"a\":1}\n\n", Some(&b"data: {\"a\":1}"[..]))]
    #[case::incomplete(b": ping\n\ndata: {\"a\"", None)]
    #[case::none(b": ping\n\n", None)]
    fn finds_first_data_line(#[case] prefix: &[u8], #[case] expected: Option<&[u8]>) {
        assert_eq!(first_data_line(prefix), expected);
    }

    #[rstest]
    #[case::error_event(b"data: {\"type\":\"error\",\"error\":{}}\n", true)]
    #[case::delta(b"data: {\"type\":\"content_block_delta\"}\n", false)]
    #[case::bare_word(b"data: {\"text\":\"error\"}\n", false)]
    fn recognises_error_events(#[case] chunk: &[u8], #[case] expected: bool) {
        assert_eq!(is_error_event(chunk), expected);
    }

    #[rstest]
    #[case::message(
        b"{\"id\":\"msg_1\",\"type\":\"message\",\"role\":\"assistant\"}",
        true,
        JsonVerdict::Pass
    )]
    #[case::message_spaced_partial(
        b"{\"id\": \"msg_1\", \"type\": \"message\", \"content\": [",
        false,
        JsonVerdict::NeedMore
    )]
    #[case::error_object(b"{\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"No available sellers\"}}", true, JsonVerdict::NotAMessage)]
    #[case::bare_error(b"{\"error\":\"upstream failed\"}", true, JsonVerdict::NotAMessage)]
    #[case::empty_body(b"", true, JsonVerdict::NotAMessage)]
    #[case::partial_without_type(b"{\"id\":\"msg_1\",\"content\":[", false, JsonVerdict::NeedMore)]
    fn classifies_json_reply(
        #[case] prefix: &[u8],
        #[case] complete: bool,
        #[case] expected: JsonVerdict,
    ) {
        assert_eq!(classify_json(prefix, complete), expected);
    }

    #[test]
    fn nested_message_cannot_release_an_error_prefix() {
        let start = br#"{"detail":{"type":"message"},"#;
        assert_eq!(classify_json(start, false), JsonVerdict::NeedMore);
        let full = [start.as_slice(), br#""type":"error"}"#].concat();
        assert_eq!(classify_json(&full, true), JsonVerdict::NotAMessage);
    }

    #[test]
    fn only_plain_text_can_use_the_non_json_fallback() {
        assert_eq!(
            classify(b"data: No available sellers\n\n"),
            Prefix::Rejection(Verdict::NoSellers)
        );
        assert_eq!(
            classify(b"data: {\"detail\":\"No available sellers\"}\ndata: junk\n\n"),
            Prefix::Rejection(Verdict::Unrecognised)
        );
    }

    #[test]
    fn releases_oversized_json_prefix() {
        let prefix = vec![b' '; MAX_HELD_BYTES];
        assert_eq!(classify_json(&prefix, false), JsonVerdict::Pass);
    }
}
