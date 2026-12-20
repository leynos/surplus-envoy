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

/// Release a held stream unchanged once it has been held this long without
/// a decision. Nothing reaches the client while a stream is held, so Envoy's
/// stream idle timeout (300 s by default) would otherwise end a long seller
/// search with a local 504 that is never retried. Releasing first lets the
/// heartbeats through, and they keep the stream alive.
pub const MAX_HOLD_SECS: u64 = 240;

/// Release a held stream once this many bytes have arrived without a
/// decision. Heartbeats are a few bytes each, so this is only a safety valve
/// that bounds the memory one held stream can use.
pub const MAX_HELD_BYTES: usize = 64 * 1024;

/// What to do with a held stream after reading its buffered prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// Only comments, blank lines or non-data fields so far; keep holding.
    NeedMore,
    /// The first event is an ordinary start (`message_start` or `ping`), or
    /// the prefix grew too large to keep holding. Release it unchanged.
    Pass,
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
pub fn classify(prefix: &[u8]) -> Verdict {
    let mut decoder = crate::sse::Decoder::default();
    if let Some(event) = prefix
        .iter()
        .take(MAX_HELD_BYTES)
        .find_map(|&b| decoder.accept(b))
    {
        return FirstEvent(&event.data).classify();
    }
    if prefix.len() >= MAX_HELD_BYTES {
        Verdict::Pass
    } else {
        Verdict::NeedMore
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
    fn classify(&self) -> Verdict {
        // A stream start can itself quote a rejection. Inspect the envelope
        // before falling back to the older string-based seller diagnostics.
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(self.0) {
            match value["type"].as_str() {
                Some("message_start" | "ping") => return Verdict::Pass,
                Some("error") if crate::anthropic_wire::thinking_envelope(&value) => {
                    return Verdict::ThinkingHistory;
                }
                _ => {}
            }
        }
        self.classify_legacy()
    }

    fn contains(&self, marker: &[u8]) -> bool {
        self.0.windows(marker.len()).any(|window| window == marker)
    }

    fn classify_legacy(&self) -> Verdict {
        if self.contains(NO_SELLERS) {
            Verdict::NoSellers
        } else if REJECTED_CONTENT.iter().all(|text| self.contains(text)) {
            Verdict::RejectedContent
        } else if REJECTED_WITHOUT_REASON
            .iter()
            .all(|text| self.contains(text))
        {
            Verdict::RejectedWithoutReason
        } else if is_error_event(self.0) {
            Verdict::OtherError
        } else if has_type(self.0, b"message_start") || has_type(self.0, b"ping") {
            Verdict::Pass
        } else {
            Verdict::Unrecognised
        }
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
    if has_type(prefix, b"message") || prefix.len() >= MAX_HELD_BYTES {
        JsonVerdict::Pass
    } else if complete {
        JsonVerdict::NotAMessage
    } else {
        JsonVerdict::NeedMore
    }
}

/// Whether an upstream request path is the Messages endpoint, after the
/// route's `/anthropic/` prefix rewrite and ignoring any query string such
/// as `?beta=true`. `count_tokens` and other endpoints return other shapes.
#[must_use]
pub fn is_messages_path(path: &str) -> bool {
    path.split('?')
        .next()
        .is_some_and(|path| path.ends_with("/v1/messages"))
}

/// Whether a stream may be retried, given when the downstream request began
/// and the retry time budget, both in whole seconds since the Unix epoch.
///
/// A retried attempt can spend minutes heartbeating before it fails again,
/// and Claude Code abandons a request after ten minutes by default, so only
/// retry while a further attempt could still finish within that limit.
#[must_use]
pub fn within_budget(started_at: Option<u64>, now: u64, budget_secs: u64) -> bool {
    started_at.is_some_and(|start| now.saturating_sub(start) < budget_secs)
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
    //! Exercise seller prefixes, endpoint classification and budget limits.
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::empty(b"", Verdict::NeedMore)]
    #[case::heartbeats_only(b": heartbeat\n\n: heartbeat\n\n", Verdict::NeedMore)]
    #[case::partial_data_line(
        b": heartbeat\n\ndata: {\"error\":{\"message\":\"No avail",
        Verdict::NeedMore
    )]
    #[case::event_field_without_data(b"event: error\n", Verdict::NeedMore)]
    #[case::no_sellers_after_heartbeats(
        b": heartbeat\n\n: heartbeat\n\nevent: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"No available sellers for model 'deepseek-v4.1-flash-1017' (5 offer(s) skipped)\"}}\n\n",
        Verdict::NoSellers
    )]
    #[case::no_sellers_without_heartbeats(
        b"data: {\"error\":{\"message\":\"No available sellers for model 'x'\"}}\n\n",
        Verdict::NoSellers
    )]
    #[case::message_start(
        b": heartbeat\n\nevent: message_start\ndata: {\"type\":\"message_start\"}\n\n",
        Verdict::Pass
    )]
    #[case::rejected_content_in_stream(
        b"data: {\"detail\":[{\"type\":\"string_type\",\"loc\":[\"body\",\"messages\",19,\"user\",\"content\",\"str\"],\"msg\":\"Input should be a valid string\"}]}\n\n",
        Verdict::RejectedContent
    )]
    #[case::rejected_content_as_error_event(
        b"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"[{'type': 'string_type', 'msg': 'Input should be a valid string'}]\"}}\n\n",
        Verdict::RejectedContent
    )]
    #[case::rejected_without_reason_in_stream(
        b"data: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"upstream rejected the request (HTTP 422 Unprocessable Entity) without a reason\"}}\n\n",
        Verdict::RejectedWithoutReason
    )]
    #[case::rejected_without_reason_with_support_note(
        b"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"upstream rejected the request (HTTP 422 Unprocessable Entity) without a reason. Unusual bug? Email support\"}}\n\n",
        Verdict::RejectedWithoutReason
    )]
    #[case::explained_422_is_not_retried(
        b"data: {\"type\":\"error\",\"error\":{\"message\":\"upstream rejected the request (HTTP 422 Unprocessable Entity): max_tokens too large\"}}\n\n",
        Verdict::OtherError
    )]
    #[case::spaced_ping(b"event: ping\ndata: {\"type\": \"ping\"}\n\n", Verdict::Pass)]
    #[case::spaced_error(
        b"data: {\"type\": \"error\", \"error\": {\"type\": \"overloaded_error\"}}\n\n",
        Verdict::OtherError
    )]
    #[case::unrecognised(b"data: {\"detail\":\"something new\"}\n\n", Verdict::Unrecognised)]
    #[case::other_error(
        b"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}\n\n",
        Verdict::OtherError
    )]
    #[case::content_mentioning_error_is_not_an_error(
        b"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"the \\\"error\\\" field\"}}\n\n",
        Verdict::Unrecognised
    )]
    #[case::later_no_sellers_is_not_first_event(
        b"data: {\"type\":\"message_start\"}\n\ndata: No available sellers\n\n",
        Verdict::Pass
    )]
    fn classifies_stream_prefix(#[case] prefix: &[u8], #[case] expected: Verdict) {
        assert_eq!(classify(prefix), expected);
    }

    #[test]
    fn releases_oversized_undecided_prefix() {
        let prefix = b": heartbeat\n\n".repeat(MAX_HELD_BYTES / 13 + 1);
        assert!(prefix.len() >= MAX_HELD_BYTES);
        assert_eq!(classify(&prefix), Verdict::Pass);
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
    #[case::fresh(Some(1_000), 1_000, true)]
    #[case::just_inside(Some(1_000), 1_299, true)]
    #[case::at_budget(Some(1_000), 1_300, false)]
    #[case::clock_behind_start(Some(1_000), 900, true)]
    #[case::start_unknown(None, 1_000, false)]
    fn honours_retry_budget(
        #[case] started_at: Option<u64>,
        #[case] now: u64,
        #[case] expected: bool,
    ) {
        assert_eq!(within_budget(started_at, now, 300), expected);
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
        JsonVerdict::Pass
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
    fn releases_oversized_json_prefix() {
        let prefix = vec![b' '; MAX_HELD_BYTES];
        assert_eq!(classify_json(&prefix, false), JsonVerdict::Pass);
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
