//! Decide what to do with the start of a Surplus server-sent event stream.
//!
//! Surplus answers `200 text/event-stream` at once, then sends `: heartbeat`
//! comments while it looks for a seller. When none is available, the first
//! event it sends is an error naming "No available sellers". By then the
//! status line has gone, so Envoy cannot retry it. The filter holds the
//! headers back until the first event arrives and decides with [`classify`].

/// Text that marks a stream which failed before any seller produced output.
pub const NO_SELLERS: &[u8] = b"No available sellers";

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
    /// The first event carries data that is not a no-sellers error, or the
    /// prefix grew too large to keep holding. Release the stream unchanged.
    Pass,
    /// The first event is a no-sellers error. Present it as retryable.
    NoSellers,
    /// The first event is some other error. Release it unchanged, but log it.
    OtherError,
}

/// Classify the buffered start of an event stream.
///
/// Only complete lines are considered, so a `data:` line split across body
/// chunks waits for the rest of the line instead of being misread.
#[must_use]
pub fn classify(prefix: &[u8]) -> Verdict {
    let mut rest = prefix;
    while let Some(end) = rest.iter().position(|&b| b == b'\n') {
        let line = &rest[..end];
        rest = &rest[end + 1..];
        if line.starts_with(b"data:") {
            return if contains(line, NO_SELLERS) {
                Verdict::NoSellers
            } else if is_error_event(line) {
                Verdict::OtherError
            } else {
                Verdict::Pass
            };
        }
        // Blank lines, `: heartbeat` comments and fields such as
        // `event: error` come before the data that decides the stream.
    }
    if prefix.len() >= MAX_HELD_BYTES {
        Verdict::Pass
    } else {
        Verdict::NeedMore
    }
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
    contains(chunk, br#""type":"error""#)
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

#[cfg(test)]
mod tests {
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
        b"data: {\"error\":{\"message\":\"No available sellers for model 'x'\"}}\n",
        Verdict::NoSellers
    )]
    #[case::message_start(
        b": heartbeat\n\nevent: message_start\ndata: {\"type\":\"message_start\"}\n\n",
        Verdict::Pass
    )]
    #[case::other_error(
        b"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}\n\n",
        Verdict::OtherError
    )]
    #[case::content_mentioning_error_is_not_an_error(
        b"data: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"the \\\"error\\\" field\"}}\n",
        Verdict::Pass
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
}
