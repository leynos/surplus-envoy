//! Typed response facts shared by the wire adapter and retry policy.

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

#[derive(PartialEq, Eq, Debug, Clone, Copy)]
pub(crate) enum EventKind {
    Start,
    Stop,
    Thinking,
    Error,
    Malformed,
    Other,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyKind {
    Unclassified,
    ThinkingHistory,
    Message,
    Other,
}

/// Return no decision when the adapter must check legacy seller diagnostics.
pub(crate) fn classify_event(kind: EventKind) -> Option<Prefix> {
    Some(match kind {
        EventKind::Start | EventKind::Stop => Prefix::Pass,
        EventKind::Thinking => Prefix::Rejection(Verdict::ThinkingHistory),
        EventKind::Malformed => Prefix::Rejection(Verdict::Unrecognised),
        EventKind::Error | EventKind::Other => return None,
    })
}
