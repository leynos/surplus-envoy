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

/// The `error.type` of a stream error, reduced to what is safe to log.
///
/// The seller controls this text, so only a short identifier is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorType {
    /// ASCII letters, digits and underscores, at most `MAX_ERROR_TYPE_BYTES`.
    Identifier(String),
    /// The event has no readable `error.type` string.
    Missing,
    /// The event has an `error.type` that is not a short identifier.
    Redacted,
}

/// Longest `error.type` to log. Known Anthropic types are far shorter.
const MAX_ERROR_TYPE_BYTES: usize = 48;

fn is_short_identifier(name: &str) -> bool {
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    (1..=MAX_ERROR_TYPE_BYTES).contains(&name.len()) && name.bytes().all(is_word)
}

impl ErrorType {
    pub(crate) fn from_wire(name: Option<&str>) -> Self {
        match name {
            None => Self::Missing,
            Some(name) if is_short_identifier(name) => Self::Identifier(name.to_owned()),
            Some(_) => Self::Redacted,
        }
    }

    /// Journal value. Angle brackets cannot occur in an identifier, so a
    /// seller cannot imitate the two placeholders.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Identifier(name) => name,
            Self::Missing => "<missing>",
            Self::Redacted => "<redacted>",
        }
    }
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

#[cfg(test)]
mod tests {
    //! Keep seller-controlled error types from reaching the journal verbatim.
    use super::*;

    #[rstest::rstest]
    #[case::anthropic(Some("overloaded_error"), "overloaded_error")]
    #[case::leading_digit(Some("404_stream_creation"), "404_stream_creation")]
    #[case::empty(Some(""), "<redacted>")]
    #[case::prose(Some("quoted prompt text"), "<redacted>")]
    #[case::forged_field(Some("x request_id=y"), "<redacted>")]
    #[case::newline(Some("x\ny"), "<redacted>")]
    #[case::forged_placeholder(Some("<missing>"), "<redacted>")]
    #[case::non_ascii(Some("erreur_\u{e9}"), "<redacted>")]
    #[case::absent(None, "<missing>")]
    fn only_short_identifiers_are_logged(#[case] wire: Option<&str>, #[case] logged: &str) {
        assert_eq!(ErrorType::from_wire(wire).as_str(), logged);
    }

    #[test]
    fn identifiers_are_kept_up_to_the_length_limit() {
        let longest = "a".repeat(MAX_ERROR_TYPE_BYTES);
        assert_eq!(ErrorType::from_wire(Some(&longest)).as_str(), longest);
        let too_long = format!("{longest}a");
        assert_eq!(ErrorType::from_wire(Some(&too_long)), ErrorType::Redacted);
    }
}
