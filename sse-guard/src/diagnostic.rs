//! Map a bounded decision to its metric and log fields without host access.
use crate::thinking::{Decision, Phase};

use crate::stream_policy::{Reason, Warning};

pub fn warning(value: Warning) -> &'static str {
    match value {
        Warning::Undecided => "releasing undecided stream",
        Warning::OtherError => "passing stream error through",
        Warning::Unrecognised => "passing unrecognised event through",
    }
}

pub fn fields(reason: Reason, phase: Phase, decision: Decision) -> Option<(String, String)> {
    let reason = match reason {
        Reason::Thinking => "thinking_history",
        Reason::NonMessage => "non_message",
        Reason::NoSellers => "no_sellers",
        Reason::RejectedContent => "rejected_content",
        Reason::Unexplained => "unexplained_422",
    };
    let phase = match phase {
        Phase::Rejected => "http_400",
        Phase::HeldStream => "held_sse",
        Phase::ReleasedStream => "released_sse",
        Phase::BufferedReply => "http_200",
        Phase::Pass => return None,
    };
    let action = if decision == Decision::Retry {
        "retry"
    } else {
        "pass"
    };
    Some((
        format!("surplus.{reason}.{phase}.{action}"),
        format!("{reason} phase={phase} decision={action}"),
    ))
}

#[cfg(test)]
mod tests {
    //! Keep metric names and correlated log fields aligned.
    use super::*;
    #[test]
    fn distinct_pass_reasons_remain_distinguishable() {
        let messages = [
            Warning::Undecided,
            Warning::OtherError,
            Warning::Unrecognised,
        ]
        .map(warning);
        assert_eq!(std::collections::BTreeSet::from(messages).len(), 3);
    }

    #[test]
    fn bounded_names_match_journal_values() {
        assert_eq!(
            fields(Reason::Thinking, Phase::Rejected, Decision::Retry),
            Some((
                "surplus.thinking_history.http_400.retry".into(),
                "thinking_history phase=http_400 decision=retry".into()
            ))
        );
        assert_eq!(fields(Reason::NoSellers, Phase::Pass, Decision::Pass), None);
    }
}
