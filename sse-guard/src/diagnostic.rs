//! Map a bounded decision to its metric and log fields, and a released stream
//! outcome to its log fields, without host access.
use crate::thinking::{Decision, Phase};

use crate::stream_observer::Observation;
use crate::stream_policy::{Reason, Warning};

pub fn warning(value: Warning) -> &'static str {
    match value {
        Warning::Undecided => "releasing undecided stream",
        Warning::OtherError => "passing stream error through",
        Warning::Unrecognised => "passing unrecognised event through",
    }
}

/// Journal fields for a released stream, naming the error type if it failed.
pub fn outcome(report: &Observation) -> String {
    let result = report.outcome.as_str();
    report.error_type.as_ref().map_or_else(
        || format!("stream_outcome result={result}"),
        |kind| {
            format!(
                "stream_outcome result={result} error_type={}",
                kind.as_str()
            )
        },
    )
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

    #[rstest::rstest]
    #[case::error(
        "data: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}\n\n",
        "stream_outcome result=error error_type=overloaded_error"
    )]
    #[case::complete(
        "data: {\"type\":\"message_stop\"}\n\n",
        "stream_outcome result=complete"
    )]
    fn only_errors_name_a_type(#[case] wire: &str, #[case] expected: &str) {
        let report = crate::stream_observer::StreamObserver::default()
            .push(wire.as_bytes())
            .expect("a terminal event should end observation");
        assert_eq!(outcome(&report), expected);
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
