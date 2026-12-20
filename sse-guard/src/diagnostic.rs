//! Map a bounded decision to its metric and log fields without host access.
use crate::thinking::{Decision, Phase};

pub fn fields(reason: &'static str, phase: Phase, decision: Decision) -> Option<(String, String)> {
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
    fn bounded_names_match_journal_values() {
        assert_eq!(
            fields("thinking_history", Phase::Rejected, Decision::Retry),
            Some((
                "surplus.thinking_history.http_400.retry".into(),
                "thinking_history phase=http_400 decision=retry".into()
            ))
        );
        assert_eq!(fields("no_sellers", Phase::Pass, Decision::Pass), None);
    }
}
