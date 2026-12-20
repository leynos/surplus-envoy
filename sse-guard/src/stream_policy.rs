//! Translate a classified first event into a hold, pass or retry action.
//! Only the Wasm adapter executes the action or records diagnostics.

use crate::RETRY_BUDGET_SECS;
use crate::classify::{Verdict, within_budget};
use crate::thinking::{Decision, Phase, Request, retry_thinking};

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Hold,
    Pass(Option<&'static str>),
    Report(&'static str, Decision),
}

pub fn legacy_decision(started: Option<u64>, now: u64) -> Decision {
    if within_budget(started, now, RETRY_BUDGET_SECS) {
        Decision::Retry
    } else {
        Decision::Pass
    }
}

pub fn decide_stream(verdict: Verdict, can_hold: bool, request: Request, now: u64) -> Outcome {
    let reason = match verdict {
        Verdict::NeedMore if can_hold => return Outcome::Hold,
        Verdict::NeedMore => return Outcome::Pass(Some("releasing undecided stream")),
        Verdict::Pass => return Outcome::Pass(None),
        Verdict::OtherError => return Outcome::Pass(Some("passing stream error through")),
        Verdict::Unrecognised => return Outcome::Pass(Some("passing unrecognised event through")),
        Verdict::ThinkingHistory => {
            return Outcome::Report(
                "thinking_history",
                retry_thinking(Phase::HeldStream, request, now),
            );
        }
        Verdict::NoSellers => "no_sellers",
        Verdict::RejectedContent => "rejected_content",
        Verdict::RejectedWithoutReason => "unexplained_422",
    };
    Outcome::Report(reason, legacy_decision(request.started, now))
}

#[cfg(test)]
mod tests {
    //! Check the hold boundary and distinct thinking and legacy budgets.
    use super::*;
    #[test]
    fn stream_decisions_are_independent_of_host_calls() {
        let request = Request {
            messages: true,
            attempt: Some(2),
            started: Some(10),
        };
        assert_eq!(
            decide_stream(Verdict::NeedMore, true, request, 15),
            Outcome::Hold
        );
        assert!(matches!(
            decide_stream(Verdict::NeedMore, false, request, 15),
            Outcome::Pass(_)
        ));
        assert_eq!(
            decide_stream(Verdict::ThinkingHistory, true, request, 15),
            Outcome::Report("thinking_history", Decision::Pass)
        );
        assert_eq!(
            decide_stream(Verdict::NoSellers, true, request, 15),
            Outcome::Report("no_sellers", Decision::Retry)
        );
        assert_eq!(
            decide_stream(Verdict::NoSellers, true, request, 310),
            Outcome::Report("no_sellers", Decision::Pass)
        );
    }
}
