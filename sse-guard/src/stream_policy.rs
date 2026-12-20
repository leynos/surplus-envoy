//! Translate a classified first event into a hold, pass or retry action.
//! Only the Wasm adapter executes the action or records diagnostics.

use crate::budget::{RETRY_BUDGET_SECS, within_budget};
use crate::classify::Verdict;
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

pub struct Hold {
    pub size: usize,
    pub done: bool,
    pub since: Option<u64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Inspection {
    Wait,
    Limit,
    Read,
}

impl Hold {
    pub fn inspect(&self, now: u64) -> Inspection {
        if self.size > crate::classify::MAX_HELD_BYTES
            || !within_budget(self.since, now, crate::budget::MAX_HOLD_SECS)
        {
            return Inspection::Limit;
        }
        if self.done {
            Inspection::Read
        } else if self.size == crate::classify::MAX_HELD_BYTES {
            Inspection::Limit
        } else {
            Inspection::Wait
        }
    }
}

pub fn decide_body(phase: Phase, body: &[u8], request: Request, now: u64) -> Outcome {
    if crate::anthropic_wire::thinking_error(body) {
        return Outcome::Report("thinking_history", retry_thinking(phase, request, now));
    }
    if phase == Phase::BufferedReply
        && crate::classify::classify_json(body, true) == crate::classify::JsonVerdict::NotAMessage
    {
        return Outcome::Report("non_message", legacy_decision(request.started, now));
    }
    Outcome::Pass(None)
}

#[cfg(test)]
mod tests {
    //! Check the hold boundary and distinct thinking and legacy budgets.
    use super::*;
    #[test]
    fn stream_decisions_are_independent_of_host_calls() {
        let request = Request {
            first_message: false,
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

#[cfg(test)]
mod body_tests {
    //! Check the independent inspection and replay boundaries.
    use super::*;
    #[test]
    fn bounded_body_inspection() {
        let mut hold = Hold {
            size: 1,
            done: false,
            since: Some(10),
        };
        assert_eq!(hold.inspect(249), Inspection::Wait);
        assert_eq!(hold.inspect(250), Inspection::Limit);
        hold.size = crate::classify::MAX_HELD_BYTES;
        assert_eq!(hold.inspect(11), Inspection::Limit);
        hold.done = true;
        assert_eq!(hold.inspect(11), Inspection::Read);
        hold.size += 1;
        assert_eq!(hold.inspect(11), Inspection::Limit);
    }

    #[test]
    fn buffered_decisions_respect_the_deadline() {
        let error=br#"{"type":"error","error":{"type":"invalid_request_error","message":"The `reasoning_content` in the thinking mode must be passed back to the API."}}"#;
        let request = Request {
            first_message: true,
            started: Some(1),
        };
        for phase in [Phase::Rejected, Phase::BufferedReply] {
            for (now, decision) in [(300, Decision::Retry), (301, Decision::Pass)] {
                assert_eq!(
                    decide_body(phase, error, request, now),
                    Outcome::Report("thinking_history", decision)
                );
            }
        }
        assert_eq!(
            decide_body(Phase::Rejected, b"{}", request, 1),
            Outcome::Pass(None)
        );
    }
}
