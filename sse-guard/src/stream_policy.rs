//! Translate a classified first event into a hold, pass or retry action.
//! Only the Wasm adapter executes the action or records diagnostics.

use crate::budget::{RETRY_BUDGET_SECS, within_budget};
use crate::classify::{BodyKind, Prefix, Verdict};

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Reason {
    Thinking,
    NonMessage,
    NoSellers,
    RejectedContent,
    Unexplained,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Warning {
    Undecided,
    OtherError,
    Unrecognised,
}

use crate::thinking::{Decision, Phase, Request, retry_first_attempt};

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    Hold,
    Pass(Option<Warning>),
    Report(Reason, Decision),
}

fn legacy_decision(started: Option<u64>, now: u64) -> Decision {
    if within_budget(started, now, RETRY_BUDGET_SECS) {
        Decision::Retry
    } else {
        Decision::Pass
    }
}

pub fn decide_stream(verdict: Prefix, can_hold: bool, request: Request, now: u64) -> Outcome {
    let reason = match verdict {
        Prefix::NeedMore if can_hold => return Outcome::Hold,
        Prefix::NeedMore => return Outcome::Pass(Some(Warning::Undecided)),
        Prefix::Pass => return Outcome::Pass(None),
        Prefix::Rejection(Verdict::OtherError) => return Outcome::Pass(Some(Warning::OtherError)),
        Prefix::Rejection(Verdict::Unrecognised) => {
            return Outcome::Pass(Some(Warning::Unrecognised));
        }
        Prefix::Rejection(Verdict::ThinkingHistory) => {
            return Outcome::Report(
                Reason::Thinking,
                retry_first_attempt(Phase::HeldStream, request, now),
            );
        }
        Prefix::Rejection(Verdict::NoSellers) => Reason::NoSellers,
        Prefix::Rejection(Verdict::RejectedContent) => Reason::RejectedContent,
        Prefix::Rejection(Verdict::RejectedWithoutReason) => Reason::Unexplained,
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

/// A partially inspected or matched rejection must bypass legacy rules.
pub fn suppress_fallback(phase: Phase, kind: BodyKind) -> bool {
    phase == Phase::Rejected && matches!(kind, BodyKind::Unclassified | BodyKind::ThinkingHistory)
}

pub fn decide_body(phase: Phase, kind: BodyKind, request: Request, now: u64) -> Outcome {
    match kind {
        BodyKind::ThinkingHistory => {
            Outcome::Report(Reason::Thinking, retry_first_attempt(phase, request, now))
        }
        BodyKind::Other if phase == Phase::BufferedReply => {
            Outcome::Report(Reason::NonMessage, legacy_decision(request.started, now))
        }
        _ => Outcome::Pass(None),
    }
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
            decide_stream(Prefix::NeedMore, true, request, 15),
            Outcome::Hold
        );
        assert!(matches!(
            decide_stream(Prefix::NeedMore, false, request, 15),
            Outcome::Pass(_)
        ));
        assert_eq!(
            decide_stream(
                Prefix::Rejection(Verdict::ThinkingHistory),
                true,
                request,
                15
            ),
            Outcome::Report(Reason::Thinking, Decision::Pass)
        );
        assert_eq!(
            decide_stream(Prefix::Rejection(Verdict::NoSellers), true, request, 15),
            Outcome::Report(Reason::NoSellers, Decision::Retry)
        );
        assert_eq!(
            decide_stream(Prefix::Rejection(Verdict::NoSellers), true, request, 310),
            Outcome::Report(Reason::NoSellers, Decision::Pass)
        );
    }
}

#[cfg(test)]
mod body_tests {
    //! Check the independent inspection and replay boundaries.
    use super::*;
    #[test]
    fn only_rejections_need_to_suppress_fallback() {
        for kind in [BodyKind::Unclassified, BodyKind::ThinkingHistory] {
            assert!(suppress_fallback(Phase::Rejected, kind));
            assert!(!suppress_fallback(Phase::BufferedReply, kind));
        }
        assert!(!suppress_fallback(Phase::Rejected, BodyKind::Other));
    }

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
        let request = Request {
            first_message: true,
            started: Some(1),
        };
        for phase in [Phase::Rejected, Phase::BufferedReply] {
            for (now, decision) in [(300, Decision::Retry), (301, Decision::Pass)] {
                assert_eq!(
                    decide_body(phase, BodyKind::ThinkingHistory, request, now),
                    Outcome::Report(Reason::Thinking, decision)
                );
            }
        }
        assert_eq!(
            decide_body(Phase::Rejected, BodyKind::Other, request, 1),
            Outcome::Pass(None)
        );
    }
}
