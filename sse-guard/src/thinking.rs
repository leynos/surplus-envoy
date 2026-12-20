//! Decide whether a recognized thinking-history error permits a replay.
//! Envoy supplies the first-attempt fact and its router performs replay.
//! The adapter translates headers into request facts. This policy checks the
//! response phase, attempt and observed clock before any status rewrite.

use crate::budget::{RETRY_BUDGET_SECS, within_budget};

#[derive(Default, Debug, PartialEq, Eq, Clone, Copy)]
pub enum Phase {
    #[default]
    Pass,
    Rejected,
    BufferedReply,
    HeldStream,
    ReleasedStream,
}

#[derive(Default, Clone, Copy)]
pub struct Request {
    pub first_message: bool,
    pub started: Option<u64>,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Decision {
    Retry,
    Pass,
}

/// Fail closed on missing request facts or a clock before the request.
#[must_use]
pub fn retry_first_attempt(phase: Phase, request: Request, now: u64) -> Decision {
    if matches!(phase, Phase::Pass | Phase::ReleasedStream) {
        return Decision::Pass;
    }
    let in_budget = request.started.is_some_and(|s| s <= now)
        && within_budget(request.started, now, RETRY_BUDGET_SECS);
    if !request.first_message {
        return Decision::Pass;
    }
    if in_budget {
        Decision::Retry
    } else {
        Decision::Pass
    }
}

#[cfg(test)]
mod tests {
    //! Check the complete release, attempt and deadline boundary.
    use super::*;
    const FIRST: Request = Request {
        first_message: true,
        started: Some(10),
    };

    #[test]
    fn only_held_rejections_can_retry() {
        for phase in [Phase::Rejected, Phase::BufferedReply, Phase::HeldStream] {
            assert_eq!(retry_first_attempt(phase, FIRST, 309), Decision::Retry);
            for now in [9, 310] {
                assert_eq!(retry_first_attempt(phase, FIRST, now), Decision::Pass);
            }
            for request in [
                Request {
                    started: None,
                    ..FIRST
                },
                Request {
                    first_message: false,
                    ..FIRST
                },
            ] {
                assert_eq!(retry_first_attempt(phase, request, 10), Decision::Pass);
            }
        }
        for phase in [Phase::Pass, Phase::ReleasedStream] {
            assert_eq!(retry_first_attempt(phase, FIRST, 10), Decision::Pass);
        }
    }
}
