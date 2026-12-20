//! Decide whether a recognized thinking-history error permits a replay.
//! The filter translates headers into request facts. This policy checks the
//! response phase, attempt and observed clock before any status rewrite.

use crate::{RETRY_BUDGET_SECS, classify::within_budget};

#[derive(Default, Debug, PartialEq, Eq, Clone, Copy)]
pub enum Phase {
    #[default]
    Pass,
    BadRequest,
    Json,
    HeldStream,
    ReleasedStream,
}

#[derive(Default, Clone, Copy)]
pub struct Request {
    pub messages: bool,
    pub attempt: Option<u32>,
    pub started: Option<u64>,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Decision {
    Retry,
    Pass,
}

/// Fail closed on missing request facts or a clock before the request.
#[must_use]
pub fn retry_thinking(phase: Phase, request: Request, now: u64) -> Decision {
    if matches!(phase, Phase::Pass | Phase::ReleasedStream) {
        return Decision::Pass;
    }
    let in_budget = request.started.is_some_and(|s| s <= now)
        && within_budget(request.started, now, RETRY_BUDGET_SECS);
    if !matches!((request.messages, request.attempt), (true, Some(1))) {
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
        messages: true,
        attempt: Some(1),
        started: Some(10),
    };

    #[test]
    fn only_held_rejections_can_retry() {
        for phase in [Phase::BadRequest, Phase::Json, Phase::HeldStream] {
            assert_eq!(retry_thinking(phase, FIRST, 309), Decision::Retry);
            for now in [9, 310] {
                assert_eq!(retry_thinking(phase, FIRST, now), Decision::Pass);
            }
            for attempt in [None, Some(0), Some(2), Some(21)] {
                assert_eq!(
                    retry_thinking(phase, Request { attempt, ..FIRST }, 10),
                    Decision::Pass
                );
            }
            for request in [
                Request {
                    started: None,
                    ..FIRST
                },
                Request {
                    messages: false,
                    ..FIRST
                },
            ] {
                assert_eq!(retry_thinking(phase, request, 10), Decision::Pass);
            }
        }
        for phase in [Phase::Pass, Phase::ReleasedStream] {
            assert_eq!(retry_thinking(phase, FIRST, 10), Decision::Pass);
        }
    }
}
