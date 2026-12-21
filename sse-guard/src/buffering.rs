//! Bound the bytes and time spent inspecting a held response.

use crate::budget::{INSPECTION_BUDGET_SECS, within_budget};

/// Release a held stream once this many bytes have arrived without a
/// decision. Heartbeats are a few bytes each, so this is only a safety valve
/// that bounds the memory one held stream can use.
pub const MAX_HELD_BYTES: usize = 64 * 1024;

/// Release a held stream when the inspection budget expires. While the
/// stream is held, nothing reaches the client. Envoy's
/// stream idle timeout (300 s by default) would otherwise end a long seller
/// search with a local 504 that is never retried. Releasing first lets the
/// heartbeats through, and they keep the stream alive.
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
        if self.size > MAX_HELD_BYTES || !within_budget(self.since, now, INSPECTION_BUDGET_SECS) {
            return Inspection::Limit;
        }
        if self.done {
            Inspection::Read
        } else if self.size == MAX_HELD_BYTES {
            Inspection::Limit
        } else {
            Inspection::Wait
        }
    }
}

#[cfg(test)]
mod tests {
    //! Inspect a complete body at the byte limit only within the time budget.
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
        hold.size = MAX_HELD_BYTES;
        assert_eq!(hold.inspect(11), Inspection::Limit);
        hold.done = true;
        assert_eq!(hold.inspect(11), Inspection::Read);
        hold.size += 1;
        assert_eq!(hold.inspect(11), Inspection::Limit);
    }
}
