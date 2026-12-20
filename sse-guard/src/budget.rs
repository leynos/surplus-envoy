//! Shared hold and retry deadlines for the response policies.
pub const RETRY_BUDGET_SECS: u64 = 300;
/// Release a held stream unchanged once it has been held this long without
/// a decision. Nothing reaches the client while a stream is held, so Envoy's
/// stream idle timeout (300 s by default) would otherwise end a long seller
/// search with a local 504 that is never retried. Releasing first lets the
/// heartbeats through, and they keep the stream alive.
pub const MAX_HOLD_SECS: u64 = 240;

/// Whether a stream may be retried, given when the downstream request began
/// and the retry time budget, both in whole seconds since the Unix epoch.
///
/// A retried attempt can spend minutes heartbeating before it fails again,
/// and Claude Code abandons a request after ten minutes by default, so only
/// retry while a further attempt could still finish within that limit.
#[must_use]
pub fn within_budget(started_at: Option<u64>, now: u64, budget_secs: u64) -> bool {
    started_at.is_some_and(|start| now.saturating_sub(start) < budget_secs)
}

#[cfg(test)]
mod tests {
    //! Check the observed whole-second boundary and missing timestamps.
    use super::*;
    use rstest::rstest;
    #[rstest]
    #[case::fresh(Some(1_000), 1_000, true)]
    #[case::just_inside(Some(1_000), 1_299, true)]
    #[case::at_budget(Some(1_000), 1_300, false)]
    #[case::clock_behind_start(Some(1_000), 900, true)]
    #[case::start_unknown(None, 1_000, false)]
    fn honours_retry_budget(
        #[case] started_at: Option<u64>,
        #[case] now: u64,
        #[case] expected: bool,
    ) {
        assert_eq!(within_budget(started_at, now, 300), expected);
    }
}
