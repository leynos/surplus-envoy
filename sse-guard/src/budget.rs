//! Shared hold and retry deadlines for the response policies.
pub const RETRY_BUDGET_SECS: u64 = 300;
pub const INSPECTION_BUDGET_SECS: u64 = 240;

/// Whether a stream may be retried, given when the downstream request began
/// and the retry time budget, both in whole seconds since the Unix epoch.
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
