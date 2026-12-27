//! Which queries a store may answer apart from the rest of their batch.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> families > 0 || membership,
))]
pub(super) fn independent_query(families: usize, membership: bool) -> bool {
    families == 0 && !membership
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (eligibility == Some(true)),
))]
pub(super) fn record_direct(eligibility: Option<bool>) -> bool {
    matches!(eligibility, Some(true))
}

#[cfg(test)]
mod tests {
    #[test]
    fn recording_a_direct_answer_requires_both_request_and_eligibility() {
        assert!(!super::record_direct(None));
        assert!(!super::record_direct(Some(false)));
        assert!(super::record_direct(Some(true)));
    }
}
