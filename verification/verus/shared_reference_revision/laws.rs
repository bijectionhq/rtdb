use crate::production::{advance_revision, may_settle_reference_disposal, may_settle_exact_owned};
use vstd::prelude::*;

verus! {

// LAW REFERENCE-REVISION-4.
pub fn an_advance_is_strict_and_does_not_wrap(current: u64) {
    let next = advance_revision(current);
    match next {
        Some(next) => assert(next > current),
        None => assert(current == u64::MAX),
    }
}

// LAW REFERENCE-REVISION-7.
pub fn settlement_requires_the_exact_revision_and_residence(current: u64, expected: u64, scope_matches: bool) {
    let accepted = may_settle_reference_disposal(current, expected, scope_matches);
    assert(accepted ==> current == expected && scope_matches);
}

// LAW REFERENCE-REVISION-8.
pub fn exact_settlement_consumes_the_authorized_owner_fence(authorized: bool, same_owner: bool, matching_fence: bool) {
    let allowed = may_settle_exact_owned(authorized, same_owner, matching_fence);
    assert(allowed ==> authorized && same_owner && matching_fence);
}

}
