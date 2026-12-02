use crate::production::classify_retry_body;
use vstd::prelude::*;

verus! {

pub open spec fn redacted_retry(comparison: Option<bool>) -> bool {
    match comparison {
        None => true,
        Some(_) => false,
    }
}

pub fn unverifiable_projects_to_a_missing_comparison(comparison: Option<bool>) {
    let outcome = classify_retry_body(comparison);
    assert((outcome is Unverifiable) == redacted_retry(comparison));
}

}
