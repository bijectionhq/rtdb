use crate::production::{advance_retry_clock as advance_native_clock, classify_retry_body};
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

pub open spec fn advance_retry_clock(previous: int, appended: int) -> int {
    if previous < appended { appended } else { previous }
}

pub fn retry_clock_projects_to_the_link(previous: i64, appended: i64) {
    let next = advance_native_clock(previous, appended);
    assert(next as int == advance_retry_clock(previous as int, appended as int));
}

}
