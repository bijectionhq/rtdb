//! How late a row due is, and when the log tells of it.
//!
//! A due is late by the time that the keepers confirmed, moved on by half of what the node has counted since. So a wrong or fast
//! clock never makes a due look later than it is. `verification/verus/due_late` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The time that has surely passed, where the keepers confirmed `at` and the node counted `counted` milliseconds since.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        0 <= counted ==> at <= out <= at + counted,
        0 <= counted && at + counted <= i64::MAX ==> out == at + counted / 2,
))]
pub(super) fn surely_passed(at: i64, counted: i64) -> i64 {
    let passed = at as i128 + (counted / 2) as i128;
    if passed > i64::MAX as i128 { i64::MAX } else if passed < i64::MIN as i128 { i64::MIN } else { passed as i64 }
}

/// Whether the log tells of a due that is `age` past its time now. `logged` is the age at which it told last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (age >= after && !(logged.is_some() && age - logged.unwrap() < again)),
))]
pub(super) fn is_logged(age: i64, logged: Option<i64>, after: i64, again: i64) -> bool {
    age >= after && match logged {
        Some(logged) => age as i128 - logged as i128 >= again as i128,
        None => true,
    }
}

#[test]
fn a_late_due_is_told_at_first_and_then_once_in_a_while() {
    assert_eq!([surely_passed(1_000, 0), surely_passed(1_000, 601), surely_passed(i64::MAX, 9)], [1_000, 1_300, i64::MAX]);
    let told = |age, logged| is_logged(age, logged, 600, 3_600);
    assert!(!told(599, None) && told(600, None) && !told(4_199, Some(600)) && told(4_200, Some(600)));
}
