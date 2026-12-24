use crate::member_due::{Drive, due, review};
use vstd::prelude::*;

verus! {

/// Work that has not started is reviewed when it starts, and the margin finds every erase that is still owed under review.
/// Each review raises the drive where one of its times has passed.
fn no_review_skips_a_time(erase_by: i64, wake: i64, upper: i64, regular: Option<i64>) {
    let times = due(erase_by, wake);
    let now = review(times, upper, regular);
    let next = now.next;
    assert(next <= times.paging);
    assert(upper < times.start ==> next <= times.start);
    assert(upper < times.pressing ==> next <= times.pressing);
}

/// An erase that raises an incident is driven whatever holds it.
fn a_late_erase_is_pressed(erase_by: i64, wake: i64, upper: i64, regular: Option<i64>) {
    let now = review(due(erase_by, wake), upper, regular);
    assert(now.late ==> now.drive is Pressing);
}

}
