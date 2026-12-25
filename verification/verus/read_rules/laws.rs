// What the check of a column's cells owes to a reader.

use crate::read_rules::{reading, reads_as, Reading, Shape};
use vstd::prelude::*;

verus! {

/// A column that can hold a period has its cells checked, and a period has exactly its two bounds.
fn a_period_is_never_passed_over(renamed: bool, unsure: bool, count: usize, stamps: bool) {
    let way = reading(renamed, unsure, true);
    assert(!(way is Plain));
    if reads_as(Shape::Bounds, count, stamps, true) { assert(count == 2 && stamps); }
}

}
