//! A dense union sends a row to exactly one leg before shared counts are combined.

use crate::statistics_w46_step::{selected, summary, total};
use vstd::prelude::*;

verus! {

proof fn one_selected_leg_contributes_once(tag: i8, first: i8, second: i8, count: i64)
    requires
        first != second,
        selected(tag, first) || selected(tag, second),
        count >= 0,
    ensures
        total(
            if selected(tag, first) { count } else { 0i64 },
            if selected(tag, second) { count } else { 0i64 },
        ) == count as int,
{
}

proof fn merging_list_legs_preserves_each_count(left: i64, right: i64)
    requires left >= 0, right >= 0,
    ensures
        total(left, right) >= left,
        total(left, right) >= right,
        total(left, right) == total(right, left),
        total(left, right) <= i64::MAX,
{
}

proof fn presence_overrides_byte_storage(physical: bool, extension: bool)
    ensures
        (summary(physical, extension, true) is Presence) <==> physical || extension,
        (summary(physical, extension, true) is Bytes) <==> !physical && !extension,
        !(summary(physical, extension, true) is Number),
{
}

}
