use vstd::prelude::*;

use crate::series_members::{CalendarCursor, CalendarStep, Direction, IntegerSeries, gives, member};

verus! {

/// Repeating a read at a singleton endpoint cannot duplicate its member.
pub(crate) fn singleton_exhausts_cursor(way: Direction, end: (i64, i64), inclusive: bool)
    -> (out: (CalendarStep, CalendarStep))
    ensures
        out.0 == if inclusive { CalendarStep::Emit { count: 1, last: true } } else { CalendarStep::Done },
        out.1 is Done,
{
    let mut cursor = CalendarCursor::begin(way, inclusive);
    let first = cursor.take(end, end);
    let second = cursor.take(end, end);
    assert(second is Done);
    (first, second)
}

/// Exactly the nonnegative subscripts below the SQL cardinality have a value.
pub fn cardinality_bounds_lookup(series: IntegerSeries, subscript: i128) -> (found: bool)
    requires series.valid(),
    ensures found <==> (0 <= subscript < series.length()),
{
    let count = series.cardinality();
    let present = match series.lookup(subscript) { Some(_) => true, None => false };
    assert(present == (0 <= subscript && subscript < count as i128));
    present
}

/// What `member_at` requires holds for each member that is counted: it lies between the start and the end.
pub proof fn a_member_lies_between_the_ends(start: int, end: int, step: int, inclusive: bool, index: int)
    requires
        0 <= index,
        step != 0,
        gives(member(start, step, index), end, step, inclusive),
    ensures
        start <= member(start, step, index) <= end || end <= member(start, step, index) <= start,
{
    if step > 0 {
        assert(step * index >= 0) by (nonlinear_arith) requires step > 0, index >= 0;
    } else {
        assert(step * index <= 0) by (nonlinear_arith) requires step < 0, index >= 0;
    }
}

/// A series without its end has the members of the inclusive one but the end.
pub proof fn the_end_is_the_only_difference(at: int, end: int, step: int)
    ensures
        gives(at, end, step, true) <==> gives(at, end, step, false) || at == end,
{
}

}
