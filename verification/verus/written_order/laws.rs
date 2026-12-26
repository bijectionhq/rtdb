//! What MIN, MAX and the key of a group show depends on the rows alone: not on the order in which they came, and not on rows
//! that came and went before.

use std::cmp::Ordering;

use crate::alike::{integers_are_decimals, number};
use crate::contribution::{Evidence, Visit, counted, visit};
use crate::truth::Order;
use crate::decimal_order::ten_to;
use crate::index_value::value_key;
use crate::model::Value;
use crate::value_laws::{a_tie_is_one_value, placed, reversed, the_order_of_values_is_mirrored, the_order_of_values_is_transitive};
use crate::value_order::order;
use crate::written_order::{form_of, in_order, is_ordered, is_written_before, over, takes_over, written};
use vstd::prelude::*;

verus! {

/// A visible tie is the sole reason to retain both sets of contributors.
fn only_a_live_tie_combines(order: Option<Order>, null: bool, rows: i128) {
    let step = visit(order, null);
    if let Visit::Count(action) = step {
        let decided = counted(rows, action);
        assert(decided is None <==> (rows < 0 || rows > u64::MAX));
        if let Some((count, update)) = decided {
            assert(count == rows);
            assert(update == Some(Evidence::Combine) <==> (!null && count > 0 && order == Some(Order::Equal)));
            assert(update == Some(Evidence::Replace) <==> (!null && count > 0 && crate::extremum::replacement(order, true)));
        }
    } else {
        assert(null || order == Some(Order::Greater));
    }
}

// LAW: the order is mirrored, so a value ties with itself and one of two others comes first.
pub proof fn the_written_order_is_mirrored(a: Value, b: Value)
    requires placed(a), placed(b),
    ensures written(a, b) == reversed(written(b, a)),
{
    the_order_of_values_is_mirrored(a, b);
}

// LAW: the order is transitive, and a tie carries over.
pub proof fn the_written_order_is_transitive(a: Value, b: Value, c: Value)
    requires
        placed(a), placed(b), placed(c),
        written(a, b) != Ordering::Greater, written(b, c) != Ordering::Greater,
    ensures
        written(a, c) != Ordering::Greater,
        (written(a, c) == Ordering::Equal) == (written(a, b) == Ordering::Equal && written(b, c) == Ordering::Equal),
{
    the_order_of_values_is_transitive(a, b, c);
}

// LAW: two numbers that tie here are one number in one form. Two other values that tie have one key.
pub proof fn a_written_tie_is_one_form(a: Value, b: Value)
    requires placed(a), placed(b), written(a, b) == Ordering::Equal,
    ensures
        number(a) is Some ==> a == b,
        number(a) is None ==> number(b) is None && value_key(a) == value_key(b),
{
    a_tie_is_one_value(a, b);
    assert(ten_to(0) == 1);
    match (a, b) {
        (Value::Int64(x), Value::Int64(y)) => { integers_are_decimals(x, y); }
        (Value::Decimal { scale, unscaled: x }, Value::Decimal { scale: other, unscaled: y }) => {
            assert(scale == other);
            assert(y * ten_to(0) == y) by (nonlinear_arith) requires ten_to(0) == 1;
        }
        _ => {}
    }
}

/// What MIN (`minimum`) or MAX holds after these values, one after the other.
pub open spec fn kept(rows: Seq<Value>, minimum: bool) -> Option<Value>
    decreases rows.len(),
{
    if rows.len() == 0 { None } else {
        let held = kept(rows.drop_last(), minimum);
        if over(rows.last(), held, minimum) { Some(rows.last()) } else { held }
    }
}

/// `end` stands before `other` for MIN, or behind it for MAX, or ties with it.
pub open spec fn stands(end: Value, other: Value, minimum: bool) -> bool {
    if minimum { written(end, other) != Ordering::Greater } else { written(end, other) != Ordering::Less }
}

pub open spec fn all_placed(rows: Seq<Value>) -> bool { forall|row: Value| #[trigger] rows.contains(row) ==> placed(row) }

/// `end` is the first of the rows for MIN, or the last for MAX. It is what an ordered map of them has at that end.
pub open spec fn is_end(rows: Seq<Value>, end: Value, minimum: bool) -> bool {
    rows.contains(end) && forall|row: Value| #[trigger] rows.contains(row) ==> stands(end, row, minimum)
}

proof fn standing_carries_over(a: Value, b: Value, c: Value, minimum: bool)
    requires placed(a), placed(b), placed(c), stands(a, b, minimum), stands(b, c, minimum),
    ensures stands(a, c, minimum),
{
    if minimum {
        the_written_order_is_transitive(a, b, c);
    } else {
        the_written_order_is_mirrored(a, b);
        the_written_order_is_mirrored(b, c);
        the_written_order_is_transitive(c, b, a);
        the_written_order_is_mirrored(a, c);
    }
}

/// A fold holds the end of the rows that it took.
proof fn a_fold_holds_the_end(rows: Seq<Value>, minimum: bool)
    requires rows.len() > 0, all_placed(rows),
    ensures kept(rows, minimum) is Some, is_end(rows, kept(rows, minimum)->Some_0, minimum),
    decreases rows.len(),
{
    let (rest, last) = (rows.drop_last(), rows.last());
    let held = kept(rest, minimum);
    let end = if over(last, held, minimum) { last } else { held->Some_0 };
    assert(rows[rows.len() - 1] == last);
    assert(rows.contains(last));
    assert forall|row: Value| #[trigger] rest.contains(row) implies rows.contains(row) by {
        let at = choose|at: int| 0 <= at < rest.len() && rest[at] == row;
        assert(rows[at] == row);
    }
    the_written_order_is_mirrored(last, last);
    if rest.len() > 0 {
        a_fold_holds_the_end(rest, minimum);
        the_written_order_is_mirrored(last, held->Some_0);
    } else {
        assert(held is None);
    }
    assert forall|row: Value| #[trigger] rows.contains(row) implies stands(end, row, minimum) by {
        let at = choose|at: int| 0 <= at < rows.len() && rows[at] == row;
        if at < rest.len() {
            assert(rest[at] == row);
            assert(rest.contains(row));
            standing_carries_over(end, held->Some_0, row, minimum);
        }
    }
}

proof fn two_ends_tie(a: Seq<Value>, x: Value, b: Seq<Value>, y: Value, minimum: bool)
    requires
        all_placed(a), is_end(a, x, minimum), is_end(b, y, minimum),
        forall|row: Value| #[trigger] a.contains(row) <==> b.contains(row),
    ensures placed(x), placed(y), written(x, y) == Ordering::Equal,
{
    assert(a.contains(x) && a.contains(y));
    assert(b.contains(x) && b.contains(y));
    the_written_order_is_mirrored(x, y);
}

// LAW: over the same rows MIN shows one value, and so does MAX, in whatever order they came and however often. A number is
// shown in one form.
pub proof fn what_is_shown_depends_on_the_rows_alone(a: Seq<Value>, b: Seq<Value>, minimum: bool)
    requires
        all_placed(a),
        forall|row: Value| #[trigger] a.contains(row) <==> b.contains(row),
    ensures
        kept(a, minimum) is None <==> kept(b, minimum) is None,
        kept(a, minimum) matches Some(x) ==> (kept(b, minimum) matches Some(y) ==>
            written(x, y) == Ordering::Equal && (number(x) is Some ==> x == y)),
{
    if a.len() > 0 && b.len() > 0 {
        assert forall|row: Value| #[trigger] b.contains(row) implies placed(row) by {
            assert(a.contains(row));
        }
        assert(all_placed(b));
        a_fold_holds_the_end(a, minimum);
        a_fold_holds_the_end(b, minimum);
        let (x, y) = (kept(a, minimum)->Some_0, kept(b, minimum)->Some_0);
        two_ends_tie(a, x, b, y, minimum);
        a_written_tie_is_one_form(x, y);
    } else if a.len() > 0 {
        assert(a.contains(a[0]));
        assert(b.contains(a[0]));
    } else if b.len() > 0 {
        assert(b.contains(b[0]));
        assert(a.contains(b[0]));
    }
}

// LAW: the end of an ordered map of the rows is what a query over them shows, so a live view shows the same, whatever rows
// came and went before.
pub proof fn a_live_view_shows_what_a_query_does(rows: Seq<Value>, end: Value, minimum: bool)
    requires all_placed(rows), is_end(rows, end, minimum),
    ensures
        kept(rows, minimum) matches Some(shown) && written(end, shown) == Ordering::Equal && (number(end) is Some ==> end == shown),
{
    a_fold_holds_the_end(rows, minimum);
    let shown = kept(rows, minimum)->Some_0;
    two_ends_tie(rows, end, rows, shown, minimum);
    a_written_tie_is_one_form(end, shown);
}

// LAW: the answers of two parts, folded again, are the answer over both.
pub proof fn parts_show_what_the_whole_does(a: Seq<Value>, b: Seq<Value>, minimum: bool)
    requires a.len() > 0, b.len() > 0, all_placed(a), all_placed(b),
    ensures ({
        let parts = seq![kept(a, minimum)->Some_0, kept(b, minimum)->Some_0];
        let (whole, again) = (kept(a + b, minimum)->Some_0, kept(parts, minimum)->Some_0);
        written(whole, again) == Ordering::Equal && (number(whole) is Some ==> whole == again)
    }),
{
    let rows = a + b;
    let (x, y) = (kept(a, minimum)->Some_0, kept(b, minimum)->Some_0);
    let parts = seq![x, y];
    a_fold_holds_the_end(a, minimum);
    a_fold_holds_the_end(b, minimum);
    assert(parts[0] == x && parts[1] == y);
    assert(parts.contains(x) && parts.contains(y));
    assert(all_placed(parts)) by {
        assert forall|row: Value| #[trigger] parts.contains(row) implies placed(row) by {
            assert(row == x || row == y);
            assert(a.contains(x) && b.contains(y));
        }
    }
    a_fold_holds_the_end(parts, minimum);
    let again = kept(parts, minimum)->Some_0;
    assert(again == x || again == y);
    assert forall|row: Value| #[trigger] rows.contains(row) implies a.contains(row) || b.contains(row) by {
        let at = choose|at: int| 0 <= at < rows.len() && rows[at] == row;
        if at < a.len() { assert(a[at] == row); } else { assert(b[at - a.len()] == row); }
    }
    assert(all_placed(rows));
    assert(rows.contains(again)) by {
        if again == x {
            let at = choose|at: int| 0 <= at < a.len() && a[at] == x;
            assert(rows[at] == x);
        } else {
            let at = choose|at: int| 0 <= at < b.len() && b[at] == y;
            assert(rows[a.len() + at] == y);
        }
    }
    assert forall|row: Value| #[trigger] rows.contains(row) implies stands(again, row, minimum) by {
        if a.contains(row) { standing_carries_over(again, x, row, minimum); } else { standing_carries_over(again, y, row, minimum); }
    }
    a_live_view_shows_what_a_query_does(rows, again, minimum);
    the_written_order_is_mirrored(again, kept(rows, minimum)->Some_0);
    a_written_tie_is_one_form(kept(rows, minimum)->Some_0, again);
}

// LAW: the laws above speak of `placed` values, and MIN and MAX take no other. Every refused value is of a type that they
// leave out, also where it is the first one.
pub proof fn what_is_taken_has_its_place(value: Value)
    ensures is_ordered(value) == placed(value),
{
}

fn min_and_max_take_only_what_has_a_place(value: &Value, held: Option<&Value>, minimum: bool) -> (out: bool)
    ensures out == placed(*value),
{
    proof { what_is_taken_has_its_place(*value); }
    let admitted = in_order(value).is_ok();
    let taken = takes_over(value, held, minimum).is_ok();
    assert(admitted == taken);
    taken
}

// LAW: a group keeps of its key what MIN keeps, so the two shipped rules decide alike.
fn a_key_is_kept_as_min_keeps_it(value: &Value, held: &Value)
    requires order(*value, *held) == Ordering::Equal,
{
    let key = is_written_before(value, held);
    let minimum = takes_over(value, Some(held), true);
    assert(minimum matches Ok(shows) ==> key == shows);
    assert(key == (form_of(*value) < form_of(*held)));
}

}
