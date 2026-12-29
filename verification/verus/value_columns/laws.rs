//! What a column of values says of a row, read back.

use super::run_ends::{opened, opened_grows, opens, run_of, separates, RunEnds};
use super::union_places::{UnionPlaces, float_null, offset_room_spec};
use crate::sequence::rank;
use vstd::prelude::*;

verus! {

/// A separate null tag wins regardless of which float type happens to come first.
fn null_leg_precedes_float_padding(id: i8) {
    let first = float_null(Some(id), true);
    let second = float_null(Some(id), false);
    assert(first is Leg && first == second);
}

/// A leg's final size is the number of its tags, including a leg without a value buffer.
fn finished_leg_counts_its_tags<V>(
    places: &UnionPlaces, leg: usize, Ghost(tags): Ghost<Seq<int>>, Ghost(values): Ghost<Seq<V>>,
) -> (out: Option<usize>)
    requires places.holds(tags), tags.len() == values.len(),
    ensures
        out is Some <==> leg < places.legs(),
        out matches Some(rows) ==> rows == child(tags, values, leg as int, tags.len() as int).len(),
{
    proof {
        assert(exists|prior: Seq<int>| #[trigger] places.holds(prior)) by { assert(places.holds(tags)); }
        a_child_is_as_long_as_its_rank(tags, values, leg as int, tags.len() as int);
    }
    places.leg_rows(leg)
}

/// The cells a union's writer handed `leg` from the first `count` rows, in order.
#[verifier::opaque]
pub open spec fn child<V>(legs: Seq<int>, values: Seq<V>, leg: int, count: int) -> Seq<V>
    decreases count,
{
    if count <= 0 { Seq::empty() }
    else if legs[count - 1] == leg { child(legs, values, leg, count - 1).push(values[count - 1]) }
    else { child(legs, values, leg, count - 1) }
}

proof fn a_child_holds_its_ranks<V>(legs: Seq<int>, values: Seq<V>, row: int, count: int)
    requires 0 <= row < count <= legs.len(), legs.len() == values.len(),
    ensures
        rank(legs, legs[row], row) < child(legs, values, legs[row], count).len(),
        child(legs, values, legs[row], count)[rank(legs, legs[row], row) as int] == values[row],
    decreases count,
{
    reveal(child);
    a_child_is_as_long_as_its_rank(legs, values, legs[row], count - 1);
    if row < count - 1 { a_child_holds_its_ranks(legs, values, row, count - 1); }
}

proof fn a_child_is_as_long_as_its_rank<V>(legs: Seq<int>, values: Seq<V>, leg: int, count: int)
    requires 0 <= count <= legs.len(), legs.len() == values.len(),
    ensures child(legs, values, leg, count).len() == rank(legs, leg, count),
    decreases count,
{
    reveal(child);
    reveal(rank);
    if count > 0 { a_child_is_as_long_as_its_rank(legs, values, leg, count - 1); }
}

pub open spec fn legs_of(legs: Seq<usize>) -> Seq<int> { Seq::new(legs.len(), |row: int| legs[row] as int) }

pub open spec fn addressable(legs: Seq<int>, count: usize, row: int) -> bool {
    0 <= legs[row] < count && offset_room_spec(rank(legs, legs[row], row) as int)
}

pub open spec fn reads_its_own<V>(offsets: Seq<i32>, legs: Seq<int>, values: Seq<V>, row: int) -> bool {
    let cells = child(legs, values, legs[row], legs.len() as int);
    0 <= offsets[row] < cells.len() && cells[offsets[row] as int] == values[row]
}

/// VALUE-COLUMN-1: a row of a dense union reads its own value: the cell at its offset in the leg its tag names.
fn a_union_row_reads_its_own_value<V>(legs: Vec<usize>, count: usize, Ghost(values): Ghost<Seq<V>>) -> (out: Option<Vec<i32>>)
    requires legs.len() == values.len(),
    ensures
        out is Some <==> (forall|row: int| 0 <= row < legs.len() ==>
            #[trigger] addressable(legs_of(legs@), count, row)),
        out matches Some(offsets) ==> offsets.len() == legs.len() && forall|row: int| 0 <= row < legs.len() ==>
            #[trigger] reads_its_own(offsets@, legs_of(legs@), values, row),
{
    let ghost taken = legs_of(legs@);
    let mut places = UnionPlaces::new(count);
    let mut offsets: Vec<i32> = Vec::new();
    let mut row = 0;
    proof { assert(taken.take(0) =~= Seq::<int>::empty()); }
    while row < legs.len()
        invariant
            row <= legs.len(),
            taken == legs_of(legs@),
            places.legs() == count,
            places.holds(taken.take(row as int)),
            offsets.len() == row,
            forall|i: int| 0 <= i < row ==> #[trigger] addressable(taken, count, i),
            forall|i: int| 0 <= i < row ==> #[trigger] offsets@[i] == rank(taken, taken[i], i),
        decreases legs.len() - row,
    {
        proof {
            assert(taken.take(row as int).push(taken[row as int]) =~= taken.take(row + 1));
            a_prefix_ranks_the_same(taken, taken[row as int], row as int, row as int);
        }
        let next = places.place(legs[row]);
        assert(next is Some <==> addressable(taken, count, row as int));
        match next {
            Some(at) => {
                offsets.push(at);
            }
            None => {
                assert(!addressable(taken, count, row as int));
                return None;
            }
        }
        row += 1;
    }
    proof {
        assert forall|i: int| 0 <= i < legs.len() implies #[trigger] reads_its_own(offsets@, taken, values, i) by {
            a_child_holds_its_ranks(taken, values, i, taken.len() as int);
            assert(offsets@[i] == rank(taken, taken[i], i));
        }
    }
    Some(offsets)
}

proof fn a_prefix_ranks_the_same(legs: Seq<int>, leg: int, length: int, count: int)
    requires 0 <= count <= length <= legs.len(),
    ensures rank(legs.take(length), leg, count) == rank(legs, leg, count),
    decreases count,
{
    reveal(rank);
    if count > 0 { a_prefix_ranks_the_same(legs, leg, length, count - 1); }
}

/// The values a run-end writer kept from the first `count` rows: that of each row that opened a run.
pub open spec fn kept<V>(joins: Seq<bool>, values: Seq<V>, count: int) -> Seq<V>
    decreases count,
{
    if count <= 0 { Seq::empty() }
    else if opens(joins, count - 1) { kept(joins, values, count - 1).push(values[count - 1]) }
    else { kept(joins, values, count - 1) }
}

proof fn a_run_keeps_a_value_of_each<V>(joins: Seq<bool>, values: Seq<V>, same: spec_fn(V, V) -> bool, row: int, count: int)
    requires
        0 <= row < count <= joins.len(),
        joins.len() == values.len(),
        forall|a: V| #[trigger] same(a, a),
        forall|a: V, b: V, c: V| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c),
        forall|i: int| 0 < i < joins.len() && #[trigger] joins[i] ==> same(values[i - 1], values[i]),
    ensures
        kept(joins, values, count).len() == opened(joins, count),
        0 <= run_of(joins, row) < opened(joins, count),
        same(kept(joins, values, count)[run_of(joins, row)], values[row]),
    decreases count,
{
    opened_grows(joins, row + 1, count);
    if count == 1 {
        reveal_with_fuel(opened, 2);
        reveal_with_fuel(kept, 2);
    } else {
        if row < count - 1 {
            a_run_keeps_a_value_of_each(joins, values, same, row, count - 1);
        } else {
            a_run_keeps_a_value_of_each(joins, values, same, count - 2, count - 1);
            if !opens(joins, count - 1) {
                assert(joins[count - 1]);
                assert(same(values[count - 2], values[count - 1]));
            }
        }
    }
}

/// VALUE-COLUMN-2: a row of a run-end column reads a value the writer called the same as its own. `run` is what Arrow's
/// `get_physical_index` returns: the first run that ends past the row.
proof fn a_row_reads_its_runs_value<V>(
    ends: Seq<usize>, joins: Seq<bool>, values: Seq<V>, same: spec_fn(V, V) -> bool, row: int, run: int,
)
    requires
        0 <= row < joins.len(),
        joins.len() == values.len(),
        forall|a: V| #[trigger] same(a, a),
        forall|a: V, b: V, c: V| #[trigger] same(a, b) && #[trigger] same(b, c) ==> same(a, c),
        forall|i: int| 0 < i < joins.len() && #[trigger] joins[i] ==> same(values[i - 1], values[i]),
        ends.len() == opened(joins, joins.len() as int),
        separates(ends, joins),
        0 <= run < ends.len(),
        ends[run] > row,
        forall|earlier: int| 0 <= earlier < run ==> #[trigger] ends[earlier] <= row,
    ensures
        kept(joins, values, joins.len() as int).len() == ends.len(),
        same(kept(joins, values, joins.len() as int)[run], values[row]),
{
    a_run_keeps_a_value_of_each(joins, values, same, row, joins.len() as int);
    let own = run_of(joins, row);
    assert(ends[run] > row);
    if own < run { assert(ends[own] <= row); }
    assert(run == own);
}

/// The ends a writer takes from `RunEnds` are those the law above reads.
fn the_ends_written_separate_the_runs(joins: Vec<bool>) -> (ends: Vec<usize>)
    requires joins.len() < usize::MAX,
    ensures ends.len() == opened(joins@, joins.len() as int), separates(ends@, joins@),
{
    let mut runs = RunEnds::default();
    let mut row = 0;
    proof { assert(joins@.take(0) =~= Seq::<bool>::empty()); }
    while row < joins.len()
        invariant row <= joins.len(), joins.len() < usize::MAX, runs.rows() == row, runs.holds(joins@.take(row as int)),
        decreases joins.len() - row,
    {
        proof { assert(joins@.take(row as int).push(joins@[row as int]) =~= joins@.take(row + 1)); }
        let _ = runs.row(joins[row]);
        row += 1;
    }
    proof { assert(joins@.take(row as int) =~= joins@); }
    runs.ends()
}

}
