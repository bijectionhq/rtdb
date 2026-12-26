//! Composition laws for the decisions used by the six production callers.

use crate::{columns_step, driver_step, leaf_step, score_step, sql_preparation_step, tally_step};
use vstd::prelude::*;

verus! {

/// Tokens of two terms are counted alike in either order.
proof fn tokens_of_two_terms_commute(held: Seq<u32>, one: usize, other: usize)
    requires one < held.len(), other < held.len(), one != other,
    ensures
        tally_step::tallied(tally_step::tallied(held, Some(one)), Some(other))
            =~= tally_step::tallied(tally_step::tallied(held, Some(other)), Some(one)),
{
}

/// No token lowers a count.
proof fn a_token_never_lowers_a_count(held: Seq<u32>, operand: Option<usize>, term: int)
    requires operand matches Some(at) ==> at < held.len(), 0 <= term < held.len(),
    ensures
        tally_step::tallied(held, operand).len() == held.len(),
        held[term] <= tally_step::tallied(held, operand)[term],
        tally_step::tallied(held, operand)[term] <= score_step::counted(held[term]),
{
}

/// The active prefix of the stack buffer changes just as an exact-sized vector would.
proof fn the_active_prefix_counts_the_same_token(held: Seq<u32>, width: usize, operand: Option<usize>)
    requires held.len() == 8, width <= 8, operand matches Some(i) ==> i < width,
    ensures
        tally_step::tallied(held, tally_step::selected(width, operand)).take(width as int)
            =~= tally_step::tallied(held.take(width as int), operand),
{
}



/// The scorer can use the active prefix for an entire document, including tokens with no operand.
fn inline_and_vector_agree_throughout(width: usize, operands: &[Option<usize>])
    requires
        width <= 8,
        forall|i: int| 0 <= i < operands@.len() ==> match #[trigger] operands@[i] {
            Some(term) => term < width, None => true,
        },
{
    let mut slots = tally_step::empty();
    let mut exact = score_step::empty_counts(width);
    assert(slots@.take(width as int) =~= exact@);
    let mut at = 0usize;
    while at < operands.len()
        invariant
            at <= operands@.len(), width <= 8,
            forall|i: int| 0 <= i < operands@.len() ==> match #[trigger] operands@[i] {
                Some(term) => term < width, None => true,
            },
            exact@.len() == width,
            slots@.take(width as int) == exact@,
        decreases operands@.len() - at,
    {
        let token = operands[at];
        proof { the_active_prefix_counts_the_same_token(slots@, width, token); }
        tally_step::tally(&mut slots, width, token);
        score_step::exact_count(&mut exact, token);
        at += 1;
    }
    let visible = tally_step::frequencies(&slots, width);
    assert(visible@ =~= exact@);
}

/// The compact array may stand in for the copy only when its addressable rows coincide with the selection.
fn lent_rows(picks: usize, cells: usize, row: usize) {
    let lend = columns_step::covers_column(picks, cells);
    let picked = columns_step::source_row(row, picks);
    let selected = columns_step::source_row(row, cells);
    assert(lend ==> picked == selected);
    assert(picks != cells ==> !lend);
}

/// The values of a list end before those of any later one start.
proof fn spans_of_two_rows_never_meet(row: int, later: int, size: int)
    requires row < later, 0 <= size,
    ensures columns_step::span(row, size).1 <= columns_step::span(later, size).0,
{
    assert(row * size + size <= later * size) by (nonlinear_arith)
        requires row < later, 0 <= size;
}

/// A cycle that is repeated has answered its waiters first, and a cancelled one does neither.
proof fn a_repeated_cycle_has_answered(cancelled: bool, failed: bool)
    ensures
        driver_step::repeatable(driver_step::ended(cancelled, failed)) ==> driver_step::answered(driver_step::ended(cancelled, failed)),
        cancelled ==> !driver_step::answered(driver_step::ended(cancelled, failed)),
        failed ==> !driver_step::repeatable(driver_step::ended(cancelled, failed)),
{
}

/// A copy of a restored path retains the original order, even with repeated names.
proof fn repeated_handoff_preserves_search_order(a: Seq<String>, b: Seq<String>, c: Seq<String>)
    requires sql_preparation_step::same_names(a, b), sql_preparation_step::same_names(b, c),
    ensures sql_preparation_step::same_names(a, c),
{
    assert forall|i: int| 0 <= i < a.len() implies (#[trigger] a[i])@ == c[i]@ by {
        assert(a[i]@ == b[i]@);
        assert(b[i]@ == c[i]@);
    }
}

/// Visiting two successive fields preserves both associations and their iteration order.
proof fn ordered_fields_keep_their_values<K, V>(fields: Seq<(K, V)>, a: K, x: V, b: K, y: V)
    ensures
        leaf_step::appended(leaf_step::appended(fields, a, x), b, y)
            =~= fields + seq![(a, x), (b, y)],
{
}
}
