// Why the bytes of a column that passes tell of its rows only: two columns with equal rows have equal bytes, so no byte
// depends on a value that a row does not show.

use crate::page::Bits;
use crate::under_null::{cells_are_clear, leg_rows, marks_are_clear, marks_only, named, offsets_are_clear, packed, reads_offset, shown_of, zero_under_nulls};
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
use vstd::prelude::*;

verus! {

/// Two columns show the same cells.
pub open spec fn same_cells(a: Seq<u8>, b: Seq<u8>, width: int, shown: Seq<bool>) -> bool {
    forall|row: int, at: int| 0 <= row < shown.len() && #[trigger] shown[row] && row * width <= at < row * width + width
        ==> #[trigger] a[at] == b[at]
}

proof fn clear_cells_follow_from_the_rows(a: Seq<u8>, b: Seq<u8>, width: int, shown: Seq<bool>)
    requires
        width >= 0, a.len() == shown.len() * width, b.len() == shown.len() * width,
        zero_under_nulls(a, width, shown), zero_under_nulls(b, width, shown), same_cells(a, b, width, shown),
    ensures a == b,
{
    assert forall|at: int| 0 <= at < a.len() implies a[at] == b[at] by {
        let rows = shown.len() as int;
        assert(width > 0) by (nonlinear_arith) requires 0 <= at < rows * width, width >= 0;
        let row = at / width;
        lemma_fundamental_div_mod(at, width);
        lemma_mod_pos_bound(at, width);
        assert(row * width == width * row) by (nonlinear_arith);
        assert(0 <= row) by (nonlinear_arith) requires at == width * row + at % width, 0 <= at, at % width < width, width > 0;
        assert(row < rows) by (nonlinear_arith) requires row * width <= at, at < rows * width, width > 0;
        if shown[row] { } else { assert(a[at] == 0 && b[at] == 0); }
    }
    assert(a =~= b);
}

/// UNDER-NULL-1: two columns that pass and show the same cells have the same bytes.
fn equal_rows_have_equal_cells(a: &[u8], b: &[u8], width: usize, rows: usize, shown: Bits<'_>) -> (out: bool)
    requires shown.well(), same_cells(a@, b@, width as int, shown.flags()),
    ensures out ==> a@ == b@,
{
    if !cells_are_clear(a, width, rows, shown) { return false; }
    if !cells_are_clear(b, width, rows, shown) { return false; }
    proof { clear_cells_follow_from_the_rows(a@, b@, width as int, shown.flags()); }
    true
}

proof fn clear_marks_follow_from_the_rows(a: Seq<bool>, b: Seq<bool>, shown: Seq<bool>)
    requires
        a.len() == shown.len(), b.len() == shown.len(), marks_only(a, shown), marks_only(b, shown),
        forall|row: int| 0 <= row < shown.len() && #[trigger] shown[row] ==> a[row] == b[row],
    ensures a == b,
{
    assert forall|row: int| 0 <= row < a.len() implies a[row] == b[row] by { if shown[row] { } else { } }
    assert(a =~= b);
}

/// UNDER-NULL-2: the same of a column of bits, and of the bitmap of a child, whose parent says what is shown.
fn equal_rows_have_equal_marks(a: Bits<'_>, b: Bits<'_>, rows: usize, shown: Bits<'_>) -> (out: bool)
    requires
        a.well(), b.well(), shown.well(),
        a.flags().len() == shown.flags().len() && b.flags().len() == shown.flags().len()
            ==> forall|row: int| 0 <= row < shown.flags().len() && #[trigger] shown.flags()[row] ==> a.flags()[row] == b.flags()[row],
    ensures out ==> a.flags() == b.flags(),
{
    if !marks_are_clear(a, rows, shown) { return false; }
    if !marks_are_clear(b, rows, shown) { return false; }
    proof { clear_marks_follow_from_the_rows(a.flags(), b.flags(), shown.flags()); }
    true
}

pub open spec fn itself() -> spec_fn(usize) -> int { |offset: usize| offset as int }

/// The rows that are shown have the same lengths.
pub open spec fn same_lengths(a: Seq<usize>, b: Seq<usize>, shown: Seq<bool>) -> bool {
    forall|row: int| 0 <= row < shown.len() && #[trigger] shown[row] ==> a[row + 1] - a[row] == b[row + 1] - b[row]
}

proof fn clear_offsets_follow_from_the_rows(a: Seq<usize>, b: Seq<usize>, shown: Seq<bool>, end: int)
    requires
        a.len() == shown.len() + 1, b.len() == shown.len() + 1, a[0] == b[0], same_lengths(a, b, shown),
        crate::under_null::empty_under_nulls(a, itself(), shown), crate::under_null::empty_under_nulls(b, itself(), shown),
        0 <= end <= shown.len(),
    ensures a[end] == b[end],
    decreases end,
{
    if end > 0 {
        let row = end - 1;
        clear_offsets_follow_from_the_rows(a, b, shown, row);
        if shown[row] { } else {
            assert(itself()(a[row]) == itself()(a[row + 1]));
            assert(itself()(b[row]) == itself()(b[row + 1]));
        }
    }
}

}

/// UNDER-NULL-3: the same of the offsets of texts and lists that begin at the same place.
#[verus_spec(out =>
    requires
        shown.well(), a@.len() > 0, b@.len() > 0, a@[0] == b@[0],
        a@.len() == shown.flags().len() + 1 && b@.len() == a@.len() ==> same_lengths(a@, b@, shown.flags()),
    ensures out ==> a@ == b@,
)]
fn equal_rows_have_equal_offsets(a: &[usize], b: &[usize], shown: Bits<'_>) -> bool {
    let own = {
        #[verus_spec(said => ensures said == *offset)]
        |offset: &usize| -> usize { *offset }
    };
    let clear = offsets_are_clear(a, shown, own);
    proof! { assert(reads_offset(own, itself())); }
    if !clear { return false; }
    let own = {
        #[verus_spec(said => ensures said == *offset)]
        |offset: &usize| -> usize { *offset }
    };
    let clear = offsets_are_clear(b, shown, own);
    if !clear { return false; }
    proof! {
        assert(reads_offset(own, itself()));
        assert forall|end: int| 0 <= end < a@.len() implies a@[end] == b@[end] by {
            clear_offsets_follow_from_the_rows(a@, b@, shown.flags(), end);
        }
        assert(a@ =~= b@);
    }
    true
}

verus! {

proof fn packed_places_follow_from_the_tags(tags: Seq<i8>, a: Seq<i32>, b: Seq<i32>, leg: i8, shown: Seq<bool>, takes_hidden: bool)
    requires packed(tags, a, leg, shown, takes_hidden), packed(tags, b, leg, shown, takes_hidden),
    ensures forall|row: int| 0 <= row < tags.len() && #[trigger] tags[row] == leg ==> a[row] == b[row],
{
    assert forall|row: int| 0 <= row < tags.len() && #[trigger] tags[row] == leg implies a[row] == b[row] by {
        assert(a[row] == named(tags, leg, row) && b[row] == named(tags, leg, row));
    }
}

/// UNDER-NULL-4: where a row lies in a leg follows from the tags, and the leg has no cell that no row names.
fn equal_tags_have_equal_places(tags: &[i8], a: &[i32], b: &[i32], leg: i8, shown: Option<Bits<'_>>, takes_hidden: bool) -> (out: Option<usize>)
    requires shown matches Some(shown) ==> shown.well(),
    ensures out matches Some(cells) ==> cells == named(tags@, leg, tags@.len() as int)
        && forall|row: int| 0 <= row < tags@.len() && #[trigger] tags@[row] == leg ==> a@[row] == b@[row],
{
    let Some(rows) = leg_rows(tags, a, leg, shown, takes_hidden) else { return None; };
    if leg_rows(tags, b, leg, shown, takes_hidden).is_none() { return None; }
    proof { packed_places_follow_from_the_tags(tags@, a@, b@, leg, shown_of(shown, tags@.len()), takes_hidden); }
    Some(rows.len())
}

}
