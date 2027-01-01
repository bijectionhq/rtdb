//! How a page of rows goes through CASE, COALESCE, AND, OR, IN and BETWEEN: which rows are still open, when the page is
//! answered row by row, and what a joined truth keeps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How two operands are joined: AND and OR give a truth value, and `Every` says whether both are true, where false and unknown
/// are one answer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Connective {
    And,
    Or,
    Every,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Rows between two looks at a cancellation.
pub(super) open spec fn stride() -> int { 1024 }

/// The connective answers unknown apart from false.
pub(super) open spec fn tells_unknown(connective: Option<Connective>) -> bool {
    connective == Some(Connective::And) || connective == Some(Connective::Or)
}

}

/// Whether both operands have to be true. Then false decides alone, and otherwise true does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> connective is Or))]
pub(super) fn needs_both(connective: Connective) -> bool {
    match connective {
        Connective::And | Connective::Every => true,
        Connective::Or => false,
    }
}

/// Whether an unknown operand stays unknown. Of a predicate, which has no connective, only true counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tells_unknown(connective)))]
pub(super) fn keeps_unknown(connective: Option<Connective>) -> bool {
    match connective {
        Some(Connective::And) | Some(Connective::Or) => true,
        Some(Connective::Every) | None => false,
    }
}

/// Index only nontrivial lists bounded by the active page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cells == rows && 2 <= literals <= rows),
))]
pub(super) fn admits_literal_index(cells: usize, literals: usize, rows: usize) -> bool {
    cells == rows && literals > 1 && literals <= rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> keys > 8))]
pub(super) fn linear_lookup(keys: usize) -> bool {
    keys <= 8
}

/// Record one non-null cell in the current word before applying SQL null and negation rules.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bit < 64,
    ensures
        out.0 == (if hit { matched | (1u64 << bit) } else { matched }),
        out.1 == (present | (1u64 << bit)),
))]
pub(super) fn record_member(matched: u64, present: u64, bit: usize, hit: bool) -> (u64, u64) {
    let lane = 1u64 << bit;
    (if hit { matched | lane } else { matched }, present | lane)
}

/// Whether the asking rows are the whole page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asking == len))]
pub(super) fn whole_page(asking: usize, len: usize) -> bool {
    asking == len
}

/// Whether some rows of the page got no value, so that the result has a null for them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered < len))]
pub(super) fn leaves_gap(covered: usize, len: usize) -> bool {
    covered < len
}

/// The columns that the pieces are gathered from: one for each, and one null for the rows without a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !gap ==> out == pieces,
    gap && pieces < usize::MAX ==> out == pieces + 1,
    gap && pieces == usize::MAX ==> out == pieces,
))]
pub(super) fn gathered_columns(pieces: usize, gap: bool) -> usize {
    if gap && pieces < usize::MAX { pieces + 1 } else { pieces }
}

/// Whether no row is left that asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asking == 0))]
pub(super) fn none_ask(asking: usize) -> bool {
    asking == 0
}

/// Whether a page is read as a whole first. One row has no other row whose failure could come before its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> len <= 1))]
pub(super) fn many_rows(len: usize) -> bool {
    len > 1
}

/// Whether a failed page is read again row by row, to report the failure that the first row reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (len > 1 && of_a_row)))]
pub(super) fn replays(len: usize, of_a_row: bool) -> bool {
    len > 1 && of_a_row
}

/// Whether a loop over rows looks at the cancellation before `row`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> row as int % stride() == 0))]
pub(super) fn looks_up(row: usize) -> bool {
    row % 1024 == 0
}

/// Whether a comparison for equality is unknown without a look at the values.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!left_null && !right_null)))]
pub(super) fn unknown_equality(left_null: bool, right_null: bool) -> bool {
    left_null || right_null
}

/// Whether a boolean column has to say which of its rows are known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> unknown == 0))]
pub(super) fn has_unknown(unknown: usize) -> bool {
    unknown > 0
}

/// Whether rows follow the last complete word of a bitmap, so that one more word holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> remainder > 0))]
pub(super) fn has_partial_word(remainder: usize) -> bool {
    remainder != 0
}

/// The words of the rows that are known and true. A word without a partner has no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() <= value@.len(), out@.len() <= known@.len(),
    out@.len() == value@.len() || out@.len() == known@.len(),
    forall|i: int| 0 <= i < out@.len() ==> #[trigger] out@[i] == value@[i] & known@[i],
))]
pub(super) fn true_words(value: &[u64], known: &[u64]) -> Vec<u64> {
    let len = if value.len() <= known.len() { value.len() } else { known.len() };
    let mut out: Vec<u64> = Vec::with_capacity(len);
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= len, len <= value@.len(), len <= known@.len(),
            out@.len() == at,
            forall|i: int| 0 <= i < at ==> #[trigger] out@[i] == value@[i] & known@[i],
        decreases len - at,
    ))]
    while at < len {
        out.push(value[at] & known[at]);
        at += 1;
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count == 1 && positions == len),
))]
pub(crate) fn only_piece(count: usize, positions: usize, len: usize) -> bool {
    count == 1 && whole_page(positions, len)
}
