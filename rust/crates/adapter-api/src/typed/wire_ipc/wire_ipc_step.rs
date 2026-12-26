//! Which columns, ranks, origins and sizes of an Arrow IPC stream stand for typed rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a column of dynamic type holds its values.
#[derive(Clone, Copy)]
pub(super) enum ColumnForm {
    /// It has no type, so each value is null.
    AllNull,
    /// Each value is an encoded message.
    WireValue,
    /// It says that it holds encoded messages, and its type can hold none.
    Malformed,
    /// Its field names the type of its values.
    Typed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `n`, or the largest `usize` where `n` lies above it.
pub open spec fn capped(n: int) -> int { if n <= usize::MAX { n } else { usize::MAX as int } }

/// The origin that a position stands for. No commit has the position zero.
pub open spec fn origin_of(position: u64) -> Option<u64> { if position == 0 { None } else { Some(position) } }

/// A rank stands for a row of the table that its component reads, within the window.
pub open spec fn ranked_within(rank: Option<u32>, same_table: bool, window: u32) -> bool {
    rank matches Some(rank) ==> 1 <= rank <= window && same_table
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AllNull <==> untyped,
        out is WireValue <==> !untyped && tagged && binary,
        out is Malformed <==> !untyped && tagged && !binary,
        out is Typed <==> !untyped && !tagged,
))]
pub(super) fn column_form(untyped: bool, tagged: bool, binary: bool) -> ColumnForm {
    if untyped {
        ColumnForm::AllNull
    } else if !tagged {
        ColumnForm::Typed
    } else if binary {
        ColumnForm::WireValue
    } else {
        ColumnForm::Malformed
    }
}

/// The sum, or the largest `usize` where the sum lies above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(total + more)))]
pub(super) fn bounded_sum(total: usize, more: usize) -> usize {
    if more <= usize::MAX - total { total + more } else { usize::MAX }
}

/// The product, or the largest `usize` where the product lies above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(count * width)))]
pub(super) fn bounded_product(count: usize, width: usize) -> usize {
    match count.checked_mul(width) {
        Some(product) => product,
        None => usize::MAX,
    }
}

/// What is left of `whole` without `gone`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if gone <= whole { whole - gone } else { 0 }),
))]
pub(super) fn rest_of(whole: usize, gone: usize) -> usize {
    if gone <= whole { whole - gone } else { 0 }
}

/// What a column costs an overlay: for each value that is there a byte and the column's name, and `inner` for what they hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(capped(present * capped(name + 1)) + inner),
))]
pub(super) fn value_charge(present: usize, name: usize, inner: usize) -> usize {
    let each = bounded_sum(name, 1);
    bounded_sum(bounded_product(present, each), inner)
}

/// The bytes between the first offset of a column and its last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        last <= first ==> out == 0,
        first < last && last - first <= i32::MAX ==> out == last - first,
        last - first > i32::MAX ==> out == i32::MAX,
))]
pub(super) fn offset_bytes(first: i32, last: i32) -> usize {
    if last <= first {
        0
    } else if first < 0 && last > i32::MAX + first {
        i32::MAX as usize
    } else {
        (last - first) as usize
    }
}

/// The items that each list of a fixed length holds. A length below zero holds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures length < 0 ==> out == 0, length >= 0 ==> out == length,
))]
pub(super) fn fixed_items(length: i32) -> usize {
    if length < 0 { 0 } else { length as usize }
}

/// Whether a batch takes an overlay above its limits: `rows` more edits after `edits`, or `held` bytes of values. The charge
/// of an overlay counts no null of a list, so twice the bytes have room here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (rows == 0 || edits + rows <= most_edits) && held <= 2 * most_bytes,
))]
pub(super) fn overlay_too_large(rows: usize, edits: usize, most_edits: usize, held: usize, most_bytes: usize) -> bool {
    rows > rest_of(most_edits, edits) || rest_of(held, most_bytes) > most_bytes
}

/// Whether a batch shows one group twice. A group has a key of its own, so rows without a single value are at most one group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (valueless ==> rows <= 1)))]
pub(super) fn repeats_group(rows: usize, valueless: bool) -> bool {
    valueless && rows > 1
}

/// Whether one of the columns that a row needs is null there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < nulls@.len() && #[trigger] nulls@[i],
))]
pub(super) fn lacks_any(nulls: &[bool]) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= nulls@.len(),
            forall|i: int| 0 <= i < at ==> !#[trigger] nulls@[i],
        decreases nulls@.len() - at,
    ))]
    while at < nulls.len() {
        if nulls[at] {
            return true;
        }
        at += 1;
    }
    false
}

/// Whether a component may give the rank to a hit. One that did not find the hit gives none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ranked_within(rank, same_table, window)))]
pub(super) fn rank_admitted(rank: Option<u32>, same_table: bool, window: u32) -> bool {
    match rank {
        Some(rank) => 1 <= rank && rank <= window && same_table,
        None => true,
    }
}

/// Whether a hit has one slot for each component, a rank in one of them at least, and a score that ranks can add up to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> slots == components && found && admitted && finite && !negative,
))]
pub(super) fn hit_admitted(slots: usize, components: usize, found: bool, admitted: bool, finite: bool, negative: bool) -> bool {
    slots == components && found && admitted && finite && !negative
}

/// The position that a stream writes for an origin. A staged row has none, for which zero stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures committed matches Some(position) ==> out == position, committed is None ==> out == 0,
))]
pub(super) fn origin_word(committed: Option<u64>) -> u64 {
    match committed {
        Some(position) => position,
        None => 0,
    }
}

/// The position of the commit that a row came from, or `None` for a staged row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == origin_of(position)))]
pub(super) fn committed_at(position: u64) -> Option<u64> {
    if position == 0 { None } else { Some(position) }
}

/// Whether an origin may name a database. A staged row came from none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (names_database ==> origin_of(position) is Some)))]
pub(super) fn origin_agrees(position: u64, names_database: bool) -> bool {
    position != 0 || !names_database
}

/// The first instant at which a row is valid. One without a start was always valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures from matches Some(start) ==> out == start, from is None ==> out == i64::MIN,
))]
pub(super) fn valid_start(from: Option<i64>) -> i64 {
    match from {
        Some(start) => start,
        None => i64::MIN,
    }
}
