//! What a stored version says of its place, its times and its columns when it is read as a typed row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Both hold the same bytes.
pub open spec fn same_bytes(one: Seq<u8>, other: Seq<u8>) -> bool {
    one.len() == other.len() && forall|i: int| 0 <= i < one.len() ==> #[trigger] one[i] == other[i]
}

/// Where a valid time ends that names no end.
pub open spec fn end_of(to: Option<i64>) -> i64 {
    match to { Some(end) => end, None => i64::MAX }
}

}

/// Where the value of a column comes from.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ColumnSource {
    /// The version was put with the column, or could have been.
    Stored,
    /// The column came later, and its default stands in.
    Default,
    /// The column came later and has no default.
    Absent,
}

/// A compact binary list can represent a vector only when it has no components.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> components == 0,
))]
pub(super) fn binary_list_fits_vector(components: usize) -> bool {
    components == 0
}

/// Whether a stored decimal has the one form that a typed column reads: 128 bits in 16 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> width == 128 && bytes == 16,
))]
pub(super) fn is_whole_decimal(width: u16, bytes: usize) -> bool {
    width == 128 && bytes == 16
}

/// Whether two byte strings are the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_bytes(one@, other@),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn same(one: &[u8], other: &[u8]) -> bool {
    if one.len() != other.len() {
        return false;
    }
    let mut seen: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            seen <= one@.len(),
            one@.len() == other@.len(),
            forall|i: int| 0 <= i < seen ==> #[trigger] one@[i] == other@[i],
        decreases one@.len() - seen,
    ))]
    while seen < one.len() {
        if one[seen] != other[seen] {
            return false;
        }
        seen += 1;
    }
    true
}

/// Whether a version stands under its own key: it names a place, and that of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match place { Some(held) => out == same_bytes(held@, keyed@), None => !out },
))]
pub(super) fn names_place(place: Option<&[u8]>, keyed: &[u8]) -> bool {
    match place {
        Some(held) => same(held, keyed),
        None => false,
    }
}

/// Whether the place of a version is taken from its key, because nobody can tell its cell and the key has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> untold && keyed,
))]
pub(super) fn takes_key_place(untold: bool, keyed: bool) -> bool {
    untold && keyed
}

/// The bounds that a row is stored with, or none in a table without valid time, where a row holds over all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> valid_time,
        out matches Some(bounds) ==> bounds.0 == from && bounds.1 == end_of(to),
))]
pub(super) fn own_bounds(valid_time: bool, from: i64, to: Option<i64>) -> Option<(i64, i64)> {
    if !valid_time {
        return None;
    }
    match to {
        Some(end) => Some((from, end)),
        None => Some((from, i64::MAX)),
    }
}

/// The bounds that a row shows of those it was stored with, or none in a table without valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> valid_time,
        out matches Some(bounds) ==> bounds.0 == lower && bounds.1 == upper,
))]
pub(super) fn shown_bounds(valid_time: bool, lower: i64, upper: i64) -> Option<(i64, i64)> {
    if valid_time { Some((lower, upper)) } else { None }
}

/// The end of a row, which only a table with expiry has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if expires { stored } else { None },
))]
pub(super) fn shown_expiry(expires: bool, stored: Option<i64>) -> Option<i64> {
    if expires { stored } else { None }
}

/// Whether a reader wants a column. `named` is none where it asked for every one, and else says whether it named this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> named != Some(false),
))]
pub(super) fn is_wanted(named: Option<bool>) -> bool {
    match named {
        Some(named) => named,
        None => true,
    }
}

/// Where a column is read from. `default` is none where the column has no default, and else says whether that one is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stored <==> !predates,
        out is Default <==> predates && default == Some(false),
        out is Absent <==> predates && default != Some(false),
))]
pub(super) fn column_source(predates: bool, default: Option<bool>) -> ColumnSource {
    if !predates {
        return ColumnSource::Stored;
    }
    match default {
        Some(false) => ColumnSource::Default,
        Some(true) | None => ColumnSource::Absent,
    }
}

/// Whether no older version of a row can show: a table without valid time shows the newest alone, and nothing is left of a covered time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> valid_time && !covered,
))]
pub(super) fn ends_versions(valid_time: bool, covered: bool) -> bool {
    !valid_time || covered
}

/// How many cells a row of so many columns can take: one for each, and those of its place, its units and its expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        columns <= usize::MAX - 3 ==> out == columns + 3,
        out >= columns,
))]
pub(super) fn cell_room(columns: usize) -> usize {
    if columns <= usize::MAX - 3 { columns + 3 } else { columns }
}

/// Whether the newest put of a row without valid time shows: the reader admits it, and it holds over some time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> (!admitted || lower >= upper),
))]
pub(super) fn shows_newest(admitted: bool, lower: i64, upper: i64) -> bool {
    admitted && lower < upper
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_newest_put_shows_when_admitted_over_some_time() {
        assert!(super::shows_newest(true, 1, 2));
        assert!(!super::shows_newest(false, 1, 2));
        assert!(!super::shows_newest(true, 2, 2));
    }
}
