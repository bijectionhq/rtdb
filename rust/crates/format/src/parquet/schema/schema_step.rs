//! Which leg of an event union a row takes, which row of the leg it is, and which columns a projection reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a row of a dense union says of one leg.
#[derive(Clone, Copy)]
pub(super) enum LegRow {
    /// The row takes another leg.
    Other,
    Held,
    /// The row takes this leg past its end.
    Outside,
}

/// Where the rows of a decoded leg come from.
#[derive(Clone, Copy)]
pub(super) enum LegSource {
    /// A leg without values, which only counts its rows.
    Nulls,
    Empty,
    /// One null, for the rows that no leg took.
    OneNull,
    /// The stored column as it is.
    Whole,
    /// The rows of the stored column that take the leg.
    Taken,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The type id of the redacted leg, which comes last.
pub open spec fn last_tag(has_put: bool) -> i8 {
    if has_put { 3 } else { 2 }
}
}

/// Whether a leg stands at its type id under its name and with its type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id == tag && named && typed),
))]
pub(super) fn is_leg(id: i8, tag: i8, named: bool, typed: bool) -> bool {
    id == tag && named && typed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == last_tag(has_put),
))]
pub(super) fn redacted_tag(has_put: bool) -> i8 {
    if has_put { 3 } else { 2 }
}

/// The type id of the leg that a stored op code names. `None` where the schema has no such leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        code == 0 || code == 1 ==> out == Some(code),
        code == 2 ==> out == (if has_put { Some(2i8) } else { None }),
        code == 3 ==> out == (if has_redacted { Some(last_tag(has_put)) } else { None }),
        code < 0 || code > 3 ==> out is None,
))]
pub(super) fn leg_of(code: i8, has_put: bool, has_redacted: bool) -> Option<i8> {
    if code == 0 || code == 1 {
        Some(code)
    } else if code == 2 && has_put {
        Some(2)
    } else if code == 3 && has_redacted {
        Some(redacted_tag(has_put))
    } else {
        None
    }
}

/// Whether a row is a put whose payload stands at the row itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (code == 2 && offset as int == row as int),
))]
pub(super) fn is_put_in_place(code: i8, row: usize, offset: i32) -> bool {
    code == 2 && offset >= 0 && offset as usize == row
}

/// Whether the put leg is the put column already: each row is a put in its place, and none is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (in_place && held == rows && nulls == 0),
))]
pub(super) fn is_put_column(in_place: bool, held: usize, nulls: usize, rows: usize) -> bool {
    in_place && held == rows && nulls == 0
}

/// What a row that points at `offset` says of a leg of `length` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Other <==> !takes,
        out is Held <==> (takes && 0 <= offset && (offset as int) < length as int),
))]
pub(super) fn leg_row(takes: bool, offset: i32, length: usize) -> LegRow {
    if !takes {
        LegRow::Other
    } else if offset >= 0 && (offset as usize) < length {
        LegRow::Held
    } else {
        LegRow::Outside
    }
}

/// The offset of the next row of a leg that holds `count`. `None` past what an offset can say.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(offset) ==> (offset as int == count as int),
        out is None ==> count as int > 0x7fff_ffff,
))]
pub(super) fn next_offset(count: usize) -> Option<i32> {
    if count <= 0x7fff_ffff { Some(count as i32) } else { None }
}

/// Where a leg with `count` of `rows` rows comes from. `stands_in` says whether rows without a leg point at its first row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nulls <==> null,
        !null && count == 0 ==> out == (if stands_in { LegSource::OneNull } else { LegSource::Empty }),
        !null && count > 0 && count == rows ==> out is Whole,
        !null && count > 0 && count != rows ==> out is Taken,
))]
pub(super) fn leg_source(null: bool, count: usize, rows: usize, stands_in: bool) -> LegSource {
    if null {
        LegSource::Nulls
    } else if count == 0 {
        if stands_in { LegSource::OneNull } else { LegSource::Empty }
    } else if count == rows {
        LegSource::Whole
    } else {
        LegSource::Taken
    }
}

/// Whether a child changes on the way to Parquet, which stores a required null column as a nullable one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!changes && (nullable || !null)),
))]
pub(super) fn child_changes(changes: bool, nullable: bool, null: bool) -> bool {
    changes || (!nullable && null)
}

/// Whether a projection reads a child of the put leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested || (with_id && is_id)),
))]
pub(super) fn reads_child(with_id: bool, is_id: bool, requested: bool) -> bool {
    (with_id && is_id) || requested
}

/// Whether a projection reads a Parquet leaf. `child` says whether it reads the child of the put leg above the leaf, and
/// is `None` for the put leg itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !in_put ==> out, in_put ==> (out <==> child == Some(true)),
))]
pub(super) fn reads_leaf(in_put: bool, child: Option<bool>) -> bool {
    !in_put || match child { Some(read) => read, None => false }
}

/// Whether a stored union has its tag and one column for each leg.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns as int == legs as int + 1),
))]
pub(super) fn is_tagged_width(columns: usize, legs: usize) -> bool {
    columns > 0 && columns - 1 == legs
}

/// Whether the op column gives each row one code.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (codes == rows && nulls == 0),
))]
pub(super) fn is_op_column(codes: usize, nulls: usize, rows: usize) -> bool {
    codes == rows && nulls == 0
}

/// Whether a stored put payload is the logical one already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!changes && !masked && same_fields),
))]
pub(super) fn is_logical_put(changes: bool, masked: bool, same_fields: bool) -> bool {
    !changes && !masked && same_fields
}
