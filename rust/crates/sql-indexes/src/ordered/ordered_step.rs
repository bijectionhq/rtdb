//! Which ordered indexes are declared, which claims they answer, and which bounds a claim carries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The number of columns that an ordered index may have.
pub(super) open spec fn is_width(count: int) -> bool { 1 <= count <= 16 }

/// The specification of the one version there is.
pub(super) open spec fn current(spec: Seq<u8>) -> bool { spec.len() == 1 && spec[0] == 1u8 }

}

/// Why an ordered index is not declared.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Undeclared {
    Columns,
    Partition,
    Option,
}

/// The side of a comparison that is the leading column.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Side {
    Left,
    /// The comparison is read the other way round.
    Right,
    Neither,
}

/// Whether an index can have `count` columns of which `distinct` differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (is_width(count as int) && distinct == count)))]
pub(super) fn columns_fit(count: usize, distinct: usize) -> bool {
    1 <= count && count <= 16 && distinct == count
}

/// Whether a column is none that a table stores: it has no name, or that of a system column other than the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!empty && (reserved ==> id))))]
pub(super) fn is_not_stored(empty: bool, reserved: bool, id: bool) -> bool {
    empty || (reserved && !id)
}

/// Why an index is refused, by the first reason of three. `unstored` says that some column is none that a table stores.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> is_width(count as int) && distinct == count && !unstored && partitions == 0 && options == 0,
        out == Some(Undeclared::Columns) <==> !is_width(count as int) || distinct != count || unstored,
        out == Some(Undeclared::Option) ==> partitions == 0 && options > 0,
))]
pub(super) fn undeclared(count: usize, distinct: usize, unstored: bool, partitions: usize, options: usize) -> Option<Undeclared> {
    if !columns_fit(count, distinct) || unstored {
        Some(Undeclared::Columns)
    } else if partitions != 0 {
        Some(Undeclared::Partition)
    } else if options != 0 {
        Some(Undeclared::Option)
    } else {
        None
    }
}

/// The specification that a new index gets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures current(out@)))]
pub(super) fn current_spec() -> Vec<u8> {
    let mut spec = Vec::new();
    spec.push(1u8);
    spec
}

/// Whether a stored specification is the one that a new index gets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> current(spec@)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
pub(super) fn is_current(spec: &[u8]) -> bool {
    spec.len() == 1 && spec[0] == 1
}

/// The byte that counts the bounds of a claim, which holds at most `u8::MAX` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bounds <= u8::MAX ==> out == bounds,
        bounds > u8::MAX ==> out == u8::MAX,
))]
pub(super) fn count_byte(bounds: usize) -> u8 {
    if bounds <= u8::MAX as usize { bounds as u8 } else { u8::MAX }
}

/// Whether a decoded claim leaves no byte behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> left > 0))]
pub(super) fn ends_there(left: usize) -> bool {
    left == 0
}

/// Whether an index claims to answer in order, and whether it claims to narrow the rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> ordered == Some(true),
        out.1 <==> bounds > 0,
))]
pub(super) fn claims(ordered: Option<bool>, bounds: usize) -> (bool, bool) {
    let in_order = match ordered {
        Some(leads) => leads,
        None => false,
    };
    (in_order, bounds > 0)
}

/// The side that is the leading column. The left one goes first where both are.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Left <==> left,
        out is Right <==> !left && right,
        out is Neither <==> !left && !right,
))]
pub(super) fn side(left: bool, right: bool) -> Side {
    if left {
        Side::Left
    } else if right {
        Side::Right
    } else {
        Side::Neither
    }
}

/// Whether the rows so far and the next one all have an order key. One without a key ends the ordered answer for good.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!bounded || !keyed)))]
pub(super) fn stays_ordered(bounded: bool, keyed: bool) -> bool {
    bounded && keyed
}
