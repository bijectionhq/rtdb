//! What the metadata commands list: which rows the filters leave, and the numbers of
//! the `SqlInfo` union.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A filter that the command left out lets every name through.
pub open spec fn passes(matched: Option<bool>) -> bool { matched != Some(false) }

/// The place of a value in the union: the strings are its first child and the bitmasks its fourth.
pub open spec fn slot(text: bool) -> i8 { if text { 0i8 } else { 3i8 } }

}

/// Whether a filter leaves a name in. `matched` is none where the command has no such filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passes(matched)))]
pub(super) fn admits(matched: Option<bool>) -> bool {
    match matched {
        Some(matched) => matched,
        None => true,
    }
}

/// Whether the objects of a database are listed: the command asks for their kind, and its filter leaves the database in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (wanted && passes(matched))))]
pub(super) fn lists_database(wanted: bool, matched: Option<bool>) -> bool {
    wanted && admits(matched)
}

/// Whether the schema of a table was not listed yet. The tables come in the order of their schemas, so only the last schema
/// can be the same one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_as_last != Some(true)))]
pub(super) fn is_new_schema(same_as_last: Option<bool>) -> bool {
    match same_as_last {
        Some(same) => !same,
        None => true,
    }
}

/// Whether a command asks for base tables, the only kind there is: it names no kind, or this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (kinds == 0 || named)))]
pub(super) fn wants_tables(kinds: usize, named: bool) -> bool {
    kinds == 0 || named
}

/// Whether a command asks for one piece of information: it names none, or this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (asked > 0 ==> named)))]
pub(super) fn info_asked(asked: usize, named: bool) -> bool {
    if asked == 0 { true } else { named }
}

/// A timeout in the milliseconds of an `Int32`. A longer one is told as the longest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        millis <= i32::MAX ==> out == millis,
        millis > i32::MAX ==> out == i32::MAX,
))]
pub(super) fn timeout_millis(millis: u128) -> i32 {
    if millis <= i32::MAX as u128 { millis as i32 } else { i32::MAX }
}

/// The offset of the next value in its child of the union, if an `Int32` holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> taken <= i32::MAX,
        out is Some ==> out->0 == taken,
))]
pub(super) fn union_offset(taken: usize) -> Option<i32> {
    if taken <= i32::MAX as usize { Some(taken as i32) } else { None }
}

/// The type id of a value in the union.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slot(text)))]
pub(super) fn union_slot(text: bool) -> i8 {
    if text { 0 } else { 3 }
}
