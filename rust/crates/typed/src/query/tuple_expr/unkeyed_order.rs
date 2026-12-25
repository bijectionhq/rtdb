//! The order of two values of one kind that is no number and that no ordered index holds: the one of their bytes. It says
//! nothing of the values. It breaks a tie the same way for a page of groups, for the cursor that resumes it, for a rank and
//! for a live view, and it ties two values exactly where their bytes are the same.
//!
//! The Verus area `every_value_order` proves that with it the order of all values is lawful. The premise is that the maps in
//! a value were built by the order of their names ([`well_kept`]).

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex_native;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::byte_order_keys::byte_order;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::count_contributors::value_bytes::{Said, code, formed, means, one_reading, room, sound};
use crate::{count_contributors::shown_value, model::Value};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Whether the maps in a value were built by the order of their names.
pub open spec fn well_kept(value: Value) -> bool { sound(value) }

/// The bytes of a value, or nothing where no count has room for them.
pub open spec fn shown(value: Value) -> Option<Seq<u8>> {
    if room(0, value, usize::MAX as nat, true) {
        Some(code(choose|said: Said| #[trigger] means(said, value, true) && formed(said)))
    } else {
        None
    }
}

/// A value without bytes comes first.
pub open spec fn by_bytes(left: Option<Seq<u8>>, right: Option<Seq<u8>>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(left), Some(right)) => byte_order(left, right),
    }
}

pub open spec fn unkeyed_order(left: Value, right: Value) -> Ordering { by_bytes(shown(left), shown(right)) }

/// Whatever was written of a value are its bytes.
proof fn what_was_written_is_shown(value: Value, bytes: Seq<u8>)
    requires
        sound(value), room(0, value, usize::MAX as nat, true),
        exists|said: Said| #[trigger] means(said, value, true) && formed(said) && bytes == code(said),
    ensures shown(value) == Some(bytes),
{
    let said = choose|said: Said| #[trigger] means(said, value, true) && formed(said) && bytes == code(said);
    let other = choose|said: Said| #[trigger] means(said, value, true) && formed(said);
    one_reading(said, other, value, true);
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires well_kept(*left), well_kept(*right),
    ensures out == unkeyed_order(*left, *right),
))]
pub(super) fn unkeyed(left: &Value, right: &Value) -> Ordering {
    let (one, other) = (shown_value(left), shown_value(right));
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if let Some(bytes) = one { what_was_written_is_shown(*left, bytes@); }
        if let Some(bytes) = other { what_was_written_is_shown(*right, bytes@); }
    }
    match (one, other) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(one), Some(other)) => lex_native::compare(one.as_slice(), other.as_slice()),
    }
}
