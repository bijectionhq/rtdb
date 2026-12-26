//! Where an ordered entry starts, when it belongs to a row, and when its logical key changes.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start <= key@.len(),
        out matches Some(rest) ==> rest@ == key@.subrange(start as int, key@.len() as int),
))]
pub(super) fn suffix(key: &[u8], start: usize) -> Option<&[u8]> {
    if start > key.len() { return None; }
    let (_, rest) = key.split_at(start);
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= key@.subrange(start as int, key@.len() as int)); }
    Some(rest)
}

/// The direction and the range that supplied an entry cannot split a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match next {
        None => false,
        Some((key, origin)) => key@ == suffix@ && origin@ == place@,
    },
))]
pub(super) fn tied(reverse: bool, suffix: &[u8], place: &[u8], next: Option<(&[u8], &[u8])>) -> bool {
    match next {
        None => false,
        Some((key, origin)) => matches!(super::selection::ordered_position(reverse, key, origin, suffix, place), Ordering::Equal),
    }
}

/// Consecutive slices of one key contribute just the first key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        *final(previous) == Some(key),
        out == match *old(previous) {
            None => true,
            Some(last) => last@ != key@,
        },
))]
pub(super) fn first_of_key<'a>(previous: &mut Option<&'a [u8]>, key: &'a [u8]) -> bool {
    let first = match *previous {
        None => true,
        Some(last) => last.len() != key.len() || !matches!(rtdb_value::lex_native::compare(last, key), Ordering::Equal),
    };
    *previous = Some(key);
    first
}
