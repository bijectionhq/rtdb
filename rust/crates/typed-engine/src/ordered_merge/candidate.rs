//! Where an ordered entry starts, when it belongs to a row, and when its logical key changes.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::ordered_merge::selection::Head;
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

pub(super) struct ShortKey;

/// An exhausted range has no suffix. A key exactly as long as its prefix offers an empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (key, out) {
        (None, Ok(None)) => true,
        (Some(bytes), Ok(Some(rest))) => start <= bytes@.len()
            && rest@ == bytes@.subrange(start as int, bytes@.len() as int),
        (Some(bytes), Err(_)) => start > bytes@.len(),
        _ => false,
    },
))]
pub(super) fn offered(key: Option<&[u8]>, start: usize) -> Result<Option<&[u8]>, ShortKey> {
    match key {
        None => Ok(None),
        Some(bytes) => match suffix(bytes, start) {
            Some(rest) => Ok(Some(rest)),
            None => Err(ShortKey),
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (suffix, place, range)))]
pub(super) fn head_seat<'a>(suffix: &'a [u8], place: &'a [u8], range: usize) -> Head<'a> {
    (suffix, place, range)
}

/// A candidate's position ignores which range supplied it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match head { None => None, Some(seat) => Some((seat.0, seat.1)) },
))]
pub(super) fn position_of<'a>(head: Option<Head<'a>>) -> Option<(&'a [u8], &'a [u8])> {
    match head { None => None, Some((suffix, place, _)) => Some((suffix, place)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match head { None => None, Some(seat) => Some(seat.2) },
))]
pub(super) fn range_of(head: Option<Head<'_>>) -> Option<usize> {
    match head { None => None, Some((_, _, range)) => Some(range) }
}

/// Each tie stores a slice pointer, so even a full allocation leaves room to count the first entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ties < usize::MAX, ensures out == ties + 1))]
pub(super) fn entry_count(ties: usize) -> usize { 1 + ties }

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
        Some((key, origin)) => matches!(rtdb_typed_model::ordered_merge::selection::ordered_position(reverse, key, origin, suffix, place), Ordering::Equal),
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
