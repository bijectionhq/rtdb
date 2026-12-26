//! A whole-row erase asks for each distinct content above the last erase, across all sources.

#![allow(unexpected_cfgs)]

use rtdb_format::event::Operation;
use super::later::{Precedence, is_later};
#[cfg(verus_keep_ghost)]
use super::later::covers;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Arrival<T> {
    Ignore,
    Erase(Precedence),
    Put(T),
}

/// A put and an erase compete at the full position, including the ordinal.
/// A delete or redaction never hides a version that an earlier reader could have seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match floor {
            Some(held) if covers(held, at) => out is Ignore,
            None | Some(_) => match operation {
                Operation::Put(body) => out == Arrival::Put(body),
                Operation::Erase => out == Arrival::<T>::Erase(at),
                Operation::Delete(_) | Operation::Redacted => out is Ignore,
            },
        },
))]
pub(super) fn arrival<T, U>(floor: Option<Precedence>, at: Precedence, operation: Operation<T, U>) -> Arrival<T> {
    if !is_later(floor, at) { return Arrival::Ignore; }
    match operation {
        Operation::Put(body) => Arrival::Put(body),
        Operation::Erase => Arrival::Erase(at),
        Operation::Delete(_) | Operation::Redacted => Arrival::Ignore,
    }
}

/// When the content is already known, keep its newest witness with its own position.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        *final(held) == if covers(old(held).0, at) { *old(held) } else { (at, value) },
        covers(final(held).0, at),
        covers(final(held).0, old(held).0),
))]
pub(super) fn keep_newest<T>(held: &mut (Precedence, T), at: Precedence, value: T) {
    if is_later(Some(held.0), at) { *held = (at, value); }
}

/// Count a new entry and its key once, even when the sum exceeds the largest representable charge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !fresh { held as int }
        else if held + key + value <= usize::MAX { held + key + value }
        else { usize::MAX as int },
))]
pub(super) fn charge(held: usize, fresh: bool, key: usize, value: usize) -> usize {
    if !fresh { return held; }
    let Some(with_key) = held.checked_add(key) else { return usize::MAX };
    match with_key.checked_add(value) {
        Some(total) => total,
        None => usize::MAX,
    }
}
