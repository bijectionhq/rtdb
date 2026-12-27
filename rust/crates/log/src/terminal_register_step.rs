//! Terminal successor terms and evidence retained by reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn terms<T, C, D>(next: T, cut: C, digest: D) -> (T, C, D, u64) {
    (next, cut, digest, 0u64)
}

pub open spec fn memo<T, D>(next: Option<T>, digest: D) -> Option<(T, D)> {
    match next { None => None, Some(db) => Some((db, digest)) }
}

pub open spec fn checked<T, E>(record: T, check: Result<(), E>) -> Result<Option<T>, E> {
    match check { Ok(()) => Ok(Some(record)), Err(error) => Err(error) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == terms(next, cut, digest),
))]
pub(crate) fn successor_terms<T, C, D>(next: T, cut: C, digest: D) -> (T, C, D, u64) {
    (next, cut, digest, 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == memo(next, digest),
))]
pub(crate) fn memo_parts<T, D>(next: Option<T>, digest: D) -> Option<(T, D)> {
    match next { Some(db) => Some((db, digest)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (recorded == Some((position, successor, digest))),
))]
pub(crate) fn matches_decision(
    position: u64, successor: u128, digest: [u8; 32], recorded: Option<(u64, u128, [u8; 32])>,
) -> bool {
    let Some((through, next, capture)) = recorded else { return false };
    if through != position || next != successor { return false; }
    if capture != digest { return false; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(capture@ =~= digest@); assert(capture =~= digest); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checked(record, check),
))]
pub(crate) fn checked_record<T, E>(record: T, check: Result<(), E>) -> Result<Option<T>, E> {
    match check {
        Ok(()) => Ok(Some(record)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record { Some(drop) => drop, None => None },
))]
pub(crate) fn drop_witness<T>(record: Option<Option<T>>) -> Option<T> {
    match record { None => None, Some(witness) => witness }
}
