//! Enrollment wire order, fence pagination and stamp visibility.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn follows(comparison: Option<bool>) -> bool {
    comparison != Some(false)
}

pub open spec fn visible(same_namespace: bool, comparison: Option<bool>) -> bool {
    same_namespace && follows(comparison)
}

pub open spec fn cursor(ledger: Seq<u8>, database: Seq<u8>) -> Seq<u8> {
    ledger + database
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (encoded <= maximum),
))]
pub(super) fn reply_fits(encoded: usize, maximum: usize) -> bool {
    maximum >= encoded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> wire@.len() == 32,
        out matches Some(pair) ==> pair.0@ == wire@.subrange(0, 16) && pair.1@ == wire@.subrange(16, 32),
))]
pub(super) fn enrollment_pair(wire: &[u8]) -> Option<(&[u8], &[u8])> {
    if wire.len() != 32 { None } else { Some(wire.split_at(16)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> wire@.len() == 32,
        out matches Some((ledger, database)) ==> ledger@ == wire@.subrange(0, 16)
            && database@ == wire@.subrange(16, 32),
))]
pub(super) fn read_cursor(wire: &[u8]) -> Option<([u8; 16], [u8; 16])> {
    let (first, last) = enrollment_pair(wire)?;
    let mut ledger = [0u8; 16];
    let mut database = [0u8; 16];
    ledger.copy_from_slice(first);
    database.copy_from_slice(last);
    Some((ledger, database))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == cursor(ledger@, database@),
))]
pub(super) fn enrollment_key(ledger: &[u8; 16], database: &[u8; 16]) -> Vec<u8> {
    let mut key = Vec::with_capacity(32);
    key.extend_from_slice(ledger);
    key.extend_from_slice(database);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> follows(comparison),
))]
pub(super) fn after_cursor(comparison: Option<bool>) -> bool {
    match comparison {
        None => true,
        Some(greater) => greater,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> visible(same_namespace, comparison),
))]
pub(super) fn listed(same_namespace: bool, comparison: Option<bool>) -> bool {
    same_namespace && after_cursor(comparison)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left@ =~= right@),
))]
pub(super) fn same_namespace(left: &[u8], right: &[u8]) -> bool {
    left == right
}

/// A confirmation expires when either the database or its incarnation marker changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (in_namespace && held == current),
))]
pub(super) fn current_confirmation(in_namespace: bool, held: (u128, u64), current: (u128, u64)) -> bool {
    in_namespace && held.0 == current.0 && held.1 == current.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match generation { Some(value) => value, None => 0u64 },
))]
pub(super) fn stamp_floor(generation: Option<u64>) -> u64 {
    match generation {
        Some(value) => value,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (issuer == database),
))]
pub(super) fn local_ledger(issuer: u128, database: u128) -> bool {
    database == issuer
}
