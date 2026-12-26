//! Custody row selections, deadline binding and refusal of missing duty inputs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Missing {
    Enrollment,
    Address,
    WakeKey,
    ObservedWake,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn required<T>(value: Option<T>, reason: Missing) -> Result<T, Missing> {
    match value { Some(v) => Ok(v), None => Err(reason) }
}

pub(crate) open spec fn row(index: u32) -> Option<u32> { Some(index) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == required(value, reason),
))]
pub(crate) fn require<T>(value: Option<T>, reason: Missing) -> Result<T, Missing> {
    match value { None => Err(reason), Some(v) => Ok(v) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == required(value, Missing::Enrollment),
))]
pub(crate) fn enrollment<T>(value: Option<T>) -> Result<T, Missing> {
    require(value, Missing::Enrollment)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == required(value, Missing::Address),
))]
pub(crate) fn fired<T>(value: Option<T>) -> Result<T, Missing> {
    require(value, Missing::Address)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == required(value, Missing::WakeKey),
))]
pub(crate) fn wake_key<T>(value: Option<T>) -> Result<T, Missing> {
    require(value, Missing::WakeKey)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == required(value, Missing::ObservedWake),
))]
pub(crate) fn observed<T>(value: Option<T>) -> Result<T, Missing> {
    require(value, Missing::ObservedWake)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == row(index),
))]
pub(crate) fn put_row(index: u32) -> Option<u32> {
    Some(index)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key, purpose, at_micros),
))]
pub(crate) fn deadline<K, P>(key: K, purpose: P, at_micros: i64) -> (K, P, i64) {
    (key, purpose, at_micros)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some((id, place)),
))]
pub(crate) fn delete_target<I, P>(id: I, place: P) -> Option<(I, P)> {
    Some((id, place))
}
