//! Select the refusal of a decoded record without constructing diagnostics.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Failure { Missing, Width(usize), Duplicate, Unordered }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn missing(width: Option<usize>) -> Failure {
    match width { Some(n) => Failure::Width(n), None => Failure::Missing }
}

pub(crate) open spec fn checked<T>(field: Option<T>, width: Option<usize>) -> Result<T, Failure> {
    match field { Some(value) => Ok(value), None => Err(missing(width)) }
}

pub(crate) open spec fn verdict(valid: bool, failure: Failure) -> Result<(), Failure> {
    if !valid { Err(failure) } else { Ok(()) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missing(width),
))]
pub(crate) fn field_failure(width: Option<usize>) -> Failure {
    match width { None => Failure::Missing, Some(n) => Failure::Width(n) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checked(value, width),
))]
pub(crate) fn field<T>(value: Option<T>, width: Option<usize>) -> Result<T, Failure> {
    match value {
        Some(item) => Ok(item),
        None => Err(field_failure(width)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checked(value, None),
))]
pub(crate) fn required<T>(value: Option<T>) -> Result<T, Failure> {
    field(value, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checked(value, Some(N)),
))]
pub(crate) fn fixed<const N: usize>(value: Option<[u8; N]>) -> Result<[u8; N], Failure> {
    field(value, Some(N))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == verdict(valid, failure),
))]
pub(crate) fn validate(valid: bool, failure: Failure) -> Result<(), Failure> {
    if valid { Ok(()) } else { Err(failure) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == verdict(new, Failure::Duplicate),
))]
pub(crate) fn once(new: bool) -> Result<(), Failure> {
    validate(new, Failure::Duplicate)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count >= 2,
))]
pub(crate) fn needs_order(count: usize) -> bool {
    count > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == verdict(ordered, Failure::Unordered),
))]
pub(crate) fn ascending(ordered: bool) -> Result<(), Failure> {
    validate(ordered, Failure::Unordered)
}
