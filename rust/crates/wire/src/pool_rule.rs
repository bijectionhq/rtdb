//! Cardinality of a database selector on the cell ingress.
//! Mounted by Verus area `wire_rules`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a request's database metadata did not carry exactly one value.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SoleHeaderFault {
    Missing,
    Duplicate,
}

/// Only a sole selector reaches the decoder, unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(value) => first == Some(value) && second is None,
        Err(SoleHeaderFault::Missing) => first is None,
        Err(SoleHeaderFault::Duplicate) => first is Some && second is Some,
    },
))]
pub fn check_sole_header<T>(first: Option<T>, second: Option<T>) -> Result<T, SoleHeaderFault> {
    match (first, second) {
        (None, _) => Err(SoleHeaderFault::Missing),
        (Some(_), Some(_)) => Err(SoleHeaderFault::Duplicate),
        (Some(value), None) => Ok(value),
    }
}
