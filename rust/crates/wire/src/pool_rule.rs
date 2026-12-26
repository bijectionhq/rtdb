//! Verified cardinality rule for the sole request-level pool target header (`x-rtdb-pool-target-bin`).
//! Mounted by Verus area `wire_rules`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a request's pool target metadata did not carry exactly one value.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
