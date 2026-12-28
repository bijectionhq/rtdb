//! Initial evidence for an uncovered range and the database binding of a fresh read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::kernel_step::FamilyReaders;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn unobserved_range(recorded: bool, readers: FamilyReaders, accounted: bool) -> bool {
    !recorded && readers is Unknown && !accounted
}

pub open spec fn scoped<T>(database: u128, observation: T) -> (u128, T) {
    (database, observation)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Unknown,
))]
pub(crate) fn initial_readers() -> FamilyReaders {
    FamilyReaders::Unknown
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out,
))]
pub(crate) fn initial_incident() -> bool {
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures unobserved_range(out.0, out.1, out.2),
))]
pub(crate) fn initial_range() -> (bool, FamilyReaders, bool) {
    (initial_incident(), initial_readers(), false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scoped(database, observation),
))]
pub(crate) fn bind_observation<T>(database: u128, observation: T) -> (u128, T) {
    let binding = (database, observation);
    binding
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Ok(observation) => Ok(scoped(database, observation)),
        Err(error) => Err(error),
    },
))]
pub(crate) fn bind_read<T, E>(database: u128, read: Result<T, E>) -> Result<(u128, T), E> {
    match read {
        Ok(observation) => Ok(bind_observation(database, observation)),
        Err(error) => Err(error),
    }
}
