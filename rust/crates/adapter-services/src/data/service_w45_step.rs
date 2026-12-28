//! The answering pool derives both fields of the lookup envelope from the returned rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LookupResult<T> {
    Indexed(T),
    ErasureStatus(T),
    RetainedFloor(T),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn marked<T>(result: LookupResult<T>) -> bool {
    !(result is Indexed)
}

pub(super) open spec fn identity<T>(result: LookupResult<T>) -> T {
    match result {
        LookupResult::Indexed(id) => id,
        LookupResult::ErasureStatus(id) => id,
        LookupResult::RetainedFloor(id) => id,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == marked(*result),
))]
pub(super) fn operational<T>(result: &LookupResult<T>) -> bool {
    match result {
        LookupResult::Indexed(_) => false,
        LookupResult::ErasureStatus(_) | LookupResult::RetainedFloor(_) => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == identity(result),
))]
pub(super) fn database_id<T>(result: LookupResult<T>) -> T {
    match result {
        LookupResult::Indexed(database) => database,
        LookupResult::ErasureStatus(id) => id,
        LookupResult::RetainedFloor(id) => id,
    }
}
