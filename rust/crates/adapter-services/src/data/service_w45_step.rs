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
    RestorableFloors(T),
    RecoveryCertificate,
    RetainedFootprint,
    TableStorageTotals,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn marked<T>(result: LookupResult<T>) -> bool {
    !(result is Indexed) && !(result is RecoveryCertificate)
}

pub(super) open spec fn identity<T>(result: LookupResult<T>) -> Option<T> {
    match result {
        LookupResult::Indexed(id) => Some(id),
        LookupResult::ErasureStatus(id) => Some(id),
        LookupResult::RetainedFloor(id) => Some(id),
        LookupResult::RestorableFloors(id) => Some(id),
        LookupResult::RecoveryCertificate | LookupResult::RetainedFootprint
        | LookupResult::TableStorageTotals => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == marked(*result),
))]
pub(super) fn operational<T>(result: &LookupResult<T>) -> bool {
    match result {
        LookupResult::Indexed(_) | LookupResult::RecoveryCertificate => false,
        LookupResult::ErasureStatus(_) | LookupResult::RetainedFloor(_) | LookupResult::RestorableFloors(_)
        | LookupResult::RetainedFootprint | LookupResult::TableStorageTotals => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == identity(result),
))]
pub(super) fn database_id<T>(result: LookupResult<T>) -> Option<T> {
    match result {
        LookupResult::Indexed(database) => Some(database),
        LookupResult::ErasureStatus(id) => Some(id),
        LookupResult::RetainedFloor(id) => Some(id),
        LookupResult::RestorableFloors(id) => Some(id),
        LookupResult::RecoveryCertificate | LookupResult::RetainedFootprint
        | LookupResult::TableStorageTotals => None,
    }
}
