//! Admission routes, orders and wire shapes of a transaction record.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose rule admits a record, by the namespace of its receipt.
pub(crate) enum AdmissionRoute {
    Resolution,
    HeldCopies,
    Router,
    /// The namespace belongs to a retired extension.
    Retired,
    Ordinary,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn routed(resolution: bool, held_copies: bool, router: bool, retired: bool) -> int {
    if resolution { 0 } else if held_copies { 1 } else if router { 2 } else if retired { 3 } else { 4 }
}

pub open spec fn label_shaped(len: usize) -> bool {
    len == 0 || len == 32
}

pub open spec fn extended(section: bool, addresses: bool, retired_receipt: bool, retired_effect: bool) -> bool {
    section || addresses || retired_receipt || retired_effect
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Resolution <==> routed(resolution, held_copies, router, retired) == 0,
        out is HeldCopies <==> routed(resolution, held_copies, router, retired) == 1,
        out is Router <==> routed(resolution, held_copies, router, retired) == 2,
        out is Retired <==> routed(resolution, held_copies, router, retired) == 3,
))]
pub(crate) fn admission_route(resolution: bool, held_copies: bool, router: bool, retired: bool) -> AdmissionRoute {
    if resolution {
        AdmissionRoute::Resolution
    } else if held_copies {
        AdmissionRoute::HeldCopies
    } else if router {
        AdmissionRoute::Router
    } else if retired {
        AdmissionRoute::Retired
    } else {
        AdmissionRoute::Ordinary
    }
}

/// Whether a record carries anything of an extension that this version does not read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> extended(section, addresses, retired_receipt, retired_effect),
))]
pub(crate) fn extends_record(section: bool, addresses: bool, retired_receipt: bool, retired_effect: bool) -> bool {
    section || addresses || retired_receipt || retired_effect
}

/// An ended label is named by its digest, or is the unknown label.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> label_shaped(len),
))]
pub(crate) fn label_length(len: usize) -> bool {
    len == 0 || len == 32
}

/// A ledger has one partition, and an attachment marks it once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (partition == Some(0u32) && !repeated),
))]
pub(crate) fn lineage_mark_ok(partition: Option<u32>, repeated: bool) -> bool {
    match partition {
        Some(number) => number == 0 && !repeated,
        None => false,
    }
}

/// A recorded denial must agree with the cause and carry a definite kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (unknown || !same_kind || !same_code),
))]
pub(super) fn consistent_refusal(unknown: bool, same_kind: bool, same_code: bool) -> bool {
    !unknown && same_kind && same_code
}

/// An erased unit has its own payload even when the kind could also name a caller error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unit && erased_name ==> out == Some(erased),
        !(unit && erased_name) ==> out == if caller && kind_name { Some(kind) } else { None },
))]
pub(super) fn fallback_code(
    unit: bool, erased_name: bool, caller: bool, kind_name: bool, erased: i32, kind: i32,
) -> Option<i32> {
    if unit && erased_name { Some(erased) }
    else if caller && kind_name { Some(kind) }
    else { None }
}

/// The count that a record declares beside a list, so that a lost entry is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(len as u64),
))]
pub(crate) fn declared_count(len: usize) -> Option<u64> {
    Some(len as u64)
}
