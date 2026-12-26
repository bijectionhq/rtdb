//! What the closure of a bound unit says of its binding.
//!
//! `verification/verus/w25_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the unit of a binding still takes writes.
pub(crate) enum BindingUnitStatus { Open, Freezing, Closed }

/// What a binding point holds, without the unit it names.
pub(crate) enum Standing {
    Vacant,
    Freezing,
    Live,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn closed_by(erased: bool) -> BindingUnitStatus {
    if erased { BindingUnitStatus::Closed } else { BindingUnitStatus::Open }
}

pub(crate) open spec fn stands(status: BindingUnitStatus) -> Standing {
    match status {
        BindingUnitStatus::Closed => Standing::Vacant,
        BindingUnitStatus::Freezing => Standing::Freezing,
        BindingUnitStatus::Open => Standing::Live,
    }
}

}

/// An erased unit is closed. No other evidence closes one here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == closed_by(erased)))]
pub(crate) fn unit_status(erased: bool) -> BindingUnitStatus {
    if erased { BindingUnitStatus::Closed } else { BindingUnitStatus::Open }
}

/// What the point of a stored binding holds. The binding of a closed unit leaves its point vacant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands(status)))]
pub(crate) fn standing(status: BindingUnitStatus) -> Standing {
    match status {
        BindingUnitStatus::Closed => Standing::Vacant,
        BindingUnitStatus::Freezing => Standing::Freezing,
        BindingUnitStatus::Open => Standing::Live,
    }
}

/// How many probes have their answer before any row is read. Where the member has no binding table, no binding is live.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if has_table { None::<usize> } else { Some(asked) },
))]
pub(crate) fn answered_unread(has_table: bool, asked: usize) -> Option<usize> {
    if has_table { None } else { Some(asked) }
}
