//! Choose the visible head, the basis below a restore, or the suspension after settlement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Head { Current, Basis, SettleSuspension }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn settles(suspension: bool, basis: bool) -> bool {
    suspension && !basis
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Basis <==> basis,
        out is SettleSuspension <==> settles(suspension, basis),
        out is Current <==> (!basis && !suspension),
))]
pub(crate) fn head(basis: bool, suspension: bool) -> Head {
    if basis { Head::Basis } else if suspension { Head::SettleSuspension } else { Head::Current }
}
