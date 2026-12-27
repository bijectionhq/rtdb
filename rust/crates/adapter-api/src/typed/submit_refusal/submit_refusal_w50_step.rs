//! What can still be reported when a required mutation ordinal does not fit on the wire.
//!
//! Mounted by `verification/verus/w50_a02_steps` and checked in place in the adapter.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fault {
    CounterBound, CounterType, ZeroVector, InvalidMutation, IncompatibleDefinition, IndexBuilding,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn needs_history(fault: Fault) -> bool {
    fault is CounterBound || fault is CounterType || fault is ZeroVector
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if needs_history(fault) { history } else { request },
))]
pub(super) fn unnamed<T>(fault: Fault, history: T, request: T) -> T {
    match fault {
        Fault::CounterBound | Fault::CounterType | Fault::ZeroVector => history,
        Fault::InvalidMutation | Fault::IncompatibleDefinition | Fault::IndexBuilding => request,
    }
}
