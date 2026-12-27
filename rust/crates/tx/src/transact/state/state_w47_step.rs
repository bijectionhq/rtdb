//! Applied writes and typed refusals take their receipt binding from the same request field.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn binding<T>(adapter: Option<Option<T>>) -> Option<T> {
    match adapter {
        Some(decision) => decision,
        None => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == binding(adapter),
        (out is None) <==> (adapter is None || adapter == Some(None)),
))]
pub(super) fn receipt_binding<T>(adapter: Option<Option<T>>) -> Option<T> {
    match adapter {
        Some(Some(decision)) => Some(decision),
        Some(None) | None => None,
    }
}
