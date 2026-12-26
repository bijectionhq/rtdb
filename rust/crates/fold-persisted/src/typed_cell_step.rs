//! What the cell of a row's end tells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn exact<E>(rescaled: Result<i64, E>) -> Option<i64> {
    match rescaled {
        Ok(micros) => Some(micros),
        Err(_) => None,
    }
}
}

/// The microseconds of an instant, where its unit converts to them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exact(rescaled),
))]
pub(crate) fn ticks<E>(rescaled: Result<i64, E>) -> Option<i64> {
    match rescaled {
        Ok(micros) => Some(micros),
        Err(_) => None,
    }
}

/// The end that a present `cell` tells. A cell that is no instant is given back, and never read as a row without an end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match micros {
        Some(at) => Ok::<Option<i64>, C>(Some(at)),
        None => Err(cell),
    },
))]
pub(crate) fn told_end<C>(cell: C, micros: Option<i64>) -> Result<Option<i64>, C> {
    match micros {
        Some(at) => Ok(Some(at)),
        None => Err(cell),
    }
}
