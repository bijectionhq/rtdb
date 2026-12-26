//! Reporting the result of a recovery pass after both operations have run.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Keep the earliest failure, including its reason. Later work still runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held is Err ==> out == held,
        held is Ok ==> out == found,
        out is Ok <==> (held is Ok && found is Ok),
))]
pub(super) fn first_failure<E>(held: Result<(), E>, found: Result<(), E>) -> Result<(), E> {
    match held {
        Err(reason) => Err(reason),
        Ok(()) => found,
    }
}
