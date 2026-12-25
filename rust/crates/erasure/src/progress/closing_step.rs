//! What is said of several closings together.
//!
//! A pass closes the swaps of every intent that it finds, one keyring after another and one erase after another. It visits each of
//! them whatever became of the others. It may call them closed only if each closing said so, because the disposal deletes what a
//! swap could still name.
//!
//! Verus area `swap_or_mark`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn all_closed<F>(said: Result<bool, F>) -> bool { said matches Ok(closed) && closed }

}

/// What `so_far` and one more closing say together. The first failure is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        all_closed(out) == (all_closed(so_far) && all_closed(next)),
        (out is Err) == (so_far is Err || next is Err),
        so_far is Err ==> out == so_far,
))]
pub(crate) fn with<F>(so_far: Result<bool, F>, next: Result<bool, F>) -> Result<bool, F> {
    match (so_far, next) {
        (Err(first), _) => Err(first),
        (Ok(_), Err(failure)) => Err(failure),
        (Ok(so_far), Ok(next)) => Ok(so_far && next),
    }
}
