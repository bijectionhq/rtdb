//! A single observation determines whether the evaluator may proceed.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Retain the caller's typed cancellation code on refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if cancelled { Err(code) } else { Ok(()) },
))]
pub(crate) fn check_observation<C>(cancelled: bool, code: C) -> Result<(), C> {
    if cancelled { Err(code) } else { Ok(()) }
}
