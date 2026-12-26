//! What a restore makes of the times that a cut or a floor may record.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time that is recorded, and the least one where none is.
pub open spec fn least_or(recorded: Option<i64>) -> i64 {
    match recorded { Some(time) => time, None => i64::MIN }
}

}

/// The time to read from where a cut or a floor may have no recorded time. Without one nothing is left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == least_or(recorded),
))]
pub(super) fn time_or_least(recorded: Option<i64>) -> i64 {
    match recorded {
        Some(time) => time,
        None => i64::MIN,
    }
}
