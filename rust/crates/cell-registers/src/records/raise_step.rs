//! A time that only rises: the census fence of a database, and the receipt watermark of a pool.
//! Verus area `raised_time`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Raises what is held to `at`. A time that stands there already, or later, stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && at <= *held,
    Ruling::Write(next) => next == at && (held matches Some(held) ==> *held < next),
    Ruling::Refuse(_) => false,
}))]
pub(super) fn raising<R>(held: Option<&i64>, at: i64) -> Ruling<i64, R> {
    match held {
        Some(held) if *held >= at => Ruling::Keep,
        _ => Ruling::Write(at),
    }
}
