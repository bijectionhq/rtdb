//! Pre-warm origin, progress, failure and staging decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn stationary(version: u64, epoch: u64, expected: u64, writer: u64) -> bool {
    version == expected && epoch == writer
}

pub open spec fn behind(head: u64, through: u64) -> int {
    if through >= head { 0 } else { head - through }
}

pub open spec fn within(lag: u64, limit: u64) -> bool {
    lag <= limit
}

pub open spec fn eligible(staged: Option<bool>) -> bool {
    staged == Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stationary(version, epoch, expected, writer),
))]
pub(crate) fn same_head(version: u64, epoch: u64, expected: u64, writer: u64) -> bool {
    version == expected && writer == epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && segment == other),
))]
pub(crate) fn same_log(database: bool, segment: u128, other: u128) -> bool {
    database && segment == other
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (log && head),
))]
pub(crate) fn origin(log: bool, head: bool) -> bool {
    log && head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if local { Some(unchanged) } else { None },
))]
pub(crate) fn observation(local: bool, unchanged: bool) -> Option<bool> {
    if local { Some(unchanged) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == behind(head, through),
))]
pub(crate) fn lag(head: u64, through: u64) -> u64 {
    if head > through { head - through } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within(lag, limit),
))]
pub(crate) fn ready(lag: u64, limit: u64) -> bool {
    lag <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> elapsed_ns >= timeout_ns,
))]
pub(crate) fn expired(elapsed_ns: u128, timeout_ns: u128) -> bool {
    elapsed_ns >= timeout_ns
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == eligible(staged),
))]
pub(crate) fn claim(staged: Option<bool>) -> bool {
    match staged {
        Some(current) => current,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if fenced { None } else { Some(error) },
))]
pub(crate) fn failure<T>(fenced: bool, error: T) -> Option<T> {
    if fenced { None } else { Some(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if cancelled { Err(()) } else { Ok(()) },
))]
pub(crate) fn proceed(cancelled: bool) -> Result<(), ()> {
    if cancelled { Err(()) } else { Ok(()) }
}
