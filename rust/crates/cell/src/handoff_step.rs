//! Pre-warm origin, progress and staging decisions.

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
    ensures out <==> (database && head),
))]
pub(crate) fn origin(database: bool, head: bool) -> bool {
    database && head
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
    ensures out == if cancelled { Err(()) } else { Ok(()) },
))]
pub(crate) fn proceed(cancelled: bool) -> Result<(), ()> {
    if cancelled { Err(()) } else { Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> end < staged,
))]
pub(super) fn contains_prefix(end: u64, staged: u64) -> bool {
    staged <= end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> writing == Some(expected),
))]
pub(super) fn successor_writing(writing: Option<u128>, expected: u128) -> bool {
    if let Some(segment) = writing { segment == expected } else { false }
}

/// Whether the opened writer kept its tenure and continues the fenced cut. `applied` is the last position that the handle shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (found == cut && writes && occupied && cut <= applied),
))]
pub(super) fn keeps_fenced_cut(found: u64, cut: u64, writes: bool, occupied: bool, applied: u64) -> bool {
    found == cut && writes && occupied && applied >= cut
}
