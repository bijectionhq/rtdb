//! Canonical custody observations and stamped head restores.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn later(previous: Option<u64>, at: u64) -> bool {
    match previous { None => at != 0, Some(old_at) => old_at < at }
}

pub open spec fn higher(previous: Option<u64>, stamp: u64) -> bool {
    match previous { None => true, Some(old_stamp) => old_stamp < stamp }
}
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RestoreStamp {
    Birth(u64),
    Join(u64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(value),
))]
pub(crate) fn wire_stamp(value: u64) -> Option<u64> {
    Some(value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(at), Some(stamp)),
))]
pub(crate) fn wire_increase(at: u64, stamp: u64) -> (Option<u64>, Option<u64>) {
    (Some(at), wire_stamp(stamp))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match stamp { Some(n) => Some((marker, n)), None => None },
))]
pub(crate) fn restore_pair<T>(marker: T, stamp: Option<u64>) -> Option<(T, u64)> {
    match stamp {
        Some(value) => Some((marker, value)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later(previous, at),
))]
pub(crate) fn version_rises(previous: Option<u64>, at: u64) -> bool {
    match previous {
        None => at > 0,
        Some(last) => at > last,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == higher(previous, stamp),
))]
pub(crate) fn stamp_rises(previous: Option<u64>, stamp: u64) -> bool {
    match previous {
        None => true,
        Some(last) => stamp > last,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match previous {
        None => 0 < at,
        Some(pair) => pair.0 < at && pair.1 < stamp,
    },
))]
pub(crate) fn strict_increase(previous: Option<(u64, u64)>, at: u64, stamp: u64) -> bool {
    let (version, dependency) = match previous {
        None => (None, None),
        Some((v, d)) => (Some(v), Some(d)),
    };
    version_rises(version, at) && stamp_rises(dependency, stamp)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn has_observation(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if birth { RestoreStamp::Birth(stamp) } else { RestoreStamp::Join(stamp) },
))]
pub(crate) fn restore_stamp(birth: bool, stamp: u64) -> RestoreStamp {
    if birth { RestoreStamp::Birth(stamp) } else { RestoreStamp::Join(stamp) }
}
