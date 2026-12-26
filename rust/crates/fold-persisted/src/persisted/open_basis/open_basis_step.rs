//! Local restore precedence, inherited refusal coordinates and required time reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct CapRead {
    pub(crate) marker: u64,
    pub(crate) cap: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn hidden(cap: u64, marker: u64, version: u64) -> bool {
    cap < version < marker
}

pub open spec fn inherited(local: bool, version: u64) -> Option<u64> {
    if !local { Some(version) } else { None }
}

pub open spec fn required<T>(time: Option<T>) -> Result<T, ()> {
    match time { Some(t) => Ok(t), None => Err(()) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cap < version),
))]
pub(crate) fn after_cap(cap: u64, version: u64) -> bool {
    version > cap
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version < marker),
))]
pub(crate) fn before_marker(marker: u64, version: u64) -> bool {
    marker > version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> hidden(cap, marker, version),
))]
pub(crate) fn locally_undone(cap: u64, marker: u64, version: u64) -> bool {
    after_cap(cap, version) && before_marker(marker, version)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == inherited(local, version),
))]
pub(crate) fn ancestor_request(local: bool, version: u64) -> Option<u64> {
    if local { None } else { Some(version) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match span {
        Some((cap, marker)) => Some(CapRead { marker, cap }),
        None => None,
    },
))]
pub(crate) fn cap_read(span: Option<(u64, u64)>) -> Option<CapRead> {
    match span {
        Some((lo, hi)) => Some(CapRead { marker: hi, cap: lo }),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (read.marker, read.cap, time),
))]
pub(crate) fn refusal(read: CapRead, time: Option<i64>) -> (u64, u64, Option<i64>) {
    (read.marker, read.cap, time)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == required(time),
))]
pub(crate) fn required_time<T>(time: Option<T>) -> Result<T, ()> {
    match time {
        Some(value) => Ok(value),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Err(error) => Err(Some(error)),
        Ok(time) => match required(time) { Ok(t) => Ok(t), Err(()) => Err(None) },
    },
))]
pub(crate) fn batch_result<T, E>(read: Result<Option<T>, E>) -> Result<T, Option<E>> {
    match read {
        Err(cause) => Err(Some(cause)),
        Ok(time) => match required_time(time) {
            Ok(value) => Ok(value),
            Err(()) => Err(None),
        },
    }
}
