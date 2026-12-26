//! When a scan reads by key, and which path it is told as.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn may_infer(full: bool, stored: bool, permitted: bool) -> bool { full && stored && permitted }

pub open spec fn chosen<T>(points: bool, keyed: T, otherwise: T) -> T { if points { keyed } else { otherwise } }

pub open spec fn plain_point(plain: bool, pushed: bool, valid: bool, system: bool) -> bool {
    plain && !pushed && valid && system
}

pub open spec fn gathered(keys: usize) -> bool { 1 <= keys <= 128 }
}

/// Whether the predicate of a scan is searched for keys. A scan with a declared path keeps it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> may_infer(full, stored, permitted)))]
pub(crate) fn infers(full: bool, stored: bool, permitted: bool) -> bool {
    full && stored && permitted
}

/// The path by key if the keys are known, and the other one if not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == chosen(points, keyed, otherwise)))]
pub(crate) fn path_with<T>(points: bool, keyed: T, otherwise: T) -> T {
    if points { keyed } else { otherwise }
}

/// Whether a scan does nothing but read keys at one moment of both times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> plain_point(plain, pushed, valid, system)))]
pub(crate) fn reads_points(plain: bool, pushed: bool, valid: bool, system: bool) -> bool {
    plain && !pushed && valid && system
}

/// Whether so many keys are gathered one by one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> gathered(keys)))]
pub(crate) fn gathers(keys: usize) -> bool {
    keys != 0 && keys <= 128
}
