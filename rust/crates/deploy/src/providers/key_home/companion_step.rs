//! Bucket posture and conditional writes for companion generations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Write<T> {
    Skip,
    Create,
    Replace(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn plan<T>(stored: Option<(bool, T)>) -> Write<T> {
    match stored {
        None => Write::Create,
        Some((equal, tag)) => if equal { Write::Skip } else { Write::Replace(tag) },
    }
}

pub open spec fn known_unversioned(versioned: Option<bool>) -> bool { versioned == Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length > 0,
))]
pub(crate) fn region_present(length: usize) -> bool {
    length != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> known_unversioned(versioned),
))]
pub(crate) fn never_versioned(versioned: Option<bool>) -> bool {
    match versioned { Some(enabled) => !enabled, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> enabled == Some(true),
))]
pub(crate) fn object_lock(enabled: Option<bool>) -> bool {
    match enabled { Some(present) => present, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if missing { Ok(false) } else { Err(error) },
))]
pub(crate) fn absent_setting<E>(error: E, missing: bool) -> Result<bool, E> {
    if missing { Ok(false) } else { Err(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match result { Ok(()) => Ok(true), Err(e) => if lost { Ok(false) } else { Err(e) } },
))]
pub(crate) fn created<E>(result: Result<(), E>, lost: bool) -> Result<bool, E> {
    match result {
        Ok(()) => Ok(true),
        Err(error) => if lost { Ok(false) } else { Err(error) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(Some((equal, tag))),
))]
pub(crate) fn existing<T>(equal: bool, tag: T) -> Write<T> {
    if equal { Write::Skip } else { Write::Replace(tag) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(stored),
))]
pub(crate) fn replacement<T>(stored: Option<(bool, T)>) -> Write<T> {
    match stored {
        None => Write::Create,
        Some((equal, tag)) => existing(equal, tag),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read { Some(pair) => Some(pair.0), None => None },
))]
pub(crate) fn contents<T, U>(read: Option<(T, U)>) -> Option<T> {
    match read { Some((bytes, _tag)) => Some(bytes), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match header {
        Some((value, length)) => if length > 0 { Some(value) } else { None },
        None => None,
    },
))]
pub(super) fn bucket_region<T>(header: Option<(T, usize)>) -> Option<T> {
    match header {
        Some((value, n)) if region_present(n) => Some(value),
        Some(_) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if ambiguous { unknown } else { busy },
))]
pub(super) fn write_failure<T>(ambiguous: bool, busy: T, unknown: T) -> T {
    if ambiguous { unknown } else { busy }
}
