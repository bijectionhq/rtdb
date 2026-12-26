//! Partition capture, publication and flush transitions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fresh(basis: Option<i64>, floor: Option<i64>) -> bool {
    match floor {
        None => true,
        Some(minimum) => basis matches Some(at) && at >= minimum,
    }
}

pub open spec fn reusable(live: bool, tables: bool) -> bool { live && tables }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match root { Some(value) => out == Ok(value), None => out == Err(()) },
))]
pub(crate) fn installed<T>(root: Option<T>) -> Result<T, ()> {
    match root { Some(value) => Ok(value), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match latest { Some(value) => out == Ok(value), None => out == Err(()) },
))]
pub(crate) fn flush_cut<T>(latest: Option<T>) -> Result<T, ()> {
    match latest { Some(value) => Ok(value), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fresh(basis, Some(minimum))),
))]
pub(crate) fn meets_basis(basis: Option<i64>, minimum: i64) -> bool {
    match basis { Some(at) => at >= minimum, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fresh(basis, floor)),
))]
pub(crate) fn fresh_enough(basis: Option<i64>, floor: Option<i64>) -> bool {
    match floor { None => true, Some(minimum) => meets_basis(basis, minimum) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(live),
))]
pub(crate) fn cached<T>(live: T) -> Option<T> {
    Some(live)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reusable(live, tables)),
))]
pub(crate) fn unchanged(live: bool, tables: bool) -> bool {
    live && tables
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if current { Ok(built) } else { Err(built) },
))]
pub(crate) fn publish<T>(built: T, current: bool) -> Result<T, T> {
    if current { Ok(built) } else { Err(built) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!registers),
))]
pub(crate) fn share_catalog(registers: bool) -> bool {
    !registers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == live && out.1 is None,
))]
pub(crate) fn sealed<T>(live: T, _cached: Option<T>) -> (T, Option<T>) {
    (live, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == tables && out.1 == Some(root),
))]
pub(crate) fn with_root<T, R>(tables: T, root: R) -> (T, Option<R>) {
    (tables, Some(root))
}
