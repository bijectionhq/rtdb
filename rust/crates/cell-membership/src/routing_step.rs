//! Signed cache age, bounded route refresh and name binding decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Binding {
    Serve,
    Refresh,
    Stop,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn age(now: i64, at: i64) -> int {
    if now - at < i64::MIN { i64::MIN as int }
    else if now - at > i64::MAX { i64::MAX as int }
    else { now - at }
}

pub open spec fn usable(elapsed: int, ttl: i64) -> bool {
    ttl > elapsed
}

pub open spec fn attempt(completed: usize) -> bool {
    completed <= 1
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == age(now, at),
))]
pub(crate) fn cache_age(now: i64, at: i64) -> i64 {
    let delta = now as i128 - at as i128;
    if delta < i64::MIN as i128 { i64::MIN }
    else if delta > i64::MAX as i128 { i64::MAX }
    else { delta as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> usable(elapsed as int, ttl),
))]
pub(crate) fn within_ttl(elapsed: i64, ttl: i64) -> bool {
    elapsed < ttl
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !bypass,
))]
pub(crate) fn read_cache(bypass: bool) -> bool {
    !bypass
}

/// A caller that was told a generation is not sent by a route that is older.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match told { Some(told) => generation >= told, None => true },
))]
pub(crate) fn reaches(generation: u64, told: Option<u64>) -> bool {
    match told { Some(told) => generation >= told, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> attempt(completed),
))]
pub(crate) fn can_resolve(completed: usize) -> bool {
    completed < 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires attempt(completed),
    ensures out == completed + 1, out <= 2,
))]
pub(crate) fn after_lookup(completed: usize) -> usize {
    completed + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if db == routed { Binding::Serve } else { Binding::Refresh },
))]
pub(crate) fn binding(db: u128, routed: u128) -> Binding {
    if db == routed { Binding::Serve } else { Binding::Refresh }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if moved { Binding::Refresh } else { Binding::Stop },
))]
pub(crate) fn unbound(moved: bool) -> Binding {
    if moved { Binding::Refresh } else { Binding::Stop }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match serving { Some(db) => Ok(db), None => Err(()) },
))]
pub(crate) fn route_target<T>(serving: Option<T>) -> Result<T, ()> {
    match serving { Some(db) => Ok(db), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !bypass ==> call_requires(read, ()),
    ensures bypass ==> out is None, !bypass ==> call_ensures(read, (), out),
))]
pub(crate) fn cached_route<T>(bypass: bool, read: impl FnOnce() -> Option<T>) -> Option<T> {
    if read_cache(bypass) { read() } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Serve <==> bound == Some(routed),
    out is Stop <==> bound is None && !moved,
    out is Refresh <==> (match bound { Some(db) => db != routed, None => moved }),
))]
pub(crate) fn lookup_step(bound: Option<u128>, moved: bool, routed: u128) -> Binding {
    match bound {
        Some(db) => binding(db, routed),
        None => unbound(moved),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(unlisted, ()),
    ensures match writer {
        Some(peer) => out == Ok(peer),
        None => out matches Err(error) && call_ensures(unlisted, (), error),
    },
))]
pub(crate) fn redirect<T, E>(writer: Option<T>, unlisted: impl FnOnce() -> E) -> Result<T, E> {
    match writer { Some(peer) => Ok(peer), None => Err(unlisted()) }
}
