//! Heartbeat timing, role admission and withdrawal of the last observed tag.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Admission<T> { Refuse, Endpoint(T), Data }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn divisor(early: bool) -> u32 { if early { 6 } else { 3 } }

pub(crate) open spec fn bounded(ns: u128) -> u128 {
    if ns < 100_000_000 { 100_000_000 } else { ns }
}

pub(crate) open spec fn interval(ttl: u128, early: bool) -> u128 {
    bounded((ttl as int / divisor(early) as int) as u128)
}

pub(crate) open spec fn compatible(control: bool, control_pool: bool) -> bool { control == control_pool }

pub(crate) open spec fn route<T>(control: Option<T>, control_pool: bool) -> Admission<T> {
    match control {
        Some(addr) => if control_pool { Admission::Endpoint(addr) } else { Admission::Refuse },
        None => if control_pool { Admission::Refuse } else { Admission::Data },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == divisor(early),
))]
pub(crate) fn heartbeat_divisor(early: bool) -> u32 {
    if early { 6 } else { 3 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(nanos),
))]
pub(crate) fn heartbeat_floor(nanos: u128) -> u128 {
    if nanos < 100_000_000 { 100_000_000 } else { nanos }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == interval(ttl_ns, early),
))]
pub(crate) fn heartbeat_ns(ttl_ns: u128, early: bool) -> u128 {
    heartbeat_floor(ttl_ns / heartbeat_divisor(early) as u128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ns as int / 1_000_000_000 <= u64::MAX,
    ensures out.0 as int == ns as int / 1_000_000_000,
        out.1 as int == ns as int % 1_000_000_000,
))]
pub(crate) fn duration_parts(ns: u128) -> (u64, u32) {
    ((ns / 1_000_000_000) as u64, (ns % 1_000_000_000) as u32)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (compatible(control, control_pool)),
))]
pub(crate) fn pool_matches(control: bool, control_pool: bool) -> bool {
    control == control_pool
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(control, control_pool),
))]
pub(crate) fn advertisement<T>(control: Option<T>, control_pool: bool) -> Admission<T> {
    if !pool_matches(control.is_some(), control_pool) { return Admission::Refuse; }
    match control {
        Some(addr) => Admission::Endpoint(addr),
        None => Admission::Data,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match active { Some(tag) => Some(tag), None => last },
))]
pub(crate) fn withdraw_tag<T>(active: Option<T>, last: Option<T>) -> Option<T> {
    match active {
        Some(tag) => Some(tag),
        None => last,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if current == requested { None } else { Some(requested) },
))]
pub(crate) fn drain_update(current: bool, requested: bool) -> Option<bool> {
    if current == requested { None } else { Some(requested) }
}
