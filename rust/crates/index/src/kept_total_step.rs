//! Payload-free carries, kept group structure and expiry evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn carries(fields: usize, sums: usize) -> bool { fields != 0 || sums != 0 }

pub open spec fn live(deadline: Option<i64>, time: i64) -> bool {
    match deadline { None => true, Some(at) => time < at }
}

pub open spec fn discriminator(deadline: Option<i64>) -> u8 {
    if deadline is Some { 1 } else { 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0),
))]
pub(crate) fn has_field(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == carries(fields, sums),
))]
pub(crate) fn has_payload(fields: usize, sums: usize) -> bool {
    has_field(fields) || sums > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> encoded,
))]
pub(crate) fn retained(encoded: bool) -> Option<()> {
    if encoded { Some(()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == 1, out.1 == 0, out.2@ == sums@,
))]
pub(crate) fn carry(sums: Vec<i128>) -> (i64, i64, Vec<i128>) {
    (1, 0, sums)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == discriminator(deadline),
))]
pub(crate) fn deadline_tag(deadline: Option<i64>) -> u8 {
    if deadline.is_some() { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (discriminator(deadline), deadline),
))]
pub(crate) fn evidence(deadline: Option<i64>) -> (u8, Option<i64>) {
    (deadline_tag(deadline), deadline)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(deadline, time),
))]
pub(crate) fn unexpired(deadline: Option<i64>, time: i64) -> bool {
    match deadline {
        Some(at) => at > time,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((system, version), (time, ended_at)),
))]
pub(crate) fn ending_points(system: i64, version: u64, time: i64, ended_at: u64) -> ((i64, u64), (i64, u64)) {
    ((system, version), (time, ended_at))
}
