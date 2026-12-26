//! Trace request sizing, batch admission and OTLP delivery counts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) const MAX_BATCH_SPANS: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn refused(sent: u64, reported: u64) -> u64 {
    if sent < reported { sent } else { reported }
}

pub open spec fn delivered(sent: u64, reported: u64) -> int {
    sent - refused(sent, reported)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(left + right),
))]
pub(crate) fn add_bytes(left: usize, right: usize) -> Option<usize> {
    if left > usize::MAX - right { None } else { Some(left + right) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(8 * length),
))]
pub(crate) fn settings_bytes(length: usize) -> Option<usize> {
    if length > usize::MAX / 8 { None } else { Some(length * 8) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(64 * size + 65_536),
))]
pub(crate) fn batch_bytes(size: usize) -> Option<usize> {
    if size > usize::MAX / MAX_BATCH_SPANS { return None; }
    add_bytes(65_536, MAX_BATCH_SPANS * size)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(8 * (endpoint + service) + 65_536 + 64 * size),
))]
pub(crate) fn reservation(endpoint: usize, service: usize, size: usize) -> Option<usize> {
    let Some(length) = add_bytes(endpoint, service) else { return None };
    let Some(settings) = settings_bytes(length) else { return None };
    let Some(batch) = batch_bytes(size) else { return None };
    add_bytes(settings, batch)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count < MAX_BATCH_SPANS,
))]
pub(crate) fn batch_has_room(count: usize) -> bool {
    count < MAX_BATCH_SPANS
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count > 0 { count as u64 } else { 0u64 },
))]
pub(crate) fn reported_rejections(count: i64) -> u64 {
    if count > 0 { count as u64 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refused(sent, reported), out <= sent,
))]
pub(crate) fn rejected_count(sent: u64, reported: u64) -> u64 {
    if reported > sent { sent } else { reported }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == delivered(sent, reported), out.1 == refused(sent, reported),
        out.0 + out.1 == sent,
))]
pub(crate) fn delivery_counts(sent: u64, reported: u64) -> (u64, u64) {
    let rejected = rejected_count(sent, reported);
    (sent - rejected, rejected)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rejected == 0 && message_len != 0,
))]
pub(crate) fn warning_only(rejected: u64, message_len: usize) -> bool {
    rejected == 0 && message_len != 0
}
