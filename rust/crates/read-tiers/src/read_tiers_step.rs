//! Peer chunk boundaries and the cache effects of a completed read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fetch { PeerObject, ProviderObject, ProviderRange }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn span(start: u64, end: u64) -> int {
    if end > start { end - start } else { 0 }
}

pub open spec fn stop(at: u64, length: u64, limit: u64) -> int {
    if at >= length { at as int }
    else if at + limit < length { at + limit }
    else { length as int }
}

pub open spec fn effects(source: Fetch, bytes: u64) -> (Option<u64>, bool) {
    match source {
        Fetch::PeerObject => (None, true),
        Fetch::ProviderObject => (Some(bytes), true),
        Fetch::ProviderRange => (Some(bytes), false),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == span(start, end),
))]
pub(super) fn range_bytes(start: u64, end: u64) -> u64 {
    if start < end { end - start } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= left, out <= limit, out == left || out == limit,
))]
pub(super) fn chunk_size(left: u64, limit: u64) -> u64 {
    if left < limit { left } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stop(at, length, limit), out >= at,
        at < length && limit > 0 ==> at < out <= length,
))]
pub(super) fn chunk_end(at: u64, length: u64, limit: u64) -> u64 {
    at + chunk_size(range_bytes(at, length), limit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at < length { Some(stop(at, length, limit) as u64) } else { None },
))]
pub(super) fn next_chunk(at: u64, length: u64, limit: u64) -> Option<u64> {
    if at < length { Some(chunk_end(at, length, limit)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == effects(source, bytes).0,
))]
pub(super) fn miss_charge(source: Fetch, bytes: u64) -> Option<u64> {
    match source {
        Fetch::PeerObject => None,
        Fetch::ProviderObject | Fetch::ProviderRange => Some(bytes),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == effects(source, 0).1,
))]
pub(super) fn keep_object(source: Fetch) -> bool {
    match source {
        Fetch::PeerObject | Fetch::ProviderObject => true,
        Fetch::ProviderRange => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == effects(source, bytes),
))]
pub(super) fn cache_effects(source: Fetch, bytes: u64) -> (Option<u64>, bool) {
    (miss_charge(source, bytes), keep_object(source))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == Some(true),
))]
pub(super) fn local_hit(held: Option<bool>) -> bool {
    matches!(held, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> received == length && matches_digest,
))]
pub(super) fn warm_peer(received: u64, length: u64, matches_digest: bool) -> bool {
    received == length && matches_digest
}
