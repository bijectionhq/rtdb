//! Bounds for name scanning and the service names excluded from data pools.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn readable(at: usize, len: usize) -> bool { at < len }
pub open spec fn finished(at: usize, len: usize) -> bool { at == len }
pub open spec fn possible_zone(len: usize) -> bool { 6 <= len && len <= 63 }
pub open spec fn service(name: Seq<char>) -> bool { name == "control"@ || name == "ingress"@ }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == readable(at, len),
))]
pub(crate) fn has_byte(at: usize, len: usize) -> bool {
    at < len
}

#[allow(clippy::indexing_slicing, reason = "The cursor is below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < bytes@.len(),
    ensures out == bytes@[at as int],
))]
pub(crate) fn byte_at(bytes: &[u8], at: usize) -> u8 {
    bytes[at]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < usize::MAX,
    ensures out == at + 1,
))]
pub(crate) fn advance(at: usize) -> usize {
    at + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> len > 0,
))]
pub(crate) fn nonempty(len: usize) -> bool {
    len != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == finished(end, len),
))]
pub(crate) fn complete(end: usize, len: usize) -> bool {
    end == len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len >= 6),
))]
pub(crate) fn room_for_zone(len: usize) -> bool {
    len >= 6
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == possible_zone(len),
))]
pub(crate) fn zone_size(len: usize) -> bool {
    room_for_zone(len) && len <= 63
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (name@ == "control"@),
))]
pub(crate) fn control_pool(name: &str) -> bool {
    name == "control"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (name@ == "ingress"@),
))]
pub(crate) fn ingress_pool(name: &str) -> bool {
    name == "ingress"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == service(name@),
))]
pub(crate) fn service_pool(name: &str) -> bool {
    control_pool(name) || ingress_pool(name)
}
