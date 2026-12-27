//! Ingress metadata cardinality and the wire representation of a certified key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn route<T>(connection: Option<T>, header: bool) -> Option<Option<T>> {
    if connection is None && header { None } else { Some(connection) }
}

pub open spec fn single(first: bool, another: bool) -> bool {
    first && !another
}

pub open spec fn digest_width(n: int) -> bool {
    n == 32
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (header && !ingress),
))]
pub(super) fn forged(ingress: bool, header: bool) -> bool {
    !ingress && header
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(connection, header),
))]
pub(super) fn route_header<T>(connection: Option<T>, header: bool) -> Option<Option<T>> {
    if forged(connection.is_some(), header) { None } else { Some(connection) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == single(first, another),
))]
pub(super) fn one_value(first: bool, another: bool) -> bool {
    !another && first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if another { None } else { first },
))]
pub(super) fn unique<T>(first: Option<T>, another: bool) -> Option<T> {
    if one_value(first.is_some(), another) { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bytes > 0),
))]
pub(super) fn has_address(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == digest_width(bytes as int),
))]
pub(super) fn key_width(bytes: usize) -> bool {
    bytes == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == key@,
))]
pub(super) fn key_bytes(key: &[u8; 32]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(key);
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some <==> digest_width(bytes@.len() as int)),
        out matches Some(key) ==> key@ == bytes@,
))]
pub(super) fn read_key(bytes: &[u8]) -> Option<[u8; 32]> {
    if !key_width(bytes.len()) { return None; }
    let mut key = [0u8; 32];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 32, bytes@.len() == 32,
            forall|j: int| 0 <= j < i ==> #[trigger] key@[j] == bytes@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        key[i] = bytes[i];
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= bytes@); }
    Some(key)
}
