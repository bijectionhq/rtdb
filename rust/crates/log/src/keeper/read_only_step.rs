//! Identity and request bindings preserved by the read-only keeper decorators.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn conditional<K, T>(key: K, known: Option<T>) -> (K, Option<T>) {
    (key, known)
}

pub open spec fn signature<K>(kind: K, bytes: Seq<u8>) -> (K, Seq<u8>) {
    (kind, bytes)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == digest@,
))]
pub(super) fn keeper_key(digest: [u8; 32]) -> [u8; 32] {
    digest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == id,
))]
pub(super) fn keeper_node(id: u128) -> u128 {
    id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == bytes@,
))]
pub(super) fn signing_bytes(bytes: &[u8]) -> &[u8] {
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0, out.1@) == signature(kind, bytes@),
))]
pub(super) fn signing_request<K>(kind: K, bytes: &[u8]) -> (K, &[u8]) {
    (kind, signing_bytes(bytes))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == key,
))]
pub(super) fn head_key(key: &str) -> &str {
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == port, out.1 == key,
))]
pub(super) fn head_read<'a, P>(port: P, key: &'a str) -> (P, &'a str) {
    (port, head_key(key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == known,
))]
pub(super) fn validator<T>(known: Option<T>) -> Option<T> {
    match known { Some(tag) => Some(tag), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == conditional(key, known),
))]
pub(super) fn changed_read<'a, T>(key: &'a str, known: Option<T>) -> (&'a str, Option<T>) {
    (head_key(key), validator(known))
}
