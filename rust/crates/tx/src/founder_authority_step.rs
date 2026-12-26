//! Founder declarations, canonical register fields and the bytes bound by a signature.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StaleWorkBound {
    Undeclared,
    Declared(u64),
}

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded(bound: StaleWorkBound) -> Option<u64> {
    match bound { StaleWorkBound::Undeclared => None, StaleWorkBound::Declared(value) => Some(value) }
}

pub open spec fn opened(field: Option<u64>) -> StaleWorkBound {
    match field { None => StaleWorkBound::Undeclared, Some(value) => StaleWorkBound::Declared(value) }
}

pub open spec fn prefix(domain: Seq<u8>, revision: u64) -> Seq<u8> {
    domain + big_endian::bytes(revision)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == encoded(bound),
))]
pub(super) fn bound_field(bound: StaleWorkBound) -> Option<u64> {
    match bound {
        StaleWorkBound::Undeclared => None,
        StaleWorkBound::Declared(micros) => Some(micros),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opened(field),
))]
pub(super) fn read_bound(field: Option<u64>) -> StaleWorkBound {
    match field {
        None => StaleWorkBound::Undeclared,
        Some(micros) => StaleWorkBound::Declared(micros),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (encoded(bound), revision),
))]
pub(super) fn entry_fields(bound: StaleWorkBound, revision: u64) -> (Option<u64>, u64) {
    (bound_field(bound), revision)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == database@,
))]
pub(super) fn founder_bytes(database: &[u8; 16]) -> Vec<u8> {
    let mut field = Vec::with_capacity(16);
    field.extend_from_slice(database);
    field
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> id != 0,
))]
pub(super) fn names_database(id: u128) -> bool {
    id != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if domain + 8 + body <= usize::MAX { domain + 8 + body } else { usize::MAX as int },
))]
pub(super) fn signing_capacity(domain: usize, body: usize) -> usize {
    if domain > usize::MAX - 8 || body > usize::MAX - 8 - domain {
        usize::MAX
    } else {
        domain + 8 + body
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == prefix(domain@, revision),
))]
pub(super) fn signing_prefix(domain: &[u8], revision: u64, body_len: usize) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(signing_capacity(domain.len(), body_len));
    bytes.extend_from_slice(domain);
    bytes.extend_from_slice(&big_endian::encode(revision));
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == prefix(domain@, revision) + body@,
))]
pub(super) fn signed_body(domain: &[u8], revision: u64, body: &[u8]) -> Vec<u8> {
    let mut bytes = signing_prefix(domain, revision, body.len());
    bytes.extend_from_slice(body);
    bytes
}
