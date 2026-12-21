//! A reverse entry is keyed by a full unit digest, a zero separator
//! and the exact staged address. Both readers scan the same range.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_value::unit_digest::UnitDigest;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Unit prefix followed by an opaque directory address.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == unit.0@ + seq![0u8] + address@,
))]
pub fn unit_custody_key(unit: UnitDigest, address: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(address.len().saturating_add(33));
    key.extend_from_slice(&unit.0);
    key.push(0);
    key.extend_from_slice(address);
    key
}

/// One half-open interval for directory receipt keys and custody digests.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.start@ == owner@ + seq![0u8], out.end@ == owner@ + seq![1u8],
))]
pub fn staging_range(owner: &[u8]) -> Range<Vec<u8>> {
    let capacity = owner.len().saturating_add(1);
    let mut start = Vec::with_capacity(capacity);
    start.extend_from_slice(owner);
    start.push(0);
    let mut end = Vec::with_capacity(capacity);
    end.extend_from_slice(owner);
    end.push(1);
    start..end
}

/// A reverse row carries no value. A bare prefix names no staged part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (key@.len() > 33 && key@.take(32) == unit.0@ && key@[32] == 0 && value@.len() == 0),
        out matches Some(address) ==> address@.len() > 0 && key@ == unit.0@ + seq![0u8] + address@,
))]
pub fn unit_custody_address(unit: UnitDigest, key: &[u8], value: &[u8]) -> Option<Vec<u8>> {
    if !value.is_empty() || key.len() <= 33 || key[32] != 0 || key[..32] != unit.0[..] {
        return None;
    }
    let mut address = Vec::new();
    address.extend_from_slice(&key[33..]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(key@.take(32) =~= unit.0@);
        assert(key@ =~= unit.0@ + seq![0u8] + address@);
    };
    Some(address)
}
