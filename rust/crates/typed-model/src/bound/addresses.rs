//! Storage addresses of a bound's parent and owner blocks.

use rtdb_storage_encoding::row_key::row_key_into;
use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::row_key::row_key_spec, vstd::prelude::*};

pub const PARENT_PREFIX: [u8; 5] = [b'b', b'o', b'u', b'n', b'd'];

/// A bound's identity holds its table prefix, a digest of its index and generation, then a digest of its whole key.
pub type BoundId = [u8; 48];

/// The storage key of the parent row of the bound whose identity is `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == row_key_spec(PARENT_PREFIX@, id@),
))]
pub fn parent_key_of(id: &BoundId) -> Vec<u8> {
    let mut key = Vec::new();
    row_key_into(&PARENT_PREFIX, id, &mut key);
    key
}

/// The storage key of `owner`'s block row of the bound whose identity is `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == row_key_spec(big_endian::bytes(owner), id@),
))]
pub fn block_key_of(id: &BoundId, owner: u64) -> Vec<u8> {
    let mut key = Vec::new();
    row_key_into(&big_endian::encode(owner), id, &mut key);
    key
}
