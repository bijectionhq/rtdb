//! What the read of a meta file for its sketches is funded with.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::byte_sum::ByteSum;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::byte_sum::addressable;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Eight times the stored bytes and a mebibyte. `None` where that exceeds addressable memory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressable((stored * 8 + 0x10_0000) as nat)))]
pub(super) fn read_bound(stored: usize) -> Option<usize> { ByteSum::of(stored).times(8).plus(0x10_0000).get() }
