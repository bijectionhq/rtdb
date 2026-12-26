//! Length words for the three byte strings of a rendezvous score.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The prefix saturates at four bytes. The caller still passes the complete field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@ == big_endian::bytes32(if length > u32::MAX { u32::MAX } else { length as u32 }),
        length <= u32::MAX ==> big_endian::value32(out@) == length,
        length > u32::MAX ==> big_endian::value32(out@) == u32::MAX,
))]
pub(super) fn length_prefix(length: usize) -> [u8; 4] {
    let word = if length > u32::MAX as usize { u32::MAX } else { length as u32 };
    #[cfg(verus_keep_ghost)]
    proof! { big_endian::value_bytes32(word); }
    big_endian::encode32(word)
}
