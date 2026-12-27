//! A timer name retains every digest bit outside the UUID version and variant.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stamped(bytes: Seq<u8>) -> Seq<u8>
    recommends bytes.len() == 16,
{
    bytes.update(6, (128 + bytes[6] as int % 16) as u8)
         .update(8, (128 + bytes[8] as int % 64) as u8)
}

}

/// Both tags set the high bit above a payload of at most six bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires payload < 64,
    ensures out == 128 + payload,
))]
fn tagged(payload: u8) -> u8 {
    128 + payload
}

/// Version 8 leaves four bits of octet 6 and the RFC variant leaves six of octet 8.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == stamped(keyed@),
))]
pub(super) fn keyed_name(keyed: [u8; 16]) -> [u8; 16] {
    let mut name = keyed;
    name[6] = tagged(keyed[6] % 16);
    name[8] = tagged(keyed[8] % 64);
    name
}
