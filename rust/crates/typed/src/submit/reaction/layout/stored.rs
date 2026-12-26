//! The body of the token that names the lane layout a reader saw.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(CanonicalCodec)]
pub struct Witness {
    pub incarnation: u64,
    pub observed: u64,
    pub principal: [u8; 32],
    pub id: [u8; 16],
    pub generation: u64,
    pub count: u32,
}
