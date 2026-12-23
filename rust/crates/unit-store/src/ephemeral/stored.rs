//! The stored form of a witness fence, behind its tag.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct Fence {
    pub floor: u64,
    pub generation: u64,
}
