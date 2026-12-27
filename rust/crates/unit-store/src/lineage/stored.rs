//! The stored form of a fork's reference to the root that it was born on, behind its format.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct BirthRoot {
    pub position: u64,
    pub root: [u8; 32],
}
