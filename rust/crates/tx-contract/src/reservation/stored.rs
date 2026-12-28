//! What stands in front of the footprint in a sealed conflict.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct ConflictHeader {
    pub database: [u8; 16],
    pub principal: [u8; 32],
    pub scope: [u8; 32],
    pub incarnation: u64,
    pub position: u64,
    pub attempt: [u8; 32],
    pub guard: u32,
}
