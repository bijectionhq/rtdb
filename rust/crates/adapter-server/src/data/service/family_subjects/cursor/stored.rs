//! The fixed records preceding a family cursor's optional protobuf position.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct Header {
    pub count: u32,
    pub intaken: u32,
    pub current: u32,
}

#[derive(CanonicalCodec)]
pub struct Coordinate {
    pub database: [u8; 16],
    pub position: u64,
}
