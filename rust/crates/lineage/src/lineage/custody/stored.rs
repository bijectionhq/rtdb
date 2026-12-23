//! The stored form of a page of historical edges, behind its format.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct Page {
    pub parent: [u8; 16],
    pub ordinal: u64,
    pub previous: [u8; 32],
    pub floor: u64,
    pub children: Vec<[u8; 16]>,
}
