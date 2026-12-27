//! The stored forms of a page reference and of a page address.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// Where a page is. Each row of a branch page has one, and so has a page reference.
#[derive(CanonicalCodec)]
pub struct Allocation {
    pub database: [u8; 16],
    pub sequence: u64,
}

/// What stands in front of the summary in a page reference.
#[derive(CanonicalCodec)]
pub struct Header {
    pub magic: [u8; 8],
    pub allocation: Allocation,
    pub digest: [u8; 32],
    pub length: u64,
    pub height: [u8; 1],
}
