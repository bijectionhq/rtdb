//! The entries of a stored timeline node. They fill the node behind its tag.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// A change of the quantity at one instant.
#[derive(CanonicalCodec)]
pub struct Point {
    pub at: u64,
    /// In two's complement.
    pub change: u128,
}

#[derive(CanonicalCodec)]
pub struct Child {
    pub depth: [u8; 1],
    pub first: u64,
    pub points: u64,
    /// In two's complement, like `high`.
    pub net: u128,
    pub high: u128,
}
