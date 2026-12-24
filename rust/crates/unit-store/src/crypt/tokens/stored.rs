//! What stands in front of a wrapped token key, and what a scoped claim and a page token seal.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// The key that wraps, in front of the wrapped bytes. It is also what the wrapping binds.
#[derive(CanonicalCodec)]
pub struct Generation {
    pub space: [u8; 32],
    pub number: u64,
}

/// Behind the domain of a scoped claim.
#[derive(CanonicalCodec)]
pub struct ScopedClaim {
    pub basis: [u8; 24],
    pub valid_at: i64,
    pub namespace: [u8; 16],
    pub nonce: [u8; 16],
}

#[derive(CanonicalCodec)]
pub struct Page {
    pub basis: [u8; 24],
    pub clock: i64,
    pub offset: u64,
    pub request: [u8; 32],
    pub erasure: [u8; 32],
    pub sent: [u8; 32],
    pub expires_at: i64,
}
