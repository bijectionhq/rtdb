//! The body of the token that addresses a held answer.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct Handle {
    pub position: u64,
    pub digest: [u8; 32],
}
