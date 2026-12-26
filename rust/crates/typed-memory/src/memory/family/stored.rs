//! The fixed prefix of a sealed family subject cursor.
//! Epochs keep their little-endian wire order before the optional member position.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct CursorHeader {
    pub context: [u8; 32],
    pub revision: [u8; 8],
    pub intake: [u8; 8],
    pub member: [u8; 8],
}
