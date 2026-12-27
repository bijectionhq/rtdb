//! What stands in front of the last place in a census continuation.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct CursorHeader {
    /// A database and a version, as `Cut::to_bytes` writes them.
    pub cut: [u8; 24],
    pub system_time: i64,
    pub context: [u8; 32],
}
