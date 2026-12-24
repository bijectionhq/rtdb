//! The 32 bytes of a binding unit.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct UnitImage {
    pub cell: u64,
    /// The name of the form. A reader refuses every other.
    pub form: [u8; 8],
    /// Unix milliseconds, most significant byte first.
    pub mint_ms: [u8; 6],
    pub random: [u8; 10],
}
