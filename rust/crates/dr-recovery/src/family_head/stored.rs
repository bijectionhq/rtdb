//! What follows the revision in a family header. The first revision has no predecessor, and every later one names it.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct First {
    pub operation: [u8; 32],
    pub state_root: [u8; 32],
}

#[derive(CanonicalCodec)]
pub struct Later {
    /// The digest of the header one revision before.
    pub predecessor: [u8; 32],
    pub operation: [u8; 32],
    pub state_root: [u8; 32],
}
