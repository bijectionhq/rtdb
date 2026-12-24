//! What the event of an arming hashes, when a restore brings back an arming that had fired above its cap.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct RestoredArming {
    pub previous: [u8; 16],
    pub restore_at: u64,
    pub cap_position: u64,
}
