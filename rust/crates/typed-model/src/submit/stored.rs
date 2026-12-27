//! The payload of the retry key under which a writer expires an index stage.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
#[codec(tag = 1)]
pub struct StageExpiry {
    pub stamp: [u8; 32],
    /// The front of the writer's attempt.
    pub attempt: [u8; 30],
}
