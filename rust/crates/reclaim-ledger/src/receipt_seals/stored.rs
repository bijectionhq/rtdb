//! The stored form of the pointer from a restore version to its opening, behind its tag.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct RestorePointer {
    pub at: u64,
}
