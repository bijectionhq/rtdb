//! What stands in front of the generations in a published lease.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct LeaseHeader {
    pub database: [u8; 16],
    pub position: u64,
    /// Unix microseconds.
    pub before: i64,
}
