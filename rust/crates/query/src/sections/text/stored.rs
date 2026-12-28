//! Fixed suffix after the filter fields of a signed text posting.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct PostingSuffix {
    pub frequency: u32,
    pub length: u32,
    pub expiry: i64,
}
