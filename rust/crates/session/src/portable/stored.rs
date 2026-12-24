//! What stands before the sealed bytes of a portable record.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// The tag is the version of the form.
#[derive(CanonicalCodec)]
#[codec(tag = 1)]
pub struct SealedHeader {
    /// The key that sealed the record.
    pub key_id: u32,
}
