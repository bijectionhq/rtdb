//! The stored form of the memo of a terminal seal.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// The tag is the version of the form.
#[derive(CanonicalCodec)]
#[codec(tag = 1)]
pub struct Memo {
    pub successor: [u8; 16],
    pub capture_digest: [u8; 32],
}
