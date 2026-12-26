//! Fixed-width fields on either side of the patch name in a keyring successor.
//! Their order is part of the ordering of the stored run.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct SourcePage {
    pub object: u32,
    pub page: u32,
}

#[derive(CanonicalCodec)]
pub struct PatchPage {
    pub page: u32,
    pub scope: [u8; 16],
    pub segment: u64,
}
