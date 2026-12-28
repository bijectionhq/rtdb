//! The stored form of the index of packs, behind its magic.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

#[derive(CanonicalCodec)]
pub struct Index {
    pub retired_through: u64,
    pub packs: Vec<Pack>,
}

#[derive(CanonicalCodec)]
pub struct Pack {
    pub first: u64,
    pub last: u64,
    pub birth: bool,
    pub bytes: u64,
}
