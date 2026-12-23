//! The stored form of the custody of a staged payload.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// The tag is the version of the form.
#[derive(CanonicalCodec)]
#[codec(tag = 3)]
pub struct Custody {
    pub epoch: u64,
    pub lineage: [u8; 16],
    pub keyring: [u8; 16],
    pub object: u16,
    /// In ascending order, each once.
    pub units: Vec<[u8; 32]>,
}
