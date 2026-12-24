//! One generation of a wrapping protection, as units and publications carry it.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// One generation of a caller-assigned protection identity.
/// The byte representation is injective and travels in the ordinary row unit set.
#[derive(CanonicalCodec, Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct GenerationUnit {
    pub protection: [u8; 32],
    pub generation: u64,
}
