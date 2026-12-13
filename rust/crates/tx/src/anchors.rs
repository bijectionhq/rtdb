//! Binding locations shared by staged publications and the retired anchor receipt discriminator.

use sha2::{Digest as _, Sha256};

/// The zero-based location of a binding reference in a staged part, primary arm followed by fallback.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StageBindingLocation {
    pub mutation_ordinal: u32,
    pub binding_ref_index: u32,
}

pub fn anchor_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/anchor-namespace/v1").into() }
