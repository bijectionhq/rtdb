//! SHA-256 over the parts of one input, in the order they are given and with nothing between them.
//!
//! The contracts of the functions that hash a reply's inputs state the bytes they hash through this type. The Verus area
//! `reply_inputs` puts a specification in its place, so what this file must do is only what its names say (X-1).

use sha2::{Digest as _, Sha256};

use crate::hash::Digest;

pub struct Hashing(Sha256);

impl Hashing {
    pub fn new(domain: &[u8]) -> Self { Self(Sha256::new_with_prefix(domain)) }

    pub fn part(&mut self, part: &[u8]) { self.0.update(part); }

    pub fn finish(self) -> Digest { self.0.finalize().into() }
}
