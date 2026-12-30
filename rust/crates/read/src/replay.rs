//! The replay identity shared by observations and contributor requests.
use rtdb_storage_encoding::hash::Digest;
use sha2::Digest as _;

/// A query dependency and its authenticated replay input, carried as a unit.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct QueryWitness {
    pub sealed: Vec<u8>,
    pub recipe: Vec<u8>,
}

impl QueryWitness {
    /// Deduplicate only presentations of the same handle and the same replay input.
    pub fn cache_key(&self) -> (Vec<u8>, Digest) {
        (self.sealed.clone(), recipe_digest(&self.recipe))
    }
}

#[test]
fn replay_cache_distinguishes_the_handle_and_the_recipe() {
    let witness = QueryWitness { sealed: vec![1], recipe: vec![2] };
    let other_handle = QueryWitness { sealed: vec![3], ..witness.clone() };
    let other_recipe = QueryWitness { recipe: vec![4], ..witness.clone() };
    assert_ne!(witness.cache_key(), other_handle.cache_key());
    assert_ne!(witness.cache_key(), other_recipe.cache_key());
}

pub fn recipe_digest(recipe: &[u8]) -> Digest {
    sha2::Sha256::new_with_prefix(b"rtdb.read/answer-recipe-digest/v1\0").chain_update(recipe).finalize().into()
}
