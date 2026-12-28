//! The unit prefixes that a selection of erasure units covers.

use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closure_scope_step;

/// Fixed-size conservative index of an immutable dependency selection.
/// A missing prefix proves disjointness. A hit can require an extra visit
/// but never replaces an exact membership or closure lookup.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClosureScope(Box<[[u64; 32]; 32]>);

#[allow(clippy::indexing_slicing, reason = "A 16-bit prefix has two five-bit word coordinates and one six-bit offset.")]
impl ClosureScope {
    pub fn prefix(unit: &[u8; 32]) -> u16 {
        let [a, b, ..] = *unit;
        closure_scope_step::prefix_of(a, b)
    }

    pub fn new<'a>(units: impl IntoIterator<Item = &'a [u8; 32]>) -> Self {
        let mut words = Box::new([[0; 32]; 32]);
        for unit in units {
            let (row, word, bit) = closure_scope_step::place_of(Self::prefix(unit));
            words[row][word] = closure_scope_step::marked(words[row][word], bit);
        }
        Self(words)
    }

    pub fn contains_prefix(&self, prefix: u16) -> bool {
        let (row, word, bit) = closure_scope_step::place_of(prefix);
        closure_scope_step::is_marked(self.0[row][word], bit)
    }

    pub fn contains(&self, unit: &[u8; 32]) -> bool {
        self.contains_prefix(Self::prefix(unit))
    }
}
