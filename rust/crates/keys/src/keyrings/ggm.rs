//! A GGM seed tree over a publication's `(object, page)` leaves, and its puncturing.
//!
//! A leaf's index is its object ordinal in the top [`OBJECT_BITS`] and its page ordinal in the low [`PAGE_BITS`], so
//! one object's pages form one subtree, punctured in one step when the whole object goes.
//! The keyring holds a cover: disjoint subtrees whose seeds derive every leaf not punctured. Puncturing replaces the
//! covering node with the siblings along the path to the punctured subtree, so each page puncture adds at most
//! `OBJECT_BITS + PAGE_BITS` = 32 nodes of 41 bytes (1,312 bytes), and an object puncture at most 16 (656 bytes).

use keyhome::{Error, Key32, Result};
use rtdb_crypto::symmetric::HmacSha256;

pub const OBJECT_BITS: u8 = 16;
pub const PAGE_BITS: u8 = 16;
const DEPTH: u8 = OBJECT_BITS + PAGE_BITS;

/// One page of one object of a publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Leaf {
    pub object: u32,
    pub page: u32,
}

impl Leaf {
    /// Refuses an ordinal past the format's widths rather than letting it wrap onto another leaf.
    pub(crate) fn index(self) -> Result<u64> {
        if self.object >> OBJECT_BITS != 0 || self.page >> PAGE_BITS != 0 {
            return Err(Error::Invalid(format!(
                "leaf {self:?} is past the keyring's {OBJECT_BITS}+{PAGE_BITS}-bit widths"
            )));
        }
        Ok((u64::from(self.object) << PAGE_BITS) | u64::from(self.page))
    }
}

/// The subtree of the leaves whose top `depth` bits are `prefix`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Subtree {
    pub(crate) depth: u8,
    pub(crate) prefix: u64,
}

impl Subtree {
    pub(crate) fn page(leaf: Leaf) -> Result<Self> {
        Ok(Self {
            depth: DEPTH,
            prefix: leaf.index()?,
        })
    }

    pub(crate) fn object(object: u32) -> Result<Self> {
        Leaf { object, page: 0 }.index()?;
        Ok(Self {
            depth: OBJECT_BITS,
            prefix: u64::from(object),
        })
    }

    pub(crate) fn valid(self) -> bool {
        self.depth <= DEPTH && self.prefix >> self.depth == 0
    }

    /// Whether `other` lies within this subtree.
    fn contains(self, other: Subtree) -> bool {
        other.depth >= self.depth && other.prefix >> (other.depth - self.depth) == self.prefix
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Node {
    pub(crate) at: Subtree,
    pub(crate) seed: Key32,
}

fn child(seed: &Key32, bit: u64) -> Key32 {
    Key32::new(HmacSha256::new(seed.as_bytes()).sign(&[b'g', b'g', b'm', u8::from(bit == 1)]))
}

/// Disjoint subtrees covering every leaf whose key is still derivable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Cover(pub(crate) Vec<Node>);

impl Cover {
    pub(crate) fn new(root: Key32) -> Self {
        Self(vec![Node {
            at: Subtree {
                depth: 0,
                prefix: 0,
            },
            seed: root,
        }])
    }

    /// The seed of `leaf`, or [`Error::Punctured`] where no node covers it.
    pub(crate) fn leaf(&self, leaf: Leaf) -> Result<Key32> {
        let target = Subtree::page(leaf)?;
        let node = self
            .0
            .iter()
            .find(|node| node.at.contains(target))
            .ok_or(Error::Punctured)?;
        let mut seed = node.seed.clone();
        for depth in node.at.depth..DEPTH {
            seed = child(&seed, (target.prefix >> (DEPTH - depth - 1)) & 1);
        }
        Ok(seed)
    }

    /// Removes `gone` from the cover; a subtree already outside it changes nothing.
    pub(crate) fn puncture(&mut self, gone: Subtree) {
        self.0.retain(|node| !gone.contains(node.at));
        let Some(position) = self.0.iter().position(|node| node.at.contains(gone)) else {
            return;
        };
        let Node { at, seed } = self.0.swap_remove(position);
        let mut seed = seed;
        for depth in at.depth..gone.depth {
            let bit = (gone.prefix >> (gone.depth - depth - 1)) & 1;
            let prefix = gone.prefix >> (gone.depth - depth - 1);
            self.0.push(Node {
                at: Subtree {
                    depth: depth + 1,
                    prefix: prefix ^ 1,
                },
                seed: child(&seed, bit ^ 1),
            });
            seed = child(&seed, bit);
        }
        self.0.sort_by_key(|node| node.at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_punctured_page_is_underivable_and_every_other_leaf_keeps_its_seed() {
        let original = Cover::new(Key32::new([7; 32]));
        let mut cover = original.clone();
        let gone = Leaf { object: 3, page: 9 };
        cover.puncture(Subtree::page(gone).unwrap());
        assert_eq!(cover.leaf(gone), Err(Error::Punctured));
        assert!(cover.0.len() <= usize::from(DEPTH));
        for leaf in [
            Leaf { object: 3, page: 8 },
            Leaf {
                object: 3,
                page: 10,
            },
            Leaf { object: 0, page: 0 },
            Leaf {
                object: 65_535,
                page: 65_535,
            },
        ] {
            assert_eq!(
                cover.leaf(leaf).unwrap(),
                original.leaf(leaf).unwrap(),
                "{leaf:?}"
            );
        }
        assert!(
            !cover.0.iter().any(|node| node.seed == original.0[0].seed),
            "the root seed is gone"
        );
    }

    #[test]
    fn an_object_puncture_removes_every_page_of_the_object_and_absorbs_its_page_punctures() {
        let original = Cover::new(Key32::new([1; 32]));
        let mut cover = original.clone();
        cover.puncture(Subtree::page(Leaf { object: 5, page: 1 }).unwrap());
        cover.puncture(Subtree::object(5).unwrap());
        for page in [0, 1, 65_535] {
            assert_eq!(cover.leaf(Leaf { object: 5, page }), Err(Error::Punctured));
        }
        assert_eq!(
            cover.leaf(Leaf { object: 4, page: 1 }).unwrap(),
            original.leaf(Leaf { object: 4, page: 1 }).unwrap()
        );
        assert_eq!(
            cover.leaf(Leaf { object: 6, page: 0 }).unwrap(),
            original.leaf(Leaf { object: 6, page: 0 }).unwrap()
        );
    }

    #[test]
    fn an_ordinal_past_the_widths_is_refused_rather_than_wrapped() {
        assert!(matches!(
            Leaf {
                object: 1 << 16,
                page: 0
            }
            .index(),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            Leaf {
                object: 0,
                page: 1 << 16
            }
            .index(),
            Err(Error::Invalid(_))
        ));
    }
}
