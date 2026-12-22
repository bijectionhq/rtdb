//! A GGM seed tree over a publication's `(object, page)` leaves, and its puncturing.
//!
//! A leaf's index is its object ordinal in the top [`OBJECT_BITS`] and its page ordinal in the low [`PAGE_BITS`], so
//! one object's pages form one subtree, punctured in one step when the whole object goes.
//! The keyring holds a cover: disjoint subtrees whose seeds derive every leaf not punctured. Puncturing replaces the
//! covering node with the siblings along the path to the punctured subtree, so each page puncture adds at most
//! `OBJECT_BITS + PAGE_BITS` = 32 nodes of 41 bytes (1,312 bytes), and an object puncture at most 16 (656 bytes).

mod apart;

use std::{collections::BTreeSet, sync::{Arc, OnceLock}};

use keyhome::{Error, Key32, Result};
use rtdb_crypto::symmetric::HmacSha256;

use apart::{Span, apart};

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
    pub(super) fn contains(self, other: Subtree) -> bool {
        other.depth >= self.depth && other.prefix >> (other.depth - self.depth) == self.prefix
    }

    /// The indices of the leaves of a valid subtree.
    fn span(self) -> Span {
        let width = 1u64 << (DEPTH - self.depth);
        let start = self.prefix * width;
        Span { start, end: start + width }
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

/// Lock-free prefix cache for unpunctured root covers: caches depth-12 seeds for object ordinals `0..4096`
/// (256 buckets of 16 objects each), saving 12 sequential HMAC-SHA256 steps on every leaf derivation.
struct PrefixCache {
    depth4_zero: OnceLock<Key32>,
    depth12: Box<[OnceLock<Key32>; 256]>,
}

impl PrefixCache {
    fn new() -> Self {
        Self {
            depth4_zero: OnceLock::new(),
            depth12: Box::new(std::array::from_fn(|_| OnceLock::new())),
        }
    }

    fn seed_at_depth12(&self, root: &Key32, bucket: usize) -> &Key32 {
        self.depth12[bucket].get_or_init(|| {
            let base = self.depth4_zero.get_or_init(|| {
                let mut seed = root.clone();
                for _ in 0..4 {
                    seed = child(&seed, 0);
                }
                seed
            });
            let mut seed = base.clone();
            let bits = bucket as u64;
            for depth in 0..8 {
                seed = child(&seed, (bits >> (7 - depth)) & 1);
            }
            seed
        })
    }
}

/// Disjoint subtrees covering every leaf whose key is still derivable.
#[derive(Clone)]
pub(crate) struct Cover {
    pub(crate) nodes: Vec<Node>,
    cache: Arc<PrefixCache>,
}

impl std::fmt::Debug for Cover {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Cover").field(&self.nodes).finish()
    }
}

impl PartialEq for Cover {
    fn eq(&self, other: &Self) -> bool {
        self.nodes == other.nodes
    }
}

impl Eq for Cover {}

impl Cover {
    pub(crate) fn from_nodes(nodes: Vec<Node>) -> Self {
        Self { nodes, cache: Arc::new(PrefixCache::new()) }
    }

    pub(crate) fn new(root: Key32) -> Self {
        Self::from_nodes(vec![Node {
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
        if let [root] = self.nodes.as_slice()
            && root.at.depth == 0
            && leaf.object < 4096
        {
            let mut seed = self.cache.seed_at_depth12(&root.seed, (leaf.object >> 4) as usize).clone();
            for depth in 12..DEPTH {
                seed = child(&seed, (target.prefix >> (DEPTH - depth - 1)) & 1);
            }
            return Ok(seed);
        }
        let node = self
            .nodes
            .iter()
            .find(|node| node.at.contains(target))
            .ok_or(Error::Punctured)?;
        let mut seed = node.seed.clone();
        for depth in node.at.depth..DEPTH {
            seed = child(&seed, (target.prefix >> (DEPTH - depth - 1)) & 1);
        }
        Ok(seed)
    }

    /// Whether the nodes are disjoint and derive no leaf of `punctures`.
    pub(crate) fn excludes(&self, punctures: &BTreeSet<Subtree>) -> bool {
        let ascending = |mut spans: Vec<Span>| {
            spans.sort_unstable_by_key(|span| span.start);
            spans
        };
        let cover = ascending(self.nodes.iter().map(|node| node.at.span()).collect());
        apart(&cover, &ascending(punctures.iter().map(|gone| gone.span()).collect()))
    }

    /// Removes `gone` from the cover; a subtree already outside it changes nothing.
    pub(crate) fn puncture(&mut self, gone: Subtree) {
        self.cache = Arc::new(PrefixCache::new());
        self.nodes.retain(|node| !gone.contains(node.at));
        let Some(position) = self.nodes.iter().position(|node| node.at.contains(gone)) else {
            return;
        };
        let Node { at, seed } = self.nodes.swap_remove(position);
        let mut seed = seed;
        for depth in at.depth..gone.depth {
            let bit = (gone.prefix >> (gone.depth - depth - 1)) & 1;
            let prefix = gone.prefix >> (gone.depth - depth - 1);
            self.nodes.push(Node {
                at: Subtree {
                    depth: depth + 1,
                    prefix: prefix ^ 1,
                },
                seed: child(&seed, bit ^ 1),
            });
            seed = child(&seed, bit);
        }
        self.nodes.sort_by_key(|node| node.at);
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
        assert!(cover.nodes.len() <= usize::from(DEPTH));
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
            !cover.nodes.iter().any(|node| node.seed == original.nodes[0].seed),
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
    fn a_cover_excludes_every_puncture_it_took_and_no_other_cover_does() {
        let original = Cover::new(Key32::new([3; 32]));
        let mut cover = original.clone();
        let mut punctures = BTreeSet::new();
        for gone in [
            Subtree::page(Leaf { object: 5, page: 1 }).unwrap(),
            Subtree::page(Leaf { object: 5, page: 65_535 }).unwrap(),
            Subtree::page(Leaf { object: 65_535, page: 65_535 }).unwrap(),
            Subtree::object(5).unwrap(),
            Subtree::object(0).unwrap(),
        ] {
            let before = cover.clone();
            cover.puncture(gone);
            punctures.insert(gone);
            assert!(cover.excludes(&punctures), "{gone:?}");
            assert!(!original.excludes(&punctures));
            if before != cover { assert!(!before.excludes(&punctures), "{gone:?} was still derivable"); }
        }
        let doubled = Cover::from_nodes([original.nodes.clone(), cover.nodes].concat());
        assert!(!doubled.excludes(&BTreeSet::new()), "a puncture removes one covering node only");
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

    #[test]
    fn prefix_cache_matches_direct_derivation_across_boundaries_and_punctures() {
        let root_seed = Key32::new([42; 32]);
        let direct = |leaf: Leaf| -> Key32 {
            let target = Subtree::page(leaf).unwrap();
            let mut seed = root_seed.clone();
            for depth in 0..DEPTH {
                seed = child(&seed, (target.prefix >> (DEPTH - depth - 1)) & 1);
            }
            seed
        };
        let mut cover = Cover::new(root_seed.clone());
        let sample = [
            Leaf { object: 0, page: 0 },
            Leaf { object: 0, page: 17 },
            Leaf { object: 15, page: 65_535 },
            Leaf { object: 16, page: 0 },
            Leaf { object: 255, page: 3 },
            Leaf { object: 4095, page: 0 },
            Leaf { object: 4095, page: 65_535 },
            Leaf { object: 4096, page: 0 },
            Leaf { object: 65_535, page: 1 },
        ];
        // Populate cache and re-read from cache, verifying byte-for-byte parity with direct descent.
        for _ in 0..2 {
            for &leaf in &sample {
                assert_eq!(cover.leaf(leaf).unwrap(), direct(leaf), "{leaf:?}");
            }
        }
        // Puncture an object inside the cached prefix range and ensure cache invalidation holds.
        cover.puncture(Subtree::object(16).unwrap());
        assert_eq!(cover.leaf(Leaf { object: 16, page: 0 }), Err(Error::Punctured));
        for &leaf in &sample {
            if leaf.object == 16 { continue; }
            assert_eq!(cover.leaf(leaf).unwrap(), direct(leaf), "post-puncture {leaf:?}");
        }
    }
}
