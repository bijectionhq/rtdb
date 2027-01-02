//! A GGM seed tree over a publication's `(object, page)` leaves, and its puncturing.
//!
//! A leaf's index is its object ordinal in the top [`OBJECT_BITS`] and its page ordinal in the low [`PAGE_BITS`], so
//! one object's pages form one subtree, punctured in one step when the whole object goes.
//! The keyring holds a cover: disjoint subtrees whose seeds derive every leaf not punctured. Puncturing replaces the
//! covering node with the siblings along the path to the punctured subtree, so each page puncture adds at most
//! `OBJECT_BITS + PAGE_BITS` = 32 nodes of 41 bytes (1,312 bytes), and an object puncture at most 16 (656 bytes).

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod apart;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod path;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tiles;

#[path = "ggm_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ggm_step;

use std::{collections::BTreeSet, sync::{Arc, OnceLock}};

use bijection_effects::Key32;
use rtdb_crypto::symmetric::HmacSha256;

#[derive(Debug, PartialEq, Eq)]
pub enum LeafError {
    Invalid(String),
    Corrupt(String),
    Punctured,
}

#[cfg(feature = "key-home")]
impl From<LeafError> for keyhome::Error {
    fn from(error: LeafError) -> Self {
        match error {
            LeafError::Invalid(reason) => Self::Invalid(reason),
            LeafError::Corrupt(reason) => Self::Corrupt(reason),
            LeafError::Punctured => Self::Punctured,
        }
    }
}

type Result<T> = std::result::Result<T, LeafError>;

use apart::{Leaves, apart};
use cut::{Part, Step, cut};
use path::{DEPTH, turn};

pub(crate) use cut::Subtree;

pub use path::{OBJECT_BITS, PAGE_BITS};

/// One page of one object of a publication.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Leaf {
    pub object: u32,
    pub page: u32,
}

impl Leaf {
    /// Refuses an ordinal past the format's widths rather than letting it wrap onto another leaf.
    pub(crate) fn index(self) -> Result<u64> {
        path::leaf_index(self.object, self.page).ok_or_else(|| {
            LeafError::Invalid(format!("leaf {self:?} is past the keyring's {OBJECT_BITS}+{PAGE_BITS}-bit widths"))
        })
    }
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

    /// The greatest subtrees that hold no object of `named`, which ascends. Together with those objects they are the tree.
    /// They are checked as one tiling, because a leaf that is in neither would stay readable and one in both would lose the
    /// key of a named object.
    pub(crate) fn without(named: &[u32]) -> Result<Vec<Self>> {
        fn split(at: Subtree, named: &[u32], free: &mut Vec<Subtree>) {
            match ggm_step::partition(named.len(), at.depth, OBJECT_BITS) {
                ggm_step::Partition::Free => return free.push(at),
                ggm_step::Partition::Named => return,
                ggm_step::Partition::Split => {}
            }
            let (depth, low, high) = ggm_step::children(at.depth, at.prefix);
            let below = named.partition_point(|object| ggm_step::below(*object, OBJECT_BITS, depth, high));
            let (left, right) = named.split_at(below);
            split(Subtree { depth, prefix: low }, left, free);
            split(Subtree { depth, prefix: high }, right, free);
        }
        let mut free = Vec::new();
        split(Self { depth: 0, prefix: 0 }, named, &mut free);
        let mut spans = named.iter().map(|&object| Self::object(object).map(Self::leaves)).collect::<Result<Vec<_>>>()?;
        spans.extend(free.iter().map(|at| at.leaves()));
        spans.sort_unstable_by_key(|span| span.start);
        if tiles::tiles(&spans) { Ok(free) } else { Err(LeafError::Corrupt("a keyring's names do not split its tree".into())) }
    }

    pub(crate) fn valid(self) -> bool {
        path::in_tree(self.depth, self.prefix)
    }

    /// Whether `other` lies within this subtree.
    pub(super) fn contains(self, other: Subtree) -> bool {
        path::holds(self.depth, self.prefix, other.depth, other.prefix)
    }

    /// The indices of the leaves of a valid subtree.
    fn leaves(self) -> Leaves {
        let (start, end) = path::leaves(self.depth, self.prefix);
        Leaves { start, end }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Node {
    pub(crate) at: Subtree,
    pub(crate) seed: Key32,
}

fn child(seed: &Key32, bit: u64) -> Key32 {
    Key32::new(HmacSha256::new(seed.as_bytes()).sign(&[b'g', b'g', b'm', ggm_step::direction(bit)]))
}

fn descend(from: &Key32, start: u8, prefix: u64) -> Key32 {
    let mut seed = from.clone();
    for depth in start..DEPTH {
        seed = child(&seed, turn(prefix, DEPTH, depth).bit);
    }
    seed
}

/// Lazy 16-page subtree cache anchored at depth 28: shares depth-30 (4-page) and depth-31
/// (2-page) sibling nodes across sequential page writes and caches derived depth-32 leaf seeds
/// for zero-HMAC repeated opens under an unpunctured root cover.
struct PageTile16 {
    depth28: Key32,
    depth30: [OnceLock<Key32>; 4],
    depth31: [OnceLock<Key32>; 8],
    leaves: [OnceLock<Key32>; 16],
}

impl PageTile16 {
    fn new(depth28: Key32) -> Self {
        Self {
            depth28,
            depth30: std::array::from_fn(|_| OnceLock::new()),
            depth31: std::array::from_fn(|_| OnceLock::new()),
            leaves: std::array::from_fn(|_| OnceLock::new()),
        }
    }

    #[allow(clippy::indexing_slicing, reason = "`local` is masked to `0..16`, `pair` to `0..8`, and `quad` to `0..4`.")]
    fn leaf(&self, local: usize) -> &Key32 {
        let idx = local & 0xF;
        self.leaves[idx].get_or_init(|| {
            let pair = idx >> 1;
            let d31 = self.depth31[pair].get_or_init(|| {
                let quad = pair >> 1;
                let d30 = self.depth30[quad].get_or_init(|| {
                    let s0 = child(&self.depth28, ((quad >> 1) & 1) as u64);
                    child(&s0, (quad & 1) as u64)
                });
                child(d30, (pair & 1) as u64)
            });
            child(d31, (idx & 1) as u64)
        })
    }
}

/// Lazy per-object page-tile cache under an unpunctured root cover: caches depth-16 (object),
/// depth-24 (256-page blocks for pages `0..1024`), and lazy 16-page subtree tiles (depth 28..32),
/// cutting sequential leaf derivation from 4 HMACs/page to 1.75 amortized and 0 on repeat reads.
struct ObjectPageTiles {
    depth16: Key32,
    depth24: [OnceLock<Key32>; 4],
    tiles: Box<[OnceLock<Box<PageTile16>>; 64]>,
}

impl ObjectPageTiles {
    fn new(depth12: &Key32, object: u32) -> Self {
        let mut seed = depth12.clone();
        let low4 = u64::from(object & 0xF);
        for depth in 0..4 {
            seed = child(&seed, turn(low4, 4, depth).bit);
        }
        Self {
            depth16: seed,
            depth24: std::array::from_fn(|_| OnceLock::new()),
            tiles: Box::new(std::array::from_fn(|_| OnceLock::new())),
        }
    }

    fn seed_at_leaf(&self, page: u32) -> Option<&Key32> {
        let tile = (page >> 4) as usize;
        let slot = self.tiles.get(tile)?;
        let tile_cache = slot.get_or_init(|| {
            let block = tile >> 4;
            let base = self.depth24.get(block).map(|cell| {
                cell.get_or_init(|| {
                    let mut seed = self.depth16.clone();
                    let block_bits = block as u64;
                    for depth in 0..8 {
                        seed = child(&seed, turn(block_bits, 8, depth).bit);
                    }
                    seed
                })
            });
            let mut seed = match base {
                Some(b) => b.clone(),
                None => self.depth16.clone(),
            };
            let tile_low4 = (tile & 0xF) as u64;
            for depth in 0..4 {
                seed = child(&seed, turn(tile_low4, 4, depth).bit);
            }
            Box::new(PageTile16::new(seed))
        });
        Some(tile_cache.leaf((page & 0xF) as usize))
    }
}

/// Lock-free prefix cache for unpunctured root covers: caches depth-12 seeds for object ordinals `0..4096`
/// (256 buckets of 16 objects each), plus lazy depth-28 page tiles (16 pages/tile, pages `0..1024`) for
/// objects `0..64`, saving 28 of 32 sequential HMAC-SHA256 steps on sequential page reads and writes.
struct PrefixCache {
    depth4_zero: OnceLock<Key32>,
    depth12: Box<[OnceLock<Key32>; 256]>,
    objects: Box<[OnceLock<ObjectPageTiles>; 64]>,
}

impl PrefixCache {
    fn new() -> Self {
        Self {
            depth4_zero: OnceLock::new(),
            depth12: Box::new(std::array::from_fn(|_| OnceLock::new())),
            objects: Box::new(std::array::from_fn(|_| OnceLock::new())),
        }
    }

    /// The seed of `bucket` under `root`, or `None` past the cached buckets.
    fn seed_at_depth12(&self, root: &Key32, bucket: usize) -> Option<&Key32> {
        let slot = self.depth12.get(bucket)?;
        Some(slot.get_or_init(|| {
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
                seed = child(&seed, turn(bits, 8, depth).bit);
            }
            seed
        }))
    }

    /// Deepest cached ancestor seed `(depth, &Key32)` for `(object, page)` under an unpunctured `root`.
    fn deepest_seed(&self, root: &Key32, object: u32, page: u32) -> Option<(u8, &Key32)> {
        let d12 = self.seed_at_depth12(root, ggm_step::cache_bucket(object))?;
        if let Some(obj_slot) = self.objects.get(object as usize) {
            let tiles = obj_slot.get_or_init(|| ObjectPageTiles::new(d12, object));
            if let Some(leaf) = tiles.seed_at_leaf(page) {
                return Some((DEPTH, leaf));
            }
            return Some((16, &tiles.depth16));
        }
        Some((12, d12))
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

    /// The seed of `leaf`, or [`LeafError::Punctured`] where no node covers it.
    pub(crate) fn leaf(&self, leaf: Leaf) -> Result<Key32> {
        let target = Subtree::page(leaf)?;
        if let Some((depth, cached)) = self.cached_prefix(leaf.object, leaf.page) {
            return Ok(descend(cached, depth, target.prefix));
        }
        let node = self.nodes.iter().find(|node| node.at.contains(target)).ok_or(LeafError::Punctured)?;
        Ok(descend(&node.seed, node.at.depth, target.prefix))
    }

    fn cached_prefix(&self, object: u32, page: u32) -> Option<(u8, &Key32)> {
        let root = self.nodes.first()?;
        if !ggm_step::cache_root(self.nodes.len(), root.at.depth) {
            return None;
        }
        self.cache.deepest_seed(&root.seed, object, page)
    }

    /// Whether the nodes are disjoint and derive no leaf of `punctures`.
    pub(crate) fn excludes(&self, punctures: &BTreeSet<Subtree>) -> bool {
        let ascending = |mut spans: Vec<Leaves>| {
            spans.sort_unstable_by_key(|span| span.start);
            spans
        };
        let cover = ascending(self.nodes.iter().map(|node| node.at.leaves()).collect());
        apart(&cover, &ascending(punctures.iter().map(|gone| gone.leaves()).collect()))
    }

    /// Removes `gone` from the cover; a subtree already outside it changes nothing.
    pub(crate) fn puncture(&mut self, gone: Subtree) {
        self.cache = Arc::new(PrefixCache::new());
        let places: Vec<Subtree> = self.nodes.iter().map(|node| node.at).collect();
        let mut nodes = Vec::with_capacity(ggm_step::cover_capacity(places.len(), gone.depth));
        for part in cut(&places, gone) {
            match part {
                Part::Whole(node) => nodes.extend(self.nodes.get(node).cloned()),
                Part::Split { node, steps } => {
                    self.split_node(node, steps, &mut nodes);
                }
            }
        }
        nodes.sort_by_key(|node| node.at);
        self.nodes = nodes;
    }

    fn split_node(&self, node: usize, steps: Vec<Step>, nodes: &mut Vec<Node>) {
        let Some(node) = self.nodes.get(node) else { return };
        let mut seed = node.seed.clone();
        for Step { left, bit } in steps {
            let (sibling, descend) = ggm_step::split_bits(bit);
            nodes.push(Node { at: left, seed: child(&seed, sibling) });
            seed = child(&seed, descend);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_page_completes_the_tree() {
        let last = Subtree::page(Leaf { object: 65_535, page: 65_535 }).unwrap().leaves();
        assert_eq!((last.start, last.end), (0xffff_ffff, 0x1_0000_0000));
        let before = Leaves { start: 0, end: last.start };
        assert!(!tiles::tiles(&[before]));
        assert!(tiles::tiles(&[before, last]));
        assert!(Subtree::page(Leaf { object: 65_535, page: 65_536 }).is_err());
        assert!(Subtree::page(Leaf { object: 65_536, page: 0 }).is_err());
    }

    #[test]
    fn a_tree_without_its_named_objects_opens_exactly_those() {
        assert_eq!(Subtree::without(&[]).unwrap(), [Subtree { depth: 0, prefix: 0 }]);
        assert!(Subtree::without(&[3, 3]).is_err(), "an ordinal has one name");
        for named in [vec![0], vec![65535], vec![0, 1, 2, 3], vec![3, 7, 40, 41, 65535]] {
            let original = Cover::new(Key32::new([7; 32]));
            let mut cover = original.clone();
            let free = Subtree::without(&named).unwrap();
            assert!(free.len() <= named.len() * usize::from(OBJECT_BITS));
            free.iter().for_each(|gone| cover.puncture(*gone));
            assert!(cover.excludes(&free.into_iter().collect()));
            for object in [0, 1, 2, 3, 4, 7, 8, 39, 40, 41, 42, 65534, 65535] {
                let leaf = Leaf { object, page: 5 };
                let expected = if named.contains(&object) { original.leaf(leaf) } else { Err(LeafError::Punctured) };
                assert_eq!(cover.leaf(leaf), expected, "{object} of {named:?}");
            }
        }
    }

    #[test]
    fn a_punctured_page_is_underivable_and_every_other_leaf_keeps_its_seed() {
        let original = Cover::new(Key32::new([7; 32]));
        let mut cover = original.clone();
        let gone = Leaf { object: 3, page: 9 };
        cover.puncture(Subtree::page(gone).unwrap());
        assert_eq!(cover.leaf(gone), Err(LeafError::Punctured));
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
            assert_eq!(cover.leaf(Leaf { object: 5, page }), Err(LeafError::Punctured));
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
            Err(LeafError::Invalid(_))
        ));
        assert!(matches!(
            Leaf {
                object: 0,
                page: 1 << 16
            }
            .index(),
            Err(LeafError::Invalid(_))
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
        assert_eq!(cover.leaf(Leaf { object: 16, page: 0 }), Err(LeafError::Punctured));
        for &leaf in &sample {
            if leaf.object == 16 { continue; }
            assert_eq!(cover.leaf(leaf).unwrap(), direct(leaf), "post-puncture {leaf:?}");
        }
    }

    #[test]
    fn depth28_page_tile_cache_matches_full_descent_and_invalidates_on_puncture() {
        let root = Key32::new([0x5Au8; 32]);
        let mut cover = Cover::new(root.clone());
        for object in [0u32, 1, 15, 16, 63, 64, 300] {
            for page in [0u32, 1, 15, 16, 17, 255, 256, 257, 1023, 1024, 2000] {
                let leaf = Leaf { object, page };
                let target = Subtree::page(leaf).unwrap();
                let expected = descend(&root, 0, target.prefix);
                assert_eq!(cover.leaf(leaf).unwrap(), expected, "mismatch for {leaf:?}");
            }
        }
        // Puncturing one leaf must clear the cache and refuse that leaf while preserving neighbors.
        let gone = Leaf { object: 0, page: 17 };
        cover.puncture(Subtree::page(gone).unwrap());
        assert_eq!(cover.leaf(gone), Err(LeafError::Punctured));
        let neighbor = Leaf { object: 0, page: 16 };
        let expected_neighbor = descend(&root, 0, Subtree::page(neighbor).unwrap().prefix);
        assert_eq!(cover.leaf(neighbor).unwrap(), expected_neighbor);
    }
}
