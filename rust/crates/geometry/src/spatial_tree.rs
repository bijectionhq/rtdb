//! A packed STR tree for bounded geometry admission and query refinement.
use crate::{
    GeometryRefusal,
    GeometryWork,
};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frontier;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nearest;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nodes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tiles;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walks;
use nearest::{Measures, nearest};
use nodes::{Node, Nodes, packed};
use tiles::{ByMiddles, Spends};
use walks::{Pairs, Search, Steers, SteersPairs};

pub struct PackedBoxes {
    nodes: Nodes,
    root: Option<usize>,
}

/// The account to which the order of a level is charged.
struct Charged<'a>(&'a mut GeometryWork);

impl Spends<GeometryRefusal> for Charged<'_> {
    fn sort(&mut self, length: usize) -> Result<(), GeometryRefusal> {
        self.0.charge(length * (length.max(2).ilog2() as usize + 1))
    }
}

/// The caller of a search, by node and by item.
struct Steered<'a> {
    allow: &'a mut dyn FnMut(usize) -> bool,
    visit: &'a mut dyn FnMut(usize) -> bool,
    work: &'a mut GeometryWork,
}

impl Steers<GeometryRefusal> for Steered<'_> {
    fn charge(&mut self) -> Result<(), GeometryRefusal> { self.work.charge(1) }

    fn allow(&mut self, id: usize) -> bool { (self.allow)(id) }

    fn take(&mut self, item: usize) -> bool { (self.visit)(item) }
}

/// The caller of a join, by pair of nodes and by pair of items.
struct SteeredPairs<'a> {
    allow: &'a mut dyn FnMut(usize, usize) -> bool,
    visit: &'a mut dyn FnMut(usize, usize, &mut GeometryWork) -> Result<bool, GeometryRefusal>,
    work: &'a mut GeometryWork,
}

impl SteersPairs<GeometryRefusal> for SteeredPairs<'_> {
    fn charge(&mut self) -> Result<(), GeometryRefusal> { self.work.charge(1) }

    fn allow(&mut self, left: usize, right: usize) -> bool { (self.allow)(left, right) }

    fn take(&mut self, a: usize, b: usize) -> Result<bool, GeometryRefusal> { (self.visit)(a, b, self.work) }
}

/// The caller of a search for the nearest pair, by the boxes of two nodes and by two items.
struct Measured<'a, L, F> {
    lower_bound: &'a L,
    refine: &'a mut F,
    work: &'a mut GeometryWork,
}

/// What a pair that waits is charged.
const WAITING_BYTES: usize = 64;

impl<L, F> Measures<GeometryRefusal> for Measured<'_, L, F>
where
    L: Fn([f64; 4], [f64; 4]) -> f64,
    F: FnMut(usize, usize, f64, &mut GeometryWork) -> Result<f64, GeometryRefusal>,
{
    fn charge(&mut self) -> Result<(), GeometryRefusal> { self.work.charge(1) }

    fn hold(&mut self) -> Result<(), GeometryRefusal> { self.work.allocate(WAITING_BYTES) }

    fn release(&mut self) { self.work.release(WAITING_BYTES); }

    fn bound(&mut self, ours: &[f64; 4], theirs: &[f64; 4]) -> f64 { (self.lower_bound)(*ours, *theirs) }

    fn measure(&mut self, ours: usize, theirs: usize, best: f64) -> Result<f64, GeometryRefusal> {
        (self.refine)(ours, theirs, best, self.work)
    }
}

impl PackedBoxes {
    pub fn new(boxes: &[[f64; 4]], work: &mut GeometryWork) -> Result<Self, GeometryRefusal> {
        let mut level_count = boxes.len();
        let mut node_count = level_count;
        while level_count > 1 {
            level_count = level_count.div_ceil(16);
            node_count = node_count.saturating_add(level_count);
        }
        // Reserve every node once, its child references, and conservative
        // scratch for both level vectors and stable sorting. This accounts
        // for the actual packed layout rather than an oversized per-leaf cap.
        let node_bytes = node_count.saturating_mul(std::mem::size_of::<Node>());
        let child_bytes = node_count.saturating_mul(std::mem::size_of::<usize>());
        let scratch_bytes = boxes.len().saturating_mul(4 * std::mem::size_of::<usize>());
        work.allocate(
            node_bytes
                .saturating_add(child_bytes)
                .saturating_add(scratch_bytes)
                .saturating_add(256),
        )?;
        work.charge(boxes.len())?;
        let (nodes, root) = packed(boxes, node_count, &mut ByMiddles(Charged(work)))?;
        Ok(Self { nodes, root })
    }

    /// Best-first refinement of leaf pairs under a caller-supplied conservative
    /// distance bound: a number that no two leaves in the two boxes are nearer
    /// than, and NaN tells nothing. Only the frontier is retained, never a pair matrix. No pair is
    /// passed over that can be nearer than the answer, by however little.
    pub fn closest_pairs<F>(
        &self,
        other: &Self,
        best: f64,
        lower_bound: impl Fn([f64; 4], [f64; 4]) -> f64,
        mut refine: F,
        work: &mut GeometryWork,
    ) -> Result<f64, GeometryRefusal>
    where
        F: FnMut(usize, usize, f64, &mut GeometryWork) -> Result<f64, GeometryRefusal>,
    {
        let (Some(left), Some(right)) = (self.root, other.root) else {
            return Ok(best);
        };
        work.scoped(|work| {
            let by = &mut Measured { lower_bound: &lower_bound, refine: &mut refine, work };
            Ok(nearest(&self.nodes, left, &other.nodes, right, best, by)?.best)
        })
    }

    /// The span of time of every packed node, given that of every item. They need no second tree.
    pub fn hulls(&self, times: &[[i64; 2]], work: &mut GeometryWork) -> Result<Vec<[i64; 2]>, GeometryRefusal> {
        work.allocate(self.nodes.len().saturating_mul(std::mem::size_of::<[i64; 2]>()))?;
        work.charge(self.nodes.len().saturating_mul(2))?;
        self.nodes.hulls(times).ok_or_else(|| crate::invalid("Packed metadata differs from its leaves"))
    }

    /// Every intersecting unordered leaf pair, once. A dual-tree traversal
    /// avoids repeating a root-to-leaf search for each input edge and streams
    /// refinement through the caller's existing work account.
    pub fn pairs(
        &self,
        allow_nodes: &mut dyn FnMut(usize, usize) -> bool,
        visit: &mut dyn FnMut(usize, usize, &mut GeometryWork) -> Result<bool, GeometryRefusal>,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        let Some(root) = self.root else {
            return Ok(false);
        };
        self.nodes.paired(root, &mut Pairs::new(SteeredPairs { allow: allow_nodes, visit, work }))
    }

    pub fn search(
        &self,
        bbox: &[f64; 4],
        visit: &mut dyn FnMut(usize) -> bool,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        self.search_filtered(bbox, &mut |_| true, visit, work)
    }

    /// The additional node predicate can prune using parallel native metadata,
    /// without changing the tree or its existing spatial search semantics.
    pub fn search_filtered(
        &self,
        bbox: &[f64; 4],
        allow_node: &mut dyn FnMut(usize) -> bool,
        visit: &mut dyn FnMut(usize) -> bool,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        let Some(root) = self.root else {
            return Ok(false);
        };
        self.nodes.searched(root, bbox, &mut Search::new(Steered { allow: allow_node, visit, work }))
    }
}

/// Packed candidate edges, shared by admission, covers and metric refinement.
/// A WGS84 edge's box holds its whole great elliptic arc, bulge included,
/// and may pass 180 across the seam.
pub struct PackedEdges {
    pub edges: Vec<(crate::Pos, crate::Pos)>,
    pub(crate) tree: PackedBoxes,
    frame: crate::CoordinateFrame,
    /// Whether some WGS84 edge box passes 180: it holds the longitudes just
    /// west of the seam only one turn east of them.
    past_seam: bool,
}
impl PackedEdges {
    pub(crate) fn new(
        edges: Vec<(crate::Pos, crate::Pos)>,
        frame: &crate::CoordinateFrame,
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        work.allocate(edges.len().saturating_mul(64))?;
        let boxes: Vec<_> = edges
            .iter()
            .map(|(p, q)| crate::arcs::edge_bounds(frame, *p, *q))
            .collect();
        let tree = PackedBoxes::new(&boxes, work)?;
        let past_seam =
            frame.is_geographic() && boxes.iter().any(|b| b[2] > 180.0);
        Ok(Self {
            edges,
            tree,
            frame: frame.clone(),
            past_seam,
        })
    }

    /// Edges whose boxes meet a box, east past 180 included, on either
    /// side.
    pub(crate) fn in_box(
        &self,
        bbox: [f64; 4],
        work: &mut GeometryWork,
    ) -> Result<Vec<(crate::Pos, crate::Pos)>, GeometryRefusal> {
        let geographic = self.frame.is_geographic();
        let mut queries = crate::arcs::turns(geographic, bbox);
        // The query's own images cover a query that passes the seam; an
        // edge box that passes 180 meets a query west of the seam only at
        // the query's image one turn east.
        let east = [bbox[0] + 360.0, bbox[1], bbox[2] + 360.0, bbox[3]];
        if self.past_seam && bbox[2] - bbox[0] < 360.0 && !queries.contains(&east) {
            queries.push(east);
        }
        let mut found = Vec::new();
        for query in queries {
            let mut count = 0;
            self.tree.search(
                &query,
                &mut |_| {
                    count += 1;
                    false
                },
                work,
            )?;
            work.allocate(count * 8)?;
            found.reserve(count);
            self.tree.search(
                &query,
                &mut |i| {
                    found.push(i);
                    false
                },
                work,
            )?;
        }
        found.sort_unstable();
        found.dedup();
        work.allocate(found.len() * 32)?;
        Ok(found.into_iter().map(|i| self.edges[i]).collect())
    }
}

#[cfg(test)]
mod pair_tests {
    use super::*;
    use crate::boxes_meet;

    #[test]
    fn equal_width_trees_refine_left_first_and_keep_each_leaf_on_its_side() -> anyhow::Result<()> {
        let mut work = GeometryWork::default();
        let bbox = [0., 0., 1., 1.];
        let left = PackedBoxes::new(&[bbox; 2], &mut work)?;
        let right = PackedBoxes::new(&[bbox; 3], &mut work)?;
        let mut visited = Vec::new();
        left.closest_pairs(
            &right,
            1.0,
            |_, _| 0.0,
            |i, j, best, _| {
                visited.push((i, j));
                Ok(best)
            },
            &mut work,
        )?;
        assert_eq!(visited, [(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (1, 2)]);
        Ok(())
    }

    #[test]
    fn unordered_pairs_equal_exhaustive_closed_box_overlap() -> anyhow::Result<()> {
        let mut state = 17_u64;
        let mut next = || {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state >> 32) as u32
        };
        let mut boxes = vec![
            [0., 0., 0., 0.],
            [0., 0., 0., 0.],
            [0., 0., 1., 1.],
            [1., 1., 2., 2.],
        ];
        for _ in 0..257 {
            let x = (next() % 64) as f64 / 8.;
            let y = (next() % 64) as f64 / 8.;
            boxes.push([
                x,
                y,
                x + (next() % 8) as f64 / 4.,
                y + (next() % 8) as f64 / 4.,
            ]);
        }
        let mut work = GeometryWork::default();
        let tree = PackedBoxes::new(&boxes, &mut work)?;
        let mut actual = Vec::new();
        assert!(!tree.pairs(
            &mut |_, _| true,
            &mut |i, j, _| {
                actual.push((i, j));
                Ok(false)
            },
            &mut work
        )?);
        actual.sort();
        let mut expected = Vec::new();
        for i in 0..boxes.len() {
            for j in i + 1..boxes.len() {
                if boxes_meet(&boxes[i], &boxes[j]) {
                    expected.push((i, j));
                }
            }
        }
        assert_eq!(
            actual, expected,
            "No duplicate or missing pair, including closed boundary and degenerate boxes"
        );
        Ok(())
    }

    #[test]
    fn a_search_for_pairs_is_charged_to_what_the_work_has_left() {
        let limit = crate::TierBound::WorkSteps.limit() as usize;
        let mut work = GeometryWork::default();
        let tree = PackedBoxes::new(&[[0., 0., 1., 1.]; 3], &mut work).expect("a tree");
        work.charge(work.remaining_steps() - 1).expect("one step is left");
        let error = tree.pairs(&mut |_, _| true, &mut |_, _, _| Ok(false), &mut work).expect_err("the work is spent");
        assert_eq!(error.bound.map(|bound| (bound.kind, bound.limit as usize)), Some((crate::TierBound::WorkSteps, limit)));
    }
}
