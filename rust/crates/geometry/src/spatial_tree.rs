//! A packed STR tree for bounded geometry admission and query refinement.
use crate::{
    predicates::places::may_be_nearer,
    GeometryRefusal,
    GeometryWork,
};
mod nodes;
use nodes::{Arranges, Node, Nodes, Visits, VisitsPairs, packed};

pub struct PackedBoxes {
    nodes: Nodes,
    root: Option<usize>,
}

/// Sorts the nodes of a level by the middles of their boxes, and charges for it.
struct ByMiddles<'a>(&'a mut GeometryWork);

impl Arranges<GeometryRefusal> for ByMiddles<'_> {
    fn tile(&self, length: usize) -> usize {
        (((length as f64 / 16.0).ceil().sqrt().ceil() as usize) * 16).max(16)
    }

    fn arrange(&mut self, nodes: &Nodes, ids: &mut Vec<usize>, from: usize, to: usize, across: bool) -> Result<(), GeometryRefusal> {
        let part = &mut ids[from..to];
        self.0.charge(part.len() * (part.len().max(2).ilog2() as usize + 1))?;
        let side = if across { 0 } else { 1 };
        let middle = |id: usize| nodes.bbox(id)[side] + nodes.bbox(id)[side + 2];
        part.sort_by(|&a, &b| middle(a).total_cmp(&middle(b)));
        Ok(())
    }
}

/// A search that the callers of the tree steer by node and by item.
struct Search<'a> {
    allow: &'a mut dyn FnMut(usize) -> bool,
    visit: &'a mut dyn FnMut(usize) -> bool,
    work: &'a mut GeometryWork,
}

impl Visits<GeometryRefusal> for Search<'_> {
    fn enter(&mut self, id: usize) -> Result<bool, GeometryRefusal> {
        self.work.charge(1)?;
        Ok((self.allow)(id))
    }

    fn visit(&mut self, item: usize) -> Result<bool, GeometryRefusal> { Ok((self.visit)(item)) }
}

struct Pairs<'a> {
    allow: &'a mut dyn FnMut(usize, usize) -> bool,
    visit: &'a mut dyn FnMut(usize, usize, &mut GeometryWork) -> Result<bool, GeometryRefusal>,
    work: &'a mut GeometryWork,
}

impl VisitsPairs<GeometryRefusal> for Pairs<'_> {
    fn charge(&mut self) -> Result<(), GeometryRefusal> { self.work.charge(1) }

    fn allow(&mut self, left: usize, right: usize) -> bool { (self.allow)(left, right) }

    fn visit(&mut self, a: usize, b: usize) -> Result<bool, GeometryRefusal> { (self.visit)(a, b, self.work) }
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
        let (nodes, root) = packed(boxes, node_count, &mut ByMiddles(work))?;
        Ok(Self { nodes, root })
    }

    /// Best-first refinement of leaf pairs under a caller-supplied conservative
    /// distance bound. Only the frontier is retained, never a pair matrix. No
    /// pair is passed over that can be nearer than the answer, by however little.
    pub fn closest_pairs<F>(
        &self,
        other: &Self,
        mut best: f64,
        lower_bound: impl Fn([f64; 4], [f64; 4]) -> f64,
        mut refine: F,
        work: &mut GeometryWork,
    ) -> Result<f64, GeometryRefusal>
    where
        F: FnMut(usize, usize, f64, &mut GeometryWork) -> Result<f64, GeometryRefusal>,
    {
        use std::{
            cmp::Ordering,
            collections::BinaryHeap,
        };
        struct Candidate {
            lower: f64,
            left: usize,
            right: usize,
        }
        impl PartialEq for Candidate {
            fn eq(&self, other: &Self) -> bool {
                self.cmp(other) == Ordering::Equal
            }
        }
        impl Eq for Candidate {}
        impl PartialOrd for Candidate {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }
        impl Ord for Candidate {
            fn cmp(&self, other: &Self) -> Ordering {
                other
                    .lower
                    .total_cmp(&self.lower)
                    .then_with(|| other.left.cmp(&self.left))
                    .then_with(|| other.right.cmp(&self.right))
            }
        }
        let (Some(left), Some(right)) = (self.root, other.root) else {
            return Ok(best);
        };
        work.scoped(|work| {
            let mut pending = BinaryHeap::new();
            let enqueue = |left: usize,
                           right: usize,
                           best: f64,
                           pending: &mut BinaryHeap<Candidate>,
                           work: &mut GeometryWork|
             -> Result<(), GeometryRefusal> {
                work.charge(1)?;
                let lower = lower_bound(*self.nodes.bbox(left), *other.nodes.bbox(right));
                if may_be_nearer(lower, best) {
                    work.allocate(64)?;
                    pending.push(Candidate { lower, left, right });
                }
                Ok(())
            };
            enqueue(left, right, best, &mut pending, work)?;
            let mut opened = Vec::new();
            while let Some(Candidate { lower, left, right }) = pending.pop() {
                work.release(64);
                work.charge(1)?;
                if !may_be_nearer(lower, best) {
                    break;
                }
                if let (Some(left), Some(right)) = (self.nodes.item_of(left), other.nodes.item_of(right)) {
                    best = refine(left, right, best, work)?;
                } else {
                    self.nodes.split(left, &other.nodes, right, &mut opened);
                    while let Some((left, right)) = opened.pop() {
                        enqueue(left, right, best, &mut pending, work)?;
                    }
                }
            }
            Ok(best)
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
        self.nodes.paired(root, &mut Pairs { allow: allow_nodes, visit, work })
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
        self.nodes.searched(root, bbox, &mut Search { allow: allow_node, visit, work })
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
}
