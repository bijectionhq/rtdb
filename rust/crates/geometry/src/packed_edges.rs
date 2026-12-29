use crate::{GeometryRefusal, GeometryWork, spatial_tree::{PackedBoxes, tree_step}};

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
        work.allocate(tree_step::edge_box_bytes(edges.len()))?;
        let boxes: Vec<_> = edges
            .iter()
            .map(|(p, q)| crate::arcs::edge_bounds(frame, *p, *q))
            .collect();
        let tree = PackedBoxes::new(&boxes, work)?;
        let past_seam = crate::boxes::edges_past_seam(frame.is_geographic(), &boxes);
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
        let queries = crate::boxes::turns_beyond(geographic, self.past_seam, bbox);
        let mut found = Vec::new();
        for query in queries {
            let mut count = 0;
            self.tree.search(
                &query,
                &mut |_| {
                    count = tree_step::plus(count, 1);
                    false
                },
                work,
            )?;
            work.allocate(tree_step::candidate_index_bytes(count))?;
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
        work.allocate(tree_step::edge_result_bytes(found.len()))?;
        Ok(found.into_iter().map(|i| self.edges[i]).collect())
    }
}
