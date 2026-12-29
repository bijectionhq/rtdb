//! Immutable prepared geometry: exact topology decides membership; packed
//! bounds select candidates for metric refinement and conservative covers.
use std::ops::Deref;

use super::answers::{self, beyond, Beyond};
use crate::{
    arcs,
    cells::{
        self,
        Cell,
        CellRelation,
        CellTarget,
    },
    geodesy::SEMI_MINOR_AXIS_METRES,
    spatial_tree::{
        PackedBoxes,
        PackedEdges,
    },
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Pos,
    Rel,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prepared_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prepared_w35_step;
use prepared_step::DistanceRoute;
use prepared_w35_step::ExactRoute;

pub use super::operation::operation_step::Preparation;

pub struct PreparedGeometry {
    geometry: Geometry,
    /// Metric-only edges; prepared topology owns the same edges otherwise.
    index: Option<PackedEdges>,
    topology: Option<crate::topology::relation::PreparedTopology>,
    retained_bytes: usize,
    reference_segments: Option<Vec<(Pos, Pos)>>,
}

impl Deref for PreparedGeometry {
    type Target = Geometry;

    fn deref(&self) -> &Geometry {
        &self.geometry
    }
}

impl PreparedGeometry {
    pub fn new(
        geometry: Geometry,
        preparation: Preparation,
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        Self::try_new(geometry, preparation, work).map_err(|(_, error)| error)
    }

    /// Returns the original geometry if its derived representation cannot be built.
    pub fn try_new(
        geometry: Geometry,
        preparation: Preparation,
        work: &mut GeometryWork,
    ) -> Result<Self, (Geometry, GeometryRefusal)> {
        let before = work.allocated_bytes;
        let (topology, index) = match Self::derive(&geometry, preparation, work) {
            Ok(derived) => derived,
            Err(error) => return Err((geometry, error)),
        };
        let derived = prepared_step::derived_bytes(
            geometry.position_count(), geometry.space.retained_bytes(), std::mem::size_of::<Self>(),
        );
        let retained_bytes = prepared_step::held_bytes(work.allocated_bytes - before, geometry.retained_bytes(), derived);
        Ok(Self {
            geometry,
            index,
            topology,
            retained_bytes,
            reference_segments: None,
        })
    }

    fn derive(
        geometry: &Geometry,
        preparation: Preparation,
        work: &mut GeometryWork,
    ) -> Result<(Option<crate::topology::relation::PreparedTopology>, Option<PackedEdges>), GeometryRefusal> {
        geometry.space.validate_kernel()?;
        let topology = if prepared_step::builds_topology(
            geometry.space.is_ground(), geometry.heights.is_some(), preparation == Preparation::Topology, super::is_area(geometry),
        ) {
            Some(crate::topology::relation::PreparedTopology::new(
                geometry, work,
            )?)
        } else {
            None
        };
        let index = match topology {
            Some(_) => None,
            None => Some(PackedEdges::new(
                super::segments(geometry),
                &geometry.space.frame,
                work,
            )?),
        };
        Ok((topology, index))
    }

    pub fn into_geometry(self) -> Geometry {
        self.geometry
    }

    /// Conservative accounting includes the admitted geometry and topology.
    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    #[allow(clippy::unreachable, reason = "`derive` packs the edges itself where it builds no topology.")]
    fn packed(&self) -> &PackedEdges {
        match (&self.topology, &self.index) {
            (Some(topology), _) => topology.packed(),
            (None, Some(index)) => index,
            (None, None) => unreachable!("prepared geometry has packed edges"),
        }
    }

    fn edges(&self) -> &[(Pos, Pos)] {
        &self.packed().edges
    }

    fn edge_tree(&self) -> &PackedBoxes {
        &self.packed().tree
    }

    pub(crate) fn point(
        &self,
        point: Pos,
        work: &mut GeometryWork,
    ) -> Result<Rel, GeometryRefusal> {
        self.topology
            .as_ref()
            .ok_or_else(|| {
                crate::unsupported_space("Point membership requires explicit ground projection")
            })?
            .relation(point, work)
    }

    /// Conservative latitude interval in degrees for a nonempty geographic topology.
    /// Its prepared bounds include padded arc extrema and any poles enclosed by shells.
    pub fn latitude_band(&self) -> Option<[f64; 2]> {
        self.topology.as_ref()?.latitude_band()
    }

    /// Whether a ground position lies in the geometry or on its boundary.
    pub fn holds(&self, point: Pos, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        Ok(self.point(point, work)? != Rel::Outside)
    }

    /// Whether a direction lies in the geometry or on its boundary.
    pub(crate) fn holds_at(&self, point: &crate::arcs::Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        let topology = self.topology.as_ref()
            .ok_or_else(|| crate::unsupported_space("Point membership requires explicit ground projection"))?;
        Ok(topology.locate(point, work)? != Rel::Outside)
    }

    pub(crate) fn trajectory_intervals(
        &self,
        a: Pos,
        b: Pos,
        work: &mut GeometryWork,
    ) -> Result<Vec<crate::trajectory::Interval>, GeometryRefusal> {
        self.topology
            .as_ref()
            .ok_or_else(|| {
                crate::unsupported_space(
                    "Trajectory membership requires explicit ground projection",
                )
            })?
            .trajectory_intervals(a, b, work)
    }

    /// How a cell stands to this geometry, by exact tests against the
    /// padded cell: an edge or a point of the geometry in it means it meets;
    /// otherwise each area holds the whole cell or none of it, which its
    /// middle settles. A corner would not: it can round across an edge that
    /// passes beside the cell.
    pub fn relate_cell(
        &self,
        cell: &Cell,
        work: &mut GeometryWork,
    ) -> Result<CellRelation, GeometryRefusal> {
        for (p, q) in self.packed().in_box(cell.bounds(), work)? {
            work.charge(8)?;
            if cell.meets_arc(arcs::direction(p), arcs::direction(q), work)? {
                return Ok(CellRelation::Meets);
            }
        }
        if prepared_step::asks_middle(self.topology.is_some(), super::is_area(&self.geometry)) {
            if self.point(arcs::position(cell.middle()), work)? == Rel::Inside {
                return Ok(CellRelation::Inside);
            }
        }
        Ok(CellRelation::Misses)
    }

    /// Whether the geometry can come within `limit` radians of auxiliary
    /// angle of a cell that it misses.
    fn may_reach(
        &self,
        cell: &Cell,
        limit: f64,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        let edges = cell.edge_rounding();
        for (p, q) in self.packed().in_box(widened(cell.bounds(), limit), work)? {
            work.charge(8)?;
            let (a, b) = (arcs::direction(p), arcs::direction(q));
            let arc = arcs::angle(a, b);
            // The bound also holds the angles to the edge's ends, which
            // stand no more than the edge's length above the true angle.
            let rounding = prepared_w35_step::edge_rounding(edges, arcs::nearest_rounding(arc), arc);
            if answers::may_be_within(cell.angle_to_arc(a, b), rounding, limit) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn topology(
        &self,
        other: &Self,
        predicate: super::TopologyPredicate,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        let unsupported =
            || crate::unsupported_space("Topology requires explicit ground projection");
        self.topology.as_ref().ok_or_else(unsupported)?.predicate(
            &self.geometry,
            &other.geometry,
            other.topology.as_ref().ok_or_else(unsupported)?,
            predicate,
            work,
        )
    }

    pub fn prepare_reference_points(&mut self) {
        if let Some(topology) = &mut self.topology {
            self.retained_bytes = prepared_step::added(self.retained_bytes, topology.retain_points(&self.geometry));
        }
    }

    pub fn reference_points_bound(&self) -> usize {
        self.topology.as_ref().map_or(0, |topology| topology.reference_points_bound(&self.geometry))
    }

    pub fn reference_segments_bound(&self) -> usize {
        prepared_step::all_bytes(self.geometry.position_count(), std::mem::size_of::<(Pos, Pos)>())
    }

    /// Retains the reference traversal order for exact distance.
    pub fn prepare_reference_segments(&mut self) {
        if self.reference_segments.is_none() {
            let segments = super::segments(&self.geometry);
            self.retained_bytes = prepared_step::grown(self.retained_bytes, segments.capacity(), std::mem::size_of::<(Pos, Pos)>());
            self.reference_segments = Some(segments);
        }
    }

    pub fn topology_from(
        &self, left: &Geometry, predicate: super::TopologyPredicate, work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        match &self.topology {
            Some(right) => right.evaluate_from(left, &self.geometry, predicate, work),
            None => super::topology(left, &self.geometry, predicate, work),
        }
    }

    pub fn exact_distance_from(&self, left: &Geometry, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
        let right = match prepared_w35_step::exact_route(self.reference_segments.as_deref(), both_points(left, &self.geometry)) {
            ExactRoute::Unretained => return super::distance(left, &self.geometry, work),
            ExactRoute::Points => {
                work.charge(1)?;
                return super::geometry_point_distance(left, &self.geometry);
            }
            ExactRoute::Edges(segments) => segments,
        };
        if self.topology_from(left, super::TopologyPredicate::Intersects, work)? {
            return Ok(0.0);
        }
        super::reference_segment_distance(left, right, work)
    }

    pub fn classify_exact(
        &self, point: Pos, accuracy_m: Option<f64>, work: &mut GeometryWork,
    ) -> Result<super::Classification, GeometryRefusal> {
        super::classified(point, accuracy_m, &self.geometry,
            self.topology.as_ref().map_or(super::Held::Nothing, super::Held::Charged), work)
    }

    pub fn intersects(
        &self,
        other: &Self,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        self.topology(other, super::TopologyPredicate::Intersects, work)
    }

    pub fn covered_by(
        &self,
        other: &Self,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        self.topology(other, super::TopologyPredicate::CoveredBy, work)
    }

    pub fn distance(&self, other: &Self, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
        match prepared_step::distance_route(
            self.space == other.space, both_points(self, other), self.space.is_ground(),
            self.heights.is_some() || other.heights.is_some(),
        ) {
            DistanceRoute::OtherSpace => Err(crate::invalid("Spatial operands require the same coordinate space")),
            DistanceRoute::Points => {
                work.charge(1)?;
                super::geometry_point_distance(self, other)
            }
            DistanceRoute::Unsupported => Err(crate::unsupported_space("Non-point distance requires explicit ground projection")),
            DistanceRoute::Edges => self.edge_distance(other, work),
        }
    }

    /// Whether a path of this geometry starts in the area `other`, or on its boundary. No other geometry is an area.
    fn starts_in(&self, other: &Self, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        if !super::is_area(other) { return Ok(false); }
        for path in super::paths(self) {
            if let Some(point) = path.first()
                && other.point(*point, work)? != Rel::Outside
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    #[allow(clippy::indexing_slicing, reason = "Each tree was packed from the edges it numbers.")]
    fn edge_distance(&self, other: &Self, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
        // Boundary distance covers every connected linear component. Only
        // area containment can make the distance zero without boundary contact.
        // Test one support point per path; boundary crossings are decided during
        // refinement, after the packed trees have excluded irrelevant pairs.
        if self.starts_in(other, work)? || other.starts_in(self, work)? {
            return Ok(0.0);
        }
        let left = self.edges();
        let right = other.edges();
        let (Some(a), Some(b)) = (left.first(), right.first()) else {
            return Err(crate::invalid("Empty geometry has no distance"));
        };
        let best = super::space_point_distance(&self.space, a.0, b.0).unwrap_or(f64::INFINITY);
        let distance = self.edge_tree().closest_pairs(
            other.edge_tree(),
            best,
            |left, right| super::distance_lower_bound(&self.space, left, right),
            |a, b, best, work| {
                super::space_segment_distance(&self.space, left[a], right[b], best, work)
            },
            work,
        )?;
        super::representable(distance)
    }

    pub fn classify(
        &self,
        point: Pos,
        accuracy_m: Option<f64>,
        work: &mut GeometryWork,
    ) -> Result<super::Classification, GeometryRefusal> {
        super::classified(
            point,
            accuracy_m,
            &self.geometry,
            self.topology.as_ref().map_or(super::Held::Nothing, super::Held::Ready),
            work,
        )
    }
}

fn both_points(left: &Geometry, right: &Geometry) -> bool {
    matches!((&left.coords, &right.coords), (crate::Coords::Point(_), crate::Coords::Point(_)))
}

/// A longitude/latitude box widened by an auxiliary angle, for candidate
/// searches only: latitude by the angle with a margin for the step from
/// reduced to geodetic latitude, longitude by the widest the angle spans at
/// the box's poleward edge. That the sine and its inverse are off by less than
/// these margins is a premise on libm.
fn widened(bounds: [f64; 4], angle: f64) -> [f64; 4] {
    let pad = prepared_w35_step::padded(angle.to_degrees());
    let edge = (bounds[1] - pad).abs().max((bounds[3] + pad).abs()).to_radians();
    let sine = libm::sin(angle) / libm::cos(edge);
    // An angle that reaches over the pole has no arc sine.
    let spread = prepared_w35_step::padded(libm::asin(sine).to_degrees());
    answers::widened(bounds, pad, spread)
}

/// The cells within `reach_m` metres of a prepared geometry. A radian of
/// auxiliary angle spans at least b metres, so a cell more than reach / b
/// radians away holds nothing within the reach.
pub struct Near<'a> {
    pub geometry: &'a PreparedGeometry,
    pub reach_m: f64,
}

impl CellTarget for Near<'_> {
    fn relate(&self, cell: &Cell, work: &mut GeometryWork) -> Result<CellRelation, GeometryRefusal> {
        let relation = self.geometry.relate_cell(cell, work)?;
        if relation != CellRelation::Misses {
            return Ok(relation);
        }
        let reach = beyond(self.reach_m, SEMI_MINOR_AXIS_METRES);
        let searched = match reach {
            Beyond::Within(limit) => Some(self.geometry.may_reach(cell, limit, work)?),
            Beyond::Nothing | Beyond::Everywhere => None,
        };
        Ok(if prepared_step::within_reach(matches!(reach, Beyond::Everywhere), searched) { CellRelation::Meets } else { CellRelation::Misses })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::PreparedGeometry;
    use crate::{
        Coords,
        Geometry,
        GeometryDeclaration,
        GeometryRefusal,
        GeometrySpace,
        GeometryWork,
        Kind,
        Size,
    };

    #[test]
    fn prepared_bounds_keep_equatorial_and_polar_intersections() -> Result<(), GeometryRefusal> {
        use super::{Cell, Preparation, arcs, cells};
        use crate::Pos;

        let line = |ends: [Pos; 2], work: &mut GeometryWork| {
            let geometry = Geometry::new(Kind::LineString, Coords::Points(ends.to_vec()), GeometrySpace::wgs84_xy());
            PreparedGeometry::new(geometry, Preparation::Topology, work)
        };
        let tilted = [[0.0, 10.0], [179.999_999_999_999_9, -9.999_999_999_999_9]];
        let [a, b] = tilted.map(arcs::direction);
        // The x components cancel exactly, placing a + b at 90° east.
        let at_ninety = arcs::position([0.0, b[1], a[2] + b[2]])[1];
        for (ends, latitude) in [
            ([[0.0, 0.0], [179.999_999_999_999_9, 0.0]], 0.0_f64),
            ([[0.0, 10.0], [179.999_999_999_999_9, -10.0]], 0.0),
            (tilted, at_ninety),
            ([[0.0, 45.0], [179.999_999, 45.0]], 89.999_999_5),
            ([[0.0, -45.0], [179.999_999, -45.0]], -89.999_999_5),
            ([[0.0, 10.0], [180.0, 20.0]], 90.0),
            ([[0.0, -10.0], [180.0, -20.0]], -90.0),
        ] {
            let work = &mut GeometryWork::default();
            let edge = line(ends, work)?;
            let [south, north] = edge.latitude_band().expect("geographic edge");
            let [a, b] = ends.map(arcs::direction);
            let bounds = arcs::arc_box(true, a, b);
            assert!(bounds[1] <= latitude && latitude <= bounds[3], "{ends:?}");
            assert!(south <= latitude && latitude <= north, "{ends:?}");
            let crossing = line([[90.0, (latitude - 0.01).max(-90.0)], [90.0, (latitude + 0.01).min(90.0)]], work)?;
            assert!(edge.intersects(&crossing, work)? && crossing.intersects(&edge, work)?, "{ends:?}");
            assert_eq!(edge.distance(&crossing, work)?, 0.0, "{ends:?}");
            let nearby = latitude - 0.000_01_f64.copysign(latitude);
            let cell = Cell::new(cells::leaf_of([90.0, nearby]), work)?;
            assert!(edge.may_reach(&cell, 1e-6, work)?, "{ends:?}");
        }
        Ok(())
    }

    #[test]
    fn spatial_arrow_one_sided_preparation_preserves_distance_bits_and_work() {
        use super::Preparation;
        let space = GeometrySpace::wgs84_xy();
        let line = |latitude| Geometry::new(
            Kind::LineString, Coords::Points(vec![[0.0, latitude], [2.0, latitude]]), space.clone(),
        );
        let right = line(2.0);
        let mut prepared = PreparedGeometry::new(right.clone(), Preparation::Topology, &mut GeometryWork::default()).unwrap();
        prepared.prepare_reference_segments();
        for left in [line(0.0), line(2.0), Geometry::new(Kind::Point, Coords::Point([1.0, 1.0]), space)] {
            for steps in [100, 100_000] {
                let mut reference = GeometryWork::with_limits(steps, 8 << 20);
                let mut cached = GeometryWork::with_limits(steps, 8 << 20);
                assert_eq!(
                    crate::predicates::distance(&left, &right, &mut reference).map(f64::to_bits),
                    prepared.exact_distance_from(&left, &mut cached).map(f64::to_bits),
                );
                assert_eq!(cached.usage().steps, reference.usage().steps);
                assert_eq!(cached.usage().peak_allocated_bytes, reference.usage().peak_allocated_bytes);
            }
        }
    }

    /// Two parts of a shape whose distances differ by less than the slack: the nearer one decides.
    #[test]
    fn a_part_that_is_nearer_by_less_than_the_slack_is_measured() -> anyhow::Result<()> {
        use super::Preparation;
        let metres = |metres: f64| metres / crate::predicates::MIN_CURVATURE_RADIUS_METRES.to_radians();
        let space = GeometrySpace::wgs84_xy();
        let origin = Geometry::new(Kind::Point, Coords::Point([0., 0.]), space.clone());
        let shape = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![Some([0., metres(100.0005)]), Some([0., metres(99.9998)])]),
            space,
        );
        let mut work = GeometryWork::default();
        let exact = crate::predicates::distance(&origin, &shape, &mut work)?;
        assert!(exact < 100.0);
        let left = PreparedGeometry::new(origin, Preparation::Metric, &mut work)?;
        let right = PreparedGeometry::new(shape, Preparation::Metric, &mut work)?;
        assert_eq!(left.distance(&right, &mut work)?, exact);
        assert_eq!(right.distance(&left, &mut work)?, exact);
        Ok(())
    }

    #[test]
    fn metric_preparation_preserves_pruning_and_exact_contact() -> anyhow::Result<()> {
        use super::Preparation;
        let space = GeometrySpace::wgs84_xy();
        // The second line leaves the first, so one pair of edges is nearest.
        let line = |latitude: f64, rise: f64| {
            Geometry::new(
                Kind::LineString,
                Coords::Points((0..128).map(|i| [i as f64 / 1000., latitude + rise * i as f64]).collect()),
                space.clone(),
            )
        };
        let mut work = GeometryWork::with_limits(12000, 1 << 20);
        let left = PreparedGeometry::new(line(0., 0.), Preparation::Metric, &mut work)?;
        let right = PreparedGeometry::new(line(0.01, 1e-4), Preparation::Metric, &mut work)?;
        let distance = left.distance(&right, &mut work)?;
        // The nearest places are the first of each line, on one meridian.
        let expected = crate::geodesy::inverse(0.0, 0.0, 0.01, 0.0).s12;
        assert!((distance - expected).abs() <= crate::predicates::distance_slack(expected));
        assert!(work.usage().steps < 12000);
        let geometry = |coordinates| {
            Geometry::new(Kind::LineString, Coords::Points(coordinates), space.clone())
        };
        for (a, b, expected_zero) in [
            (vec![[0., 0.], [1., 1.]], vec![[0., 1.], [1., 0.]], true),
            (
                vec![[0., 0.], [1., 0.]],
                vec![[0., 1e-12], [1., 1e-12]],
                false,
            ),
            (
                vec![[180., -1.], [180., 1.]],
                vec![[-180., -1.], [-180., 1.]],
                true,
            ),
            (
                vec![[0., 90.], [0., 89.]],
                vec![[90., 90.], [90., 89.]],
                true,
            ),
        ] {
            let mut work = GeometryWork::default();
            let left = PreparedGeometry::new(geometry(a), Preparation::Metric, &mut work)?;
            let right = PreparedGeometry::new(geometry(b), Preparation::Metric, &mut work)?;
            assert_eq!(left.distance(&right, &mut work)? == 0., expected_zero);
        }
        Ok(())
    }

    #[test]
    fn point_membership_and_trajectory_refinement_share_exact_topology() -> anyhow::Result<()> {
        let geographic = GeometrySpace::wgs84_xy();
        let mut cartesian = serde_json::to_value(&geographic)?;
        cartesian["segments"] = serde_json::json!("coordinate_linear");
        cartesian["frame"] = json!({"kind":"cartesian","name":"point-membership-plane","unit":{"metres_per_unit":1.0}});
        for space in [geographic, serde_json::from_value(cartesian)?] {
            let area = Geometry::new(
                Kind::Polygon,
                Coords::Lines(vec![vec![[0., 0.], [1., 0.], [1., 1.], [0., 1.], [0., 0.]]]),
                space.clone(),
            );
            let mut preparation = GeometryWork::default();
            let prepared = PreparedGeometry::new(
                area.clone(),
                crate::predicates::prepared::Preparation::Topology,
                &mut preparation,
            )?;
            // WGS84 directions separate longitudes down to about 1e-300 degrees.
            let tiny = if space.frame.is_geographic() {
                1e-300
            } else {
                f64::from_bits(1)
            };
            for x in [-1e-12, -tiny, 0., tiny, 1e-12] {
                let point = [x, 0.5];
                let mut work = GeometryWork::default();
                let expected = if x < 0. { super::super::Classification::Outside } else { super::super::Classification::Inside };
                assert_eq!(prepared.classify(point, Some(0.), &mut work)?, expected);
                assert_eq!(
                    super::super::classify(point, Some(0.), &area, &mut work)?,
                    expected
                );
                let geometry = Geometry::new(Kind::Point, Coords::Point(point), space.clone());
                assert_eq!(
                    super::super::intersects(&geometry, &area, &mut work)?,
                    x >= 0.
                );
                for (start, end) in [(point, point), ([x, 0.25], [x, 0.75])] {
                    let intervals = crate::trajectory::intervals(&prepared, start, end, &mut work)?;
                    assert_eq!(intervals.is_empty(), x < 0.);
                    if x >= 0. {
                        assert_eq!((intervals[0].from, intervals[0].to), (0., 1.));
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn prepared_topology_matches_reference_for_holes_parts_and_boundaries(
    ) -> Result<(), GeometryRefusal> {
        let fixtures = [
            json!({"type":"Point","coordinates":[0,0]}),
            json!({"type":"Point","coordinates":[1,0]}),
            json!({"type":"MultiPoint","coordinates":[[0,0],[2,2]]}),
            json!({"type":"LineString","coordinates":[[-4,0],[4,0]]}),
            json!({"type":"LineString","coordinates":[[-0.5,0],[0.5,0]]}),
            json!({"type":"MultiLineString","coordinates":[[[-3,-3],[-3,3]],[[3,-3],[3,3]]]}),
            json!({"type":"Polygon","coordinates":[[[-4,-4],[4,-4],[4,4],[-4,4],[-4,-4]]]}),
            json!({"type":"Polygon","coordinates":[
                [[-3,-3],[3,-3],[3,3],[-3,3],[-3,-3]],
                [[-1,-1],[-1,1],[1,1],[1,-1],[-1,-1]]
            ]}),
            json!({"type":"MultiPolygon","coordinates":[
                [[[-5,-5],[-4,-5],[-4,-4],[-5,-4],[-5,-5]]],
                [[[4,4],[5,4],[5,5],[4,5],[4,4]]]
            ]}),
            json!({"type":"MultiLineString","coordinates":[[[170,0],[180,0]],[[-180,0],[-170,0]]]}),
        ];
        let mut geometries = Vec::new();
        let mut prepared = Vec::new();
        for fixture in fixtures {
            let geometry = crate::admit_value(
                &crate::Gv::from(&fixture),
                &GeometryDeclaration {
                    space: GeometrySpace::wgs84_xy(),
                    size: Size::Standard,
                },
            )?;
            prepared.push(PreparedGeometry::new(
                geometry.clone(),
                crate::predicates::prepared::Preparation::Topology,
                &mut GeometryWork::default(),
            )?);
            geometries.push(geometry);
        }
        for (i, left) in geometries.iter().enumerate() {
            for (j, right) in geometries.iter().enumerate() {
                assert_eq!(
                    prepared[i].intersects(&prepared[j], &mut GeometryWork::default())?,
                    crate::predicates::intersects(left, right, &mut GeometryWork::default())?,
                    "intersects {i}, {j}"
                );
                assert_eq!(
                    prepared[i].covered_by(&prepared[j], &mut GeometryWork::default())?,
                    crate::predicates::covered_by(left, right, &mut GeometryWork::default())?,
                    "covered by {i}, {j}"
                );
            }
            for point in [[0.0, 0.0], [1.0, 0.0], [3.0, 0.0], [10.0, 10.0]] {
                for accuracy in [None, Some(0.0), Some(100.0)] {
                    assert_eq!(
                        prepared[i].classify(point, accuracy, &mut GeometryWork::default()),
                        crate::predicates::classify(
                            point,
                            accuracy,
                            left,
                            &mut GeometryWork::default()
                        ),
                        "classify {i}, {point:?}, {accuracy:?}"
                    );
                }
            }
        }
        for (left, right) in [(0, 1), (0, 7), (4, 7)] {
            let expected = crate::predicates::distance(
                &geometries[left],
                &geometries[right],
                &mut GeometryWork::default(),
            );
            let actual = prepared[left].distance(&prepared[right], &mut GeometryWork::default());
            match (actual, expected) {
                (Ok(actual), Ok(expected)) => assert!(
                    (actual - expected).abs() <= crate::predicates::distance_slack(expected)
                ),
                (Err(actual), Err(expected)) => assert_eq!(actual, expected),
                (actual, expected) => {
                    panic!("distance {left}, {right}: {actual:?} differs from {expected:?}")
                },
            }
        }
        Ok(())
    }

    /// A ring round the pole has edges out and back along 180 that bound nothing. Neither way takes them for a boundary.
    #[test]
    fn a_cut_along_the_antimeridian_is_no_boundary_prepared_or_not() -> Result<(), GeometryRefusal> {
        use super::super::Classification::{Inside, Outside, Uncertain};
        let ring = vec![
            [180., 60.], [180., 90.], [-180., 90.], [-180., 60.], [-90., 60.], [0., 60.], [90., 60.], [180., 60.],
        ];
        let cap = Geometry::new(Kind::Polygon, Coords::Lines(vec![ring]), GeometrySpace::wgs84_xy());
        let mut prepared = PreparedGeometry::new(cap.clone(), super::Preparation::Topology, &mut GeometryWork::default())?;
        prepared.prepare_reference_segments();
        for (point, expected) in [
            ([180., 80.], Inside), ([-180., 80.], Inside), ([179.999, 85.], Inside), ([0., 90.], Inside),
            ([90., 60.], Uncertain), ([180., 60.], Uncertain), ([45., 10.], Outside),
        ] {
            let work = || GeometryWork::default();
            assert_eq!(crate::predicates::classify(point, Some(100.), &cap, &mut work())?, expected, "{point:?}");
            assert_eq!(prepared.classify(point, Some(100.), &mut work())?, expected, "{point:?}");
            assert_eq!(prepared.classify_exact(point, Some(100.), &mut work())?, expected, "{point:?}");
        }
        Ok(())
    }

    #[test]
    fn prepared_disjoint_large_polygons_fit_the_native_work_budget() -> Result<(), GeometryRefusal>
    {
        let polygon = |center: f64| {
            let mut ring: Vec<_> = (0..2048)
                .map(|i| {
                    let angle = i as f64 * std::f64::consts::TAU / 2048.0;
                    [center + libm::cos(angle), libm::sin(angle)]
                })
                .collect();
            ring.push(ring[0]);
            Geometry::new(
                Kind::Polygon,
                Coords::Lines(vec![ring]),
                crate::GeometrySpace::wgs84_xy(),
            )
        };
        let (left, right) = (polygon(0.0), polygon(10.0));
        assert!(!crate::predicates::intersects(
            &left,
            &right,
            &mut GeometryWork::default()
        )?);
        let mut work = GeometryWork::default();
        let left = PreparedGeometry::new(
            left,
            crate::predicates::prepared::Preparation::Topology,
            &mut work,
        )?;
        let right = PreparedGeometry::new(
            right,
            crate::predicates::prepared::Preparation::Topology,
            &mut work,
        )?;
        assert!(!left.intersects(&right, &mut work)?);
        Ok(())
    }
}
