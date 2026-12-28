//! Interior/boundary relations on exact arrangements of arcs. Samples are
//! exact directions inside proven cells, never rounded midpoints.
use num_traits::{
    Signed,
    Zero,
};

pub use super::matrix::Predicate;
use super::{
    matrix::{apart_cells, beside_points, boundary_of, evaluate_matrix, note, note_outside, place, point_cells, symbol, turned_matrix, way, Walk, Way},
    regions::{merged, rising},
    relation_step::{self, CutEndpointKind, FullCellsMode, GeomKindTag},
    sectors::{Basis, ExactOps, Flat, Keeps, headings},
    *,
};
use crate::{
    arcs::Exact,
    boxes::{joined, meet_round, up_to_the_pole},
    spatial_tree::PackedEdges,
};

/// Prepared exact arrangement shared by predicates, classification and
/// trajectory membership. Admitted binary64 edges stay raw in one packed
/// tree for metric refinement and in one tree of arc boxes for topology;
/// only the candidates an operation meets are refined exactly.
pub(crate) struct PreparedTopology {
    frame: CoordinateFrame,
    index: PackedEdges,
    shape: Shape,
    dimension: i8,
    bounds: [f64; 4],
    preparation: TopologyCost,
    points: Option<std::collections::BTreeSet<[u64; 3]>>,
}

struct TopologyCost {
    steps: usize,
    bytes: usize,
    peak: usize,
}

impl TopologyCost {
    fn replay(&self, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        if !relation_step::topology_cost_can_replay(
            work.observer.is_some(),
            self.steps,
            work.remaining_steps(),
            self.peak,
            work.allocation_limit,
            work.allocated_bytes,
        ) {
            return Ok(false);
        }
        work.charge(self.steps)?;
        work.allocate(self.peak)?;
        work.release(relation_step::topology_cost_release_bytes(self.peak, self.bytes));
        Ok(true)
    }
}

fn line_is_extended(geometry: &Geometry) -> bool {
    // Positions naming one direction (a pole's longitudes, or ±180) are one point.
    let mut first = None::<Vector>;
    let mut extended = false;
    geometry.for_each(|p| {
        let v = arcs::embed(&geometry.space.frame, *p);
        if let Some(at) = first {
            extended |= v != at;
        } else {
            first = Some(v);
        }
    });
    extended
}

#[allow(clippy::unreachable, reason = "A geometry of this kind holds `Coords::Collection`, which has its own arm.")]
fn dim(geometry: &Geometry) -> i8 {
    if geometry.is_empty() {
        return relation_step::geometry_kind_dim(true, GeomKindTag::Point, false);
    }
    match &geometry.coords {
        Coords::Collection(members) => members.iter().map(dim).max().unwrap_or(-1),
        _ => match geometry.kind {
            Kind::Point | Kind::MultiPoint => relation_step::geometry_kind_dim(false, GeomKindTag::Point, false),
            Kind::LineString | Kind::MultiLineString => {
                relation_step::geometry_kind_dim(false, GeomKindTag::Line, line_is_extended(geometry))
            },
            Kind::Polygon | Kind::MultiPolygon => relation_step::geometry_kind_dim(false, GeomKindTag::Polygon, false),
            Kind::GeometryCollection => unreachable!("collection coordinates"),
        },
    }
}

fn dot(a: &Exact, b: &Exact) -> Rational {
    &a[0] * &b[0] + &a[1] * &b[1] + &a[2] * &b[2]
}

fn cross(a: &Exact, b: &Exact) -> Exact {
    [
        &a[1] * &b[2] - &a[2] * &b[1],
        &a[2] * &b[0] - &a[0] * &b[2],
        &a[0] * &b[1] - &a[1] * &b[0],
    ]
}

fn refs<'a>(vectors: &[&'a Exact]) -> Vec<&'a Rational> {
    vectors.iter().flat_map(|v| v.iter()).collect()
}

/// The exact arithmetic operations on rational numbers.
fn rational_ops() -> ExactOps<
    impl Fn(&Rational, &Rational) -> Rational,
    impl Fn(&Rational, &Rational) -> Rational,
    impl Fn(&Rational, &Rational) -> Rational,
    impl Fn(&Rational, &Rational) -> Rational,
    impl Fn(&Rational) -> Rational,
    impl Fn(&Rational) -> Rational,
    impl Fn(&Rational) -> i8,
> {
    ExactOps {
        plus: |a: &Rational, b: &Rational| a + b,
        minus: |a: &Rational, b: &Rational| a - b,
        times: |a: &Rational, b: &Rational| a * b,
        over: |a: &Rational, b: &Rational| a / b,
        opposite: |a: &Rational| -a,
        copied: |a: &Rational| a.clone(),
        sign: |a: &Rational| i8::from(a.is_positive()) - i8::from(a.is_negative()),
    }
}

impl Keeps<Rational, GeometryRefusal> for GeometryWork {
    fn account(&mut self, a: &Flat<Rational>, b: &Flat<Rational>) -> Result<(), GeometryRefusal> {
        crate::exact::arithmetic(self, &[&a.x, &a.y, &b.x, &b.y], || ())
    }
}

impl PreparedTopology {
    /// The raw edges and their packed tree, shared with metric preparation.
    pub(crate) fn packed(&self) -> &PackedEdges {
        &self.index
    }

    pub(crate) fn latitude_band(&self) -> Option<[f64; 2]> {
        let [_, south, _, north] = self.bounds;
        (self.geographic() && south <= north).then_some([south, north])
    }

    pub(crate) fn new(
        geometry: &Geometry,
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        let initial_bytes = work.allocated_bytes;
        let initial_steps = work.steps;
        let previous_peak = std::mem::replace(&mut work.peak_allocated_bytes, initial_bytes);
        let result = Self::build_prepared(geometry, work, initial_steps, initial_bytes);
        work.peak_allocated_bytes = work.peak_allocated_bytes.max(previous_peak);
        result
    }

    fn build_prepared(
        geometry: &Geometry,
        work: &mut GeometryWork,
        initial_steps: usize,
        initial_bytes: usize,
    ) -> Result<Self, GeometryRefusal> {
        geometry.space.validate_kernel()?;
        if !relation_step::ground_topology_admitted(geometry.space.is_ground(), geometry.heights.is_some()) {
            return Err(crate::unsupported_space(
                "Topology requires explicit ground projection",
            ));
        }
        work.charge(geometry.position_count())?;
        let frame = geometry.space.frame.clone();
        let shape = Shape::new(&frame, &[geometry], Parts { areas: true, lines: true, points: true }, work)?;
        let bounds = compute_shape_bounds(&shape);
        let index = PackedEdges::new(shape.edges.iter().map(|edge| edge.raw).collect(), &frame, work)?;
        Ok(Self {
            frame,
            index,
            dimension: dim(geometry),
            bounds,
            shape,
            points: None,
            preparation: TopologyCost {
                steps: work.steps - initial_steps,
                bytes: work.allocated_bytes - initial_bytes,
                peak: work.peak_allocated_bytes - initial_bytes,
            },
        })
    }

    pub(crate) fn retain_points(&mut self, geometry: &Geometry) -> usize {
        if !relation_step::should_retain_points(self.dimension, self.points.is_some()) { return 0; }
        let bytes = self.reference_points_bound(geometry);
        self.points = Some(build_point_set(geometry));
        bytes
    }

    pub(crate) fn reference_points_bound(&self, geometry: &Geometry) -> usize {
        if !relation_step::should_retain_points(self.dimension, self.points.is_some()) { return 0; }
        relation_step::point_set_allocation_bytes(geometry.position_count())
    }

    fn geographic(&self) -> bool {
        self.shape.geographic
    }

    fn vertex(&self, p: Pos) -> Point {
        Point::vertex(arcs::embed(&self.frame, p))
    }

    pub(crate) fn relation(
        &self,
        raw: Pos,
        work: &mut GeometryWork,
    ) -> Result<Rel, GeometryRefusal> {
        self.locate(&self.vertex(raw), work)
    }

    pub(crate) fn predicate(
        &self,
        a: &Geometry,
        b: &Geometry,
        other: &Self,
        predicate: Predicate,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        work.scoped(|work| evaluate_topologies(a, b, predicate, self, other, work))
    }

    pub(crate) fn evaluate_from(
        &self, left: &Geometry, right: &Geometry, predicate: Predicate, work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        validate_pair(left, right)?;
        if left.is_empty() || right.is_empty() {
            return Ok(predicate.apart(left.is_empty(), right.is_empty()));
        }
        work.scoped(|work| {
            let left_topology = Self::new(left, work)?;
            if self.preparation.replay(work)? {
                evaluate_topologies(left, right, predicate, &left_topology, self, work)
            } else {
                let right_topology = Self::new(right, work)?;
                evaluate_topologies(left, right, predicate, &left_topology, &right_topology, work)
            }
        })
    }

    pub(crate) fn replay_relation(
        &self, geometry: &Geometry, point: Pos, work: &mut GeometryWork,
    ) -> Result<Rel, GeometryRefusal> {
        if self.preparation.replay(work)? {
            self.relation(point, work)
        } else {
            Self::new(geometry, work)?.relation(point, work)
        }
    }

    /// Where a point lies. Candidate edges and samples are released once it is known.
    pub(crate) fn locate(&self, p: &Point, work: &mut GeometryWork) -> Result<Rel, GeometryRefusal> {
        work.scoped(|work| self.location(p, work))
    }

    fn location(&self, p: &Point, work: &mut GeometryWork) -> Result<Rel, GeometryRefusal> {
        let area = self.shape.area_relation(p, work)?;
        // One polygon leaves something out beside every point of its boundary. Only several can cover a point on all sides.
        let beside =
            matches!(area, Rel::Boundary) && (self.shape.polygons.len() == 1 || self.leaves_out_beside(p, work)?);
        // Dissolved linework uses the mod-2 boundary rule. Duplicate segments do not change the union or cancel an exposed
        // endpoint.
        let directions = if matches!(area, Rel::Outside) { self.rays(p, false, work)?.len() } else { 0 };
        let is_point = matches!(area, Rel::Outside) && directions == 0 && self.has_point(p, work)?;
        Ok(place(area, beside, directions, is_point))
    }

    /// Whether a point on the boundary of an area has points outside all areas beside it. Boundaries that are covered on every
    /// side are interior to the union, so every angular sector is examined.
    fn leaves_out_beside(&self, p: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        let rays = self.rays(p, true, work)?;
        for heading in self.sectors(p, rays, work)? {
            let sample = probe(p, &heading, &[self], work)?;
            if self.shape.area_relation(&sample, work)? == Rel::Outside {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn has_point(&self, p: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        for id in self.shape.candidates(&self.shape.point_box(p), work)? {
            work.charge(1)?;
            let edge = &self.shape.edges[id];
            if edge.role == Role::Point && arcs::coincide(&Point::vertex(edge.start), p, work)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The distinct headings leaving p along the area (or line) edges
    /// through it.
    fn rays(
        &self,
        p: &Point,
        area: bool,
        work: &mut GeometryWork,
    ) -> Result<Vec<Exact>, GeometryRefusal> {
        let mut result: Vec<Exact> = vec![];
        for id in self.shape.candidates(&self.shape.point_box(p), work)? {
            self.collect_edge_rays(&self.shape.edges[id], p, area, &mut result, work)?;
        }
        Ok(result)
    }

    fn collect_edge_rays(
        &self,
        edge: &Edge,
        p: &Point,
        area: bool,
        result: &mut Vec<Exact>,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        let wanted = relation_step::edge_matches_ray_mode(
            matches!(edge.role, Role::Area(_)),
            matches!(edge.role, Role::Line),
            area,
        );
        if !wanted {
            return Ok(());
        }
        let (a, b) = edge.points();
        if !arcs::contains(p, &a, &b, work)? {
            return Ok(());
        }
        for endpoint in [&a, &b] {
            if !arcs::coincide(endpoint, p, work)? {
                let heading = arcs::heading(self.geographic(), p, endpoint, work)?;
                push_distinct_heading(result, heading, work)?;
            }
        }
        Ok(())
    }

    /// One heading inside each angular sector the rays cut around p. The rays
    /// are tangents at p, and no two go one way, as `rays` gives them.
    fn sectors(
        &self,
        p: &Point,
        rays: Vec<Exact>,
        work: &mut GeometryWork,
    ) -> Result<Vec<Exact>, GeometryRefusal> {
        let Some(first) = rays.first().cloned() else {
            return Ok(vec![]);
        };
        let p = p.value(work)?;
        let quarter = crate::exact::arithmetic(work, &refs(&[&p, &first]), || {
            if self.geographic() {
                cross(&p, &first)
            } else {
                [-first[1].clone(), first[0].clone(), Rational::zero()]
            }
        })?;
        let by = rational_ops();
        let basis = crate::exact::arithmetic(work, &refs(&[&first, &quarter]), || {
            Basis::new(first.clone(), quarter.clone(), &by)
        })?;
        let flat = flatten_rays(&rays, &first, &quarter, &basis, &by, work)?;
        work.charge(sector_charge_steps(&flat))?;
        let inside = headings(flat, &by, work)?;
        raise_sector_headings(&inside, &first, &quarter, &basis, &by, work)
    }

    /// Maximal closed parameter intervals of the arc from a to b inside or on
    /// the topology. Fractions are angles on the auxiliary sphere, or exact
    /// planar fractions rounded once.
    pub(crate) fn trajectory_intervals(
        &self,
        a: Pos,
        b: Pos,
        work: &mut GeometryWork,
    ) -> Result<Vec<crate::trajectory::Interval>, GeometryRefusal> {
        let (start, end) = (arcs::embed(&self.frame, a), arcs::embed(&self.frame, b));
        let step = Edge { raw: (a, b), start, end, role: Role::Line };
        let (from, to) = step.points();
        if arcs::coincide(&from, &to, work)? {
            return self.coinciding_interval(&from, a, b, work);
        }
        if arcs::antipodal_vertices(start, end, work)? {
            return Err(crate::invalid("A trajectory step between antipodal positions fixes no arc"));
        }
        let result = work.scoped(|work| {
            work.allocate(256)?;
            let candidates = self.shape.candidates(&self.shape.arc_box(&from, &to), work)?;
            let cuts = cuts(&step, candidates.iter().map(|id| &self.shape.edges[*id]), work)?;
            let fractions = self.cut_fractions(&from, &to, &cuts, work)?;
            let mut ranges = self.collect_interval_ranges(&cuts, work)?;
            ranges.sort();
            let merged = merged(&ranges);
            if !rising(&fractions, &merged) {
                return Err(crate::GeometryRefusal {
                    code: crate::GeometryRefusalCode::SpatialPrecisionLoss,
                    message: "Trajectory intervals cannot preserve their distinct boundaries in binary64 \
                              fractions; shorten the supporting observation interval"
                        .to_owned(),
                    bound: None,
                });
            }
            self.materialize_intervals(a, b, &cuts, &fractions, merged, work)
        })?;
        work.allocate(result.len().saturating_mul(std::mem::size_of::<crate::trajectory::Interval>()))?;
        Ok(result)
    }

    fn coinciding_interval(
        &self,
        from: &Point,
        a: Pos,
        b: Pos,
        work: &mut GeometryWork,
    ) -> Result<Vec<crate::trajectory::Interval>, GeometryRefusal> {
        Ok(if self.locate(from, work)? != Rel::Outside {
            vec![crate::trajectory::Interval { from: 0.0, to: 1.0, start: a, end: b }]
        } else {
            vec![]
        })
    }

    fn cut_fractions(
        &self,
        from: &Point,
        to: &Point,
        cuts: &[(Point, Option<Pos>)],
        work: &mut GeometryWork,
    ) -> Result<Vec<f64>, GeometryRefusal> {
        let mut fractions = Vec::with_capacity(cuts.len());
        for (point, _) in cuts {
            fractions.push(arcs::fraction(self.geographic(), from, to, point, work)?);
        }
        Ok(fractions)
    }

    fn collect_interval_ranges(
        &self,
        cuts: &[(Point, Option<Pos>)],
        work: &mut GeometryWork,
    ) -> Result<Vec<(usize, usize)>, GeometryRefusal> {
        let mut ranges = Vec::new();
        for index in 0..cuts.len() {
            if self.locate(&cuts[index].0, work)? != Rel::Outside {
                ranges.push((index, index));
            }
            if index + 1 < cuts.len() {
                let middle = arcs::between(&cuts[index].0, &cuts[index + 1].0, work)?;
                if self.locate(&middle, work)? != Rel::Outside {
                    ranges.push((index, index + 1));
                }
            }
        }
        Ok(ranges)
    }

    fn materialize_intervals(
        &self,
        a: Pos,
        b: Pos,
        cuts: &[(Point, Option<Pos>)],
        fractions: &[f64],
        merged: Vec<(usize, usize)>,
        work: &mut GeometryWork,
    ) -> Result<Vec<crate::trajectory::Interval>, GeometryRefusal> {
        work.allocate(merged.len().saturating_mul(std::mem::size_of::<crate::trajectory::Interval>()))?;
        let mut result = Vec::with_capacity(merged.len());
        for (from, to) in merged {
            result.push(crate::trajectory::Interval {
                from: fractions[from],
                to: fractions[to],
                start: self.trajectory_endpoint(a, b, cuts, from, work)?,
                end: self.trajectory_endpoint(a, b, cuts, to, work)?,
            });
        }
        Ok(result)
    }

    fn trajectory_endpoint(
        &self,
        a: Pos,
        b: Pos,
        cuts: &[(Point, Option<Pos>)],
        index: usize,
        work: &mut GeometryWork,
    ) -> Result<Pos, GeometryRefusal> {
        match relation_step::trajectory_endpoint_kind(index, cuts.len()) {
            CutEndpointKind::Start => Ok(a),
            CutEndpointKind::End => Ok(b),
            CutEndpointKind::Interior => match cuts[index].1 {
                Some(raw) => Ok(raw),
                None => Ok(arcs::snap(&self.frame, &cuts[index].0, work)?.0),
            },
        }
    }
}

fn compute_shape_bounds(shape: &Shape) -> [f64; 4] {
    let mut bounds = [f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY];
    for edge in &shape.edges {
        if edge.role != Role::Collapsed {
            bounds = joined(&bounds, &arcs::arc_box(shape.geographic, edge.start, edge.end));
        }
    }
    if shape.geographic {
        bounds = extend_pole_bounds(bounds, &shape.rings);
    }
    bounds
}

fn extend_pole_bounds(mut bounds: [f64; 4], rings: &[RingInfo]) -> [f64; 4] {
    for ring in rings.iter().filter(|ring| !ring.hole) {
        for (k, north) in [(0, true), (1, false)] {
            if ring.region(k, false) {
                bounds = up_to_the_pole(&bounds, north);
            }
        }
    }
    bounds
}

fn push_distinct_heading(
    result: &mut Vec<Exact>,
    heading: Exact,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    for prior in result.iter() {
        let values = refs(&[prior, &heading]);
        let known = crate::exact::arithmetic(work, &values, || {
            cross(prior, &heading).iter().all(Zero::is_zero) && dot(prior, &heading).is_positive()
        })?;
        if known {
            return Ok(());
        }
    }
    work.allocate(heading.iter().map(crate::exact::bytes).sum())?;
    result.push(heading);
    Ok(())
}

fn flatten_rays<A, S, M, D, N, C, G>(
    rays: &[Exact],
    first: &Exact,
    quarter: &Exact,
    basis: &Basis<Rational>,
    by: &ExactOps<A, S, M, D, N, C, G>,
    work: &mut GeometryWork,
) -> Result<Vec<Flat<Rational>>, GeometryRefusal>
where
    A: Fn(&Rational, &Rational) -> Rational,
    S: Fn(&Rational, &Rational) -> Rational,
    M: Fn(&Rational, &Rational) -> Rational,
    D: Fn(&Rational, &Rational) -> Rational,
    N: Fn(&Rational) -> Rational,
    C: Fn(&Rational) -> Rational,
    G: Fn(&Rational) -> i8,
{
    let mut flat = Vec::with_capacity(rays.len());
    for ray in rays {
        let values = refs(&[first, quarter, ray]);
        let parts = crate::exact::arithmetic(work, &values, || basis.flattened(ray, by))?;
        work.allocate(crate::exact::bytes(&parts.x) + crate::exact::bytes(&parts.y))?;
        flat.push(parts);
    }
    Ok(flat)
}

fn sector_charge_steps(flat: &[Flat<Rational>]) -> usize {
    let max_bits = flat
        .iter()
        .flat_map(|ray| [&ray.x, &ray.y])
        .map(|value| value.numer().bits().max(value.denom().bits()) as usize)
        .max()
        .unwrap_or(0);
    let words = relation_step::sector_word_count(max_bits);
    relation_step::sector_work_charge(flat.len(), words)
}

fn raise_sector_headings<A, S, M, D, N, C, G>(
    inside: &[Flat<Rational>],
    first: &Exact,
    quarter: &Exact,
    basis: &Basis<Rational>,
    by: &ExactOps<A, S, M, D, N, C, G>,
    work: &mut GeometryWork,
) -> Result<Vec<Exact>, GeometryRefusal>
where
    A: Fn(&Rational, &Rational) -> Rational,
    S: Fn(&Rational, &Rational) -> Rational,
    M: Fn(&Rational, &Rational) -> Rational,
    D: Fn(&Rational, &Rational) -> Rational,
    N: Fn(&Rational) -> Rational,
    C: Fn(&Rational) -> Rational,
    G: Fn(&Rational) -> i8,
{
    let mut result = Vec::with_capacity(inside.len());
    for parts in inside {
        let mut values = refs(&[first, quarter]);
        values.extend([&parts.x, &parts.y]);
        let heading = crate::exact::arithmetic(work, &values, || basis.raised(parts, by))?;
        work.allocate(heading.iter().map(crate::exact::bytes).sum())?;
        result.push(heading);
    }
    Ok(result)
}

/// A point a short way from p along `heading`, before the first edge of
/// `topologies` the probe meets, so it lies in an open cell beside p.
fn probe(
    p: &Point,
    heading: &Exact,
    topologies: &[&PreparedTopology],
    work: &mut GeometryWork,
) -> Result<Point, GeometryRefusal> {
    let geographic = topologies[0].geographic();
    let end = arcs::probe_end(geographic, p, heading, work)?;
    let mut found = Vec::new();
    for topology in topologies {
        let shape = &topology.shape;
        for id in shape.candidates(&shape.arc_box(p, &end), work)? {
            let edge = &shape.edges[id];
            if edge.role == Role::Collapsed {
                continue;
            }
            let (c, d) = edge.points();
            for x in arcs::meet(p, &end, &c, &d, work)? {
                found.push((x, ()));
            }
        }
    }
    let nearest = arcs::order_along(p, &end, found, work)?;
    match nearest.first() {
        Some((x, ())) => arcs::between(p, x, work),
        None => arcs::between(p, &end, work),
    }
}

fn validate_pair(a: &Geometry, b: &Geometry) -> Result<(), GeometryRefusal> {
    a.space.validate_kernel()?;
    if !relation_step::pair_spaces_admitted(
        a.space == b.space,
        a.space.is_ground(),
        a.heights.is_some(),
        b.heights.is_some(),
    ) {
        return Err(crate::unsupported_space(
            "Topology requires matching ground coordinate spaces",
        ));
    }
    Ok(())
}

/// The DE-9IM matrix of two values, exact: nine symbols `F`, `0`, `1`, `2`
/// in the order II IB IE BI BB BE EI EB EE. Every region is computed (the
/// named predicates read only the ones they need). EE is not always 2 on
/// the sphere: it is read from the samples beside every edge piece.
pub(crate) fn matrix(
    a: &Geometry,
    b: &Geometry,
    work: &mut GeometryWork,
) -> Result<String, GeometryRefusal> {
    validate_pair(a, b)?;
    let cells = work.scoped(|work| {
        if a.is_empty() || b.is_empty() {
            // The exterior of an empty value is everything.
            let mut alone = |value: &Geometry| {
                if value.is_empty() {
                    return Ok(((-1, -1), 2));
                }
                let topology = PreparedTopology::new(value, work)?;
                let outside = relation_step::outside_dimension(topology.covers_all(value, work)?);
                Ok::<_, GeometryRefusal>(((topology.dimension, topology.boundary_dimension(value, None, work)?), outside))
            };
            let ((left, beside_left), (right, beside_right)) = (alone(a)?, alone(b)?);
            return Ok(apart_cells(left, right, beside_left.min(beside_right)));
        }
        let left = PreparedTopology::new(a, work)?;
        let right = PreparedTopology::new(b, work)?;
        full_cells(a, b, &left, &right, work)
    })?;
    Ok(cells
        .iter()
        .flatten()
        .map(|cell| symbol(*cell))
        .collect())
}

/// Every cell of the matrix of two non-empty values.
fn full_cells(
    a: &Geometry,
    b: &Geometry,
    left: &PreparedTopology,
    right: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<[[i8; 3]; 3], GeometryRefusal> {
    let bounds_meet = meet_round(left.geographic(), &left.bounds, &right.bounds);
    match relation_step::full_cells_mode(bounds_meet, left.dimension, right.dimension) {
        FullCellsMode::Apart => {
            let left = (left.dimension, left.boundary_dimension(a, None, work)?);
            let right = (right.dimension, right.boundary_dimension(b, None, work)?);
            Ok(apart_cells(left, right, 2))
        }
        FullCellsMode::BothPoints => both_points(a, b, left, right, work),
        FullCellsMode::LeftPoints => points_beside_topology(a, left.points.as_ref(), right, b, false, work),
        FullCellsMode::RightPoints => points_beside_topology(b, right.points.as_ref(), left, a, true, work),
        FullCellsMode::General => refine_general_cells(left, right, work),
    }
}

fn points_beside_topology(
    points: &Geometry,
    cached: Option<&std::collections::BTreeSet<[u64; 3]>>,
    topology: &PreparedTopology,
    other: &Geometry,
    transposed: bool,
    work: &mut GeometryWork,
) -> Result<[[i8; 3]; 3], GeometryRefusal> {
    let set = point_set(points, cached, work)?;
    let boundary = topology.boundary_dimension(other, Some(&*set), work)?;
    let outside = relation_step::outside_dimension(topology.covers_all(other, work)?);
    let mut own = beside_points(topology.dimension, boundary, outside);
    for p in set.iter() {
        let location = topology.locate(&Point::vertex(p.map(f64::from_bits)), work)?;
        note(&mut own, Rel::Inside, location, 0);
    }
    Ok(if transposed { turned_matrix(&own) } else { own })
}

fn refine_general_cells(
    left: &PreparedTopology,
    right: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<[[i8; 3]; 3], GeometryRefusal> {
    let mut cells = [[-1_i8; 3]; 3];
    for own in [left, right] {
        for index in 0..own.shape.edges.len() {
            work.charge(1)?;
            if own.shape.edges[index].role != Role::Collapsed {
                work.scoped(|work| refine(own, index, left, right, &mut cells, work))?;
            }
        }
    }
    if !left.geographic() {
        cells[2][2] = 2;
    }
    Ok(cells)
}

/// The cells of two values that are points alone.
fn both_points(
    a: &Geometry,
    b: &Geometry,
    left: &PreparedTopology,
    right: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<[[i8; 3]; 3], GeometryRefusal> {
    let a = point_set(a, left.points.as_ref(), work)?;
    let b = point_set(b, right.points.as_ref(), work)?;
    Ok(point_cells(
        a.iter().any(|p| b.contains(p)),
        a.iter().any(|p| !b.contains(p)),
        b.iter().any(|p| !a.contains(p)),
    ))
}

impl PreparedTopology {
    /// Whether the value's areas leave nothing out: some together hold every
    /// point of the ellipsoid, so their union has no boundary. One polygon
    /// has a boundary, and a plane is never full.
    fn covers_all(&self, geometry: &Geometry, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        if !relation_step::covers_all_possible(self.geographic(), self.shape.polygons.len()) {
            return Ok(false);
        }
        Ok(!visit_boundary(geometry, &[geometry], BoundaryDomain::Areas, work, &mut |_, _| Ok(true))?)
    }

    /// The dimension of a value's boundary outside `covered` (a point set,
    /// by frame vertex): 1 for areas that leave something out, 0 when some end of its lines is
    /// uncovered, else none (-1).
    fn boundary_dimension(
        &self,
        geometry: &Geometry,
        covered: Option<&std::collections::BTreeSet<[u64; 3]>>,
        work: &mut GeometryWork,
    ) -> Result<i8, GeometryRefusal> {
        let areas = self.shape.has_areas();
        let all = areas && self.covers_all(geometry, work)?;
        let ends = !areas && self.dimension > 0 && self.has_end(geometry, covered, work)?;
        Ok(boundary_of(areas, all, ends))
    }

    /// Whether some end of the value's lines is not `covered`.
    fn has_end(
        &self,
        geometry: &Geometry,
        covered: Option<&std::collections::BTreeSet<[u64; 3]>>,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        for vertex in self.line_vertices(geometry, work)? {
            let covered = covered.is_some_and(|set| set.contains(&arcs::embed(&self.frame, vertex).map(f64::to_bits)));
            if !covered && self.locate(&self.vertex(vertex), work)? == Rel::Boundary {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The vertices of a value's lines, each direction once, as it is written first: where each line starts and stops, which
    /// is where most lines end, and then all of them in their order. Every end is one of
    /// them: an edge leaves a point within it both ways, so without a vertex the number of directions is even. A line that
    /// folds back ends at the fold, and one that another line goes on along does not end there.
    fn line_vertices(&self, geometry: &Geometry, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
        let lines = geometry.lines();
        let count = lines.iter().map(|line| line.len()).sum::<usize>();
        work.charge(relation_step::line_vertices_work_steps(count, lines.len()))?;
        work.allocate(relation_step::point_set_allocation_bytes(count))?;
        let mut seen = std::collections::BTreeSet::new();
        Ok(lines
            .iter()
            .flat_map(|line| line.first().into_iter().chain(line.last()))
            .chain(lines.iter().copied().flatten())
            .copied()
            .filter(|vertex| seen.insert(arcs::embed(&self.frame, *vertex).map(f64::to_bits)))
            .collect())
    }
}

/// The ends of a value that is lines alone: the points that an odd number of directions leave along them.
pub(crate) fn line_ends(geometry: &Geometry, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
    work.scoped(|work| {
        let topology = PreparedTopology::new(geometry, work)?;
        let mut ends = Vec::new();
        for vertex in topology.line_vertices(geometry, work)? {
            if topology.locate(&topology.vertex(vertex), work)? == Rel::Boundary {
                ends.push(vertex);
            }
        }
        Ok(ends)
    })
}

pub(crate) fn evaluate(
    a: &Geometry,
    b: &Geometry,
    predicate: Predicate,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    validate_pair(a, b)?;
    if a.is_empty() || b.is_empty() {
        return Ok(predicate.apart(a.is_empty(), b.is_empty()));
    }
    work.scoped(|work| {
        let left = PreparedTopology::new(a, work)?;
        let right = PreparedTopology::new(b, work)?;
        evaluate_topologies(a, b, predicate, &left, &right, work)
    })
}

fn evaluate_topologies(
    a: &Geometry,
    b: &Geometry,
    predicate: Predicate,
    left: &PreparedTopology,
    right: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    validate_pair(a, b)?;
    if a.is_empty() || b.is_empty() {
        return Ok(predicate.apart(a.is_empty(), b.is_empty()));
    }
    let near = meet_round(left.geographic(), &left.bounds, &right.bounds);
    match way(predicate, near, (left.dimension, left.shape.has_areas()), (right.dimension, right.shape.has_areas())) {
        Way::Known(answer) => Ok(answer),
        Way::Points => Ok(evaluate_matrix(both_points(a, b, left, right, work)?, 0, 0, predicate)),
        Way::Located { left: first } => evaluate_located_points(a, b, left, right, first, predicate, work),
        Way::Walked(walk) => {
            let cells = walked_cells(left, right, walk, work)?;
            Ok(evaluate_matrix(cells, left.dimension, right.dimension, predicate))
        },
    }
}

fn evaluate_located_points(
    a: &Geometry,
    b: &Geometry,
    left: &PreparedTopology,
    right: &PreparedTopology,
    first: bool,
    predicate: Predicate,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    let (points, cached, topology, predicate) = if first {
        (a, left.points.as_ref(), right, predicate)
    } else {
        (b, right.points.as_ref(), left, predicate.transposed())
    };
    let mut cells = beside_points(topology.dimension, -1, -1);
    for p in point_set(points, cached, work)?.iter() {
        let location = topology.locate(&Point::vertex(p.map(f64::from_bits)), work)?;
        note(&mut cells, Rel::Inside, location, 0);
    }
    Ok(evaluate_matrix(cells, 0, topology.dimension, predicate))
}

/// The matrix in the regions that a walk reads.
fn walked_cells(
    left: &PreparedTopology,
    right: &PreparedTopology,
    walk: Walk,
    work: &mut GeometryWork,
) -> Result<[[i8; 3]; 3], GeometryRefusal> {
    let mut cells = [[-1_i8; 3]; 3];
    for (own, other, first, visit, outside) in [
        (left, right, true, walk.left, walk.left_outside),
        (right, left, false, walk.right, walk.right_outside),
    ] {
        if visit {
            walk_operand_edges(own, other, first, outside, left, right, &mut cells, work)?;
        }
    }
    Ok(cells)
}

fn walk_operand_edges(
    own: &PreparedTopology,
    other: &PreparedTopology,
    first: bool,
    outside: bool,
    left: &PreparedTopology,
    right: &PreparedTopology,
    cells: &mut [[i8; 3]; 3],
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    let geographic = left.geographic();
    for index in 0..own.shape.edges.len() {
        work.charge(1)?;
        let edge = &own.shape.edges[index];
        if edge.role == Role::Collapsed {
            continue;
        }
        let bbox = arcs::arc_box(geographic, edge.start, edge.end);
        if !meet_round(geographic, &bbox, &other.bounds) {
            if outside {
                let part = if edge.role == Role::Point {
                    own.locate(&Point::vertex(edge.start), work)?
                } else {
                    Rel::Inside
                };
                note_outside(cells, first, part);
            }
            continue;
        }
        work.scoped(|work| refine(own, index, left, right, cells, work))?;
    }
    Ok(())
}

/// Locate one edge's vertices, the middles of its pieces between exact
/// intersections, and probes beside each middle, in both operands.
fn refine(
    own: &PreparedTopology,
    index: usize,
    left: &PreparedTopology,
    right: &PreparedTopology,
    cells: &mut [[i8; 3]; 3],
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    let edge = &own.shape.edges[index];
    let (a, b) = edge.points();
    if edge.role == Role::Point {
        let (i, j) = (left.locate(&a, work)?, right.locate(&a, work)?);
        note(cells, i, j, 0);
        return Ok(());
    }
    let bbox = own.shape.arc_box(&a, &b);
    let others = edge_other_candidates(own, index, left, right, &bbox, work)?;
    let cuts = cuts(edge, others, work)?;
    work.charge(cuts.len().saturating_mul(cuts.len()))?;
    for (p, _) in &cuts {
        let (i, j) = (left.locate(p, work)?, right.locate(p, work)?);
        note(cells, i, j, 0);
    }
    refine_cut_segments(own, left, right, &a, &b, &cuts, cells, work)
}

fn edge_other_candidates<'a>(
    own: &PreparedTopology,
    index: usize,
    left: &'a PreparedTopology,
    right: &'a PreparedTopology,
    bbox: &[f64; 4],
    work: &mut GeometryWork,
) -> Result<Vec<&'a Edge>, GeometryRefusal> {
    let mut others = Vec::new();
    for topology in [left, right] {
        for id in topology.shape.candidates(bbox, work)? {
            if !(std::ptr::eq(topology, own) && id == index) {
                others.push(&topology.shape.edges[id]);
            }
        }
    }
    Ok(others)
}

fn refine_cut_segments(
    own: &PreparedTopology,
    left: &PreparedTopology,
    right: &PreparedTopology,
    a: &Point,
    b: &Point,
    cuts: &[(Point, Option<Pos>)],
    cells: &mut [[i8; 3]; 3],
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    let normal = arcs::left_normal(own.geographic(), a, b, work)?;
    let opposite = normal.clone().map(|value| -value);
    for pair in cuts.windows(2) {
        let middle = arcs::between(&pair[0].0, &pair[1].0, work)?;
        let (i, j) = (left.locate(&middle, work)?, right.locate(&middle, work)?);
        note(cells, i, j, 1);
        for heading in [&normal, &opposite] {
            let sample = probe(&middle, heading, &[left, right], work)?;
            let (i, j) = (left.locate(&sample, work)?, right.locate(&sample, work)?);
            note(cells, i, j, 2);
        }
    }
    Ok(())
}

/// Distinct points by their frame vertex: ±180 and a pole's longitudes
/// name one point in WGS84.
fn point_set<'a>(
    geometry: &Geometry,
    cached: Option<&'a std::collections::BTreeSet<[u64; 3]>>,
    work: &mut GeometryWork,
) -> Result<std::borrow::Cow<'a, std::collections::BTreeSet<[u64; 3]>>, GeometryRefusal> {
    let count = geometry.position_count();
    work.charge(relation_step::point_set_work_steps(count, count.max(1).ilog2() as usize))?;
    work.allocate(relation_step::point_set_allocation_bytes(count))?;
    Ok(match cached {
        Some(points) => std::borrow::Cow::Borrowed(points),
        None => std::borrow::Cow::Owned(build_point_set(geometry)),
    })
}

fn build_point_set(geometry: &Geometry) -> std::collections::BTreeSet<[u64; 3]> {
    let mut points = std::collections::BTreeSet::new();
    geometry.for_each(|p| {
        points.insert(arcs::embed(&geometry.space.frame, *p).map(f64::to_bits));
    });
    points
}

#[cfg(test)]
#[path = "relation_tests.rs"]
mod tests;
