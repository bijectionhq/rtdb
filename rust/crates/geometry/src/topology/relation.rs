//! Interior/boundary relations on exact arrangements of arcs. Samples are
//! exact directions inside proven cells, never rounded midpoints.
use num_traits::{
    Signed,
    Zero,
};

pub use super::matrix::Predicate;
use super::{matrix::{apart_cells, evaluate_matrix, line_place, note, point_cells, symbol, turned_matrix, walked}, regions::{merged, rising}, sectors::{Basis, Flat, Keeps, compared, headings}, *};
use crate::{
    arcs::Exact,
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
        if work.observer.is_some() || self.steps > work.remaining_steps()
            || self.peak > work.allocation_limit.saturating_sub(work.allocated_bytes)
        {
            return Ok(false);
        }
        work.charge(self.steps)?;
        work.allocate(self.peak)?;
        work.release(self.peak - self.bytes);
        Ok(true)
    }
}

#[allow(clippy::unreachable, reason = "A geometry of this kind holds `Coords::Collection`, which has its own arm.")]
fn dim(geometry: &Geometry) -> i8 {
    if geometry.is_empty() {
        return -1;
    }
    match &geometry.coords {
        Coords::Collection(members) => members.iter().map(dim).max().unwrap_or(-1),
        _ => match geometry.kind {
            Kind::Point | Kind::MultiPoint => 0,
            Kind::LineString | Kind::MultiLineString => {
                // Positions naming one direction (a pole's longitudes, or
                // ±180) are one point.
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
                i8::from(extended)
            },
            Kind::Polygon | Kind::MultiPolygon => 2,
            Kind::GeometryCollection => unreachable!("collection coordinates"),
        },
    }
}

/// Whether two boxes meet, or in a geographic chart their images one
/// longitude turn away.
fn reaches(bbox: &[f64; 4], bounds: &[f64; 4], geographic: bool) -> bool {
    let shifts: &[f64] = if geographic {
        &[0., -360., 360.]
    } else {
        &[0.]
    };
    shifts.iter().any(|shift| {
        crate::boxes_meet(
            bbox,
            &[
                (bounds[0] + shift).next_down(),
                bounds[1],
                (bounds[2] + shift).next_up(),
                bounds[3],
            ],
        )
    })
}

fn span(a: [f64; 4], b: [f64; 4]) -> [f64; 4] {
    [
        a[0].min(b[0]),
        a[1].min(b[1]),
        a[2].max(b[2]),
        a[3].max(b[3]),
    ]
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

/// The arithmetic of rational numbers, which is exact.
struct Numbers;

/// Verus does not read this type. So this stands for the number that a rational is, and no proof opens it.
#[cfg(verus_keep_ghost)]
impl super::sectors::Values<Rational> for Numbers {
    fn value(_: Rational) -> vstd::prelude::real { unimplemented!() }
}

impl super::sectors::Exact<Rational> for Numbers {
    fn plus(&self, a: &Rational, b: &Rational) -> Rational { a + b }

    fn minus(&self, a: &Rational, b: &Rational) -> Rational { a - b }

    fn times(&self, a: &Rational, b: &Rational) -> Rational { a * b }

    fn over(&self, a: &Rational, b: &Rational) -> Rational { a / b }

    fn opposite(&self, a: &Rational) -> Rational { -a }

    fn copied(&self, a: &Rational) -> Rational { a.clone() }

    fn sign(&self, a: &Rational) -> i8 { i8::from(a.is_positive()) - i8::from(a.is_negative()) }
}

impl Keeps<Rational, GeometryRefusal, Numbers> for GeometryWork {
    fn arrange(&mut self, rays: &mut Vec<Flat<Rational>>, by: &Numbers) -> Result<(), GeometryRefusal> {
        let words = rays
            .iter()
            .flat_map(|ray| [&ray.x, &ray.y])
            .map(|value| value.numer().bits().max(value.denom().bits()) as usize)
            .max()
            .unwrap_or(1)
            .max(1)
            .div_ceil(64);
        self.charge(
            rays.len()
                .saturating_mul(rays.len())
                .saturating_mul(words)
                .saturating_mul(words)
                .saturating_mul(32),
        )?;
        rays.sort_by(|a, b| compared(a, b, by));
        Ok(())
    }

    fn account(&mut self, a: &Flat<Rational>, b: &Flat<Rational>) -> Result<(), GeometryRefusal> {
        crate::exact::arithmetic(self, &[&a.x, &a.y, &b.x, &b.y], || ())
    }
}

impl PreparedTopology {
    /// The raw edges and their packed tree, shared with metric preparation.
    pub(crate) fn packed(&self) -> &PackedEdges {
        &self.index
    }

    pub(crate) fn new(
        geometry: &Geometry,
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        let initial_bytes = work.allocated_bytes;
        let initial_steps = work.steps;
        let previous_peak = std::mem::replace(&mut work.peak_allocated_bytes, initial_bytes);
        let result = (|| {
            geometry.space.validate_kernel()?;
            if !geometry.space.is_ground() || geometry.heights.is_some() {
                return Err(crate::unsupported_space(
                    "Topology requires explicit ground projection",
                ));
            }
            work.charge(geometry.position_count())?;
            let frame = geometry.space.frame.clone();
            let shape = Shape::new(
                &frame,
                &[geometry],
                Parts {
                    areas: true,
                    lines: true,
                    points: true,
                },
                work,
            )?;
            let mut bounds = [
                f64::INFINITY,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NEG_INFINITY,
            ];
            for edge in &shape.edges {
                if edge.role != Role::Collapsed {
                    bounds = span(bounds, arcs::arc_box(shape.geographic, edge.start, edge.end));
                }
            }
            if shape.geographic {
                for ring in shape.rings.iter().filter(|ring| !ring.hole) {
                    let full = [-180.0 - TOLERANCE, 180.0 + TOLERANCE];
                    if ring.region(0, false) {
                        bounds = span(bounds, [full[0], bounds[1], full[1], 90.0 + TOLERANCE]);
                    }
                    if ring.region(1, false) {
                        bounds = span(bounds, [full[0], -90.0 - TOLERANCE, full[1], bounds[3]]);
                    }
                }
            }
            let index = PackedEdges::new(
                shape.edges.iter().map(|edge| edge.raw).collect(),
                &frame,
                work,
            )?;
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
        })();
        work.peak_allocated_bytes = work.peak_allocated_bytes.max(previous_peak);
        result
    }

    pub(crate) fn retain_points(&mut self, geometry: &Geometry) -> usize {
        if self.dimension != 0 || self.points.is_some() { return 0; }
        let bytes = self.reference_points_bound(geometry);
        self.points = Some(build_point_set(geometry));
        bytes
    }

    pub(crate) fn reference_points_bound(&self, geometry: &Geometry) -> usize {
        if self.dimension != 0 || self.points.is_some() { return 0; }
        geometry.position_count().saturating_mul(80)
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
        self.relation_at(&self.vertex(raw), work)
    }

    pub(crate) fn relation_at(&self, point: &Point, work: &mut GeometryWork) -> Result<Rel, GeometryRefusal> {
        Ok(match self.locate(point, work)? {
            0 => Rel::Inside,
            1 => Rel::Boundary,
            2 => Rel::Outside,
            _ => return Err(crate::invalid("A location is inside, on or outside")),
        })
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

    /// Interior 0, boundary 1 or exterior 2. Candidate edges and samples
    /// are released once the location is known.
    fn locate(&self, p: &Point, work: &mut GeometryWork) -> Result<usize, GeometryRefusal> {
        work.scoped(|work| self.location(p, work))
    }

    fn location(&self, p: &Point, work: &mut GeometryWork) -> Result<usize, GeometryRefusal> {
        match self.shape.area_relation(p, work)? {
            Rel::Inside => return Ok(0),
            Rel::Boundary => {
                // Coincident boundaries covered on every side are interior to
                // a collection's union. Examine every incident angular sector.
                let rays = self.rays(p, true, work)?;
                for heading in self.sectors(p, rays, work)? {
                    let sample = probe(p, &heading, &[self], work)?;
                    if self.shape.area_relation(&sample, work)? == Rel::Outside {
                        return Ok(1);
                    }
                }
                return Ok(0);
            },
            Rel::Outside => {},
        }
        let rays = self.rays(p, false, work)?;
        if !rays.is_empty() {
            // Dissolved linework uses the mod-2 boundary rule. Duplicate
            // segments do not change the union or cancel an exposed endpoint.
            return Ok(line_place(rays.len()));
        }
        for id in self.shape.candidates(&self.shape.point_box(p), work)? {
            work.charge(1)?;
            let edge = &self.shape.edges[id];
            if edge.role == Role::Point && arcs::coincide(&Point::vertex(edge.start), p, work)? {
                return Ok(0);
            }
        }
        Ok(2)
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
            let edge = &self.shape.edges[id];
            let wanted = match edge.role {
                Role::Area(_) => area,
                Role::Line => !area,
                Role::Point | Role::Collapsed => false,
            };
            if !wanted {
                continue;
            }
            let (a, b) = edge.points();
            if !arcs::contains(p, &a, &b, work)? {
                continue;
            }
            for endpoint in [&a, &b] {
                if arcs::coincide(endpoint, p, work)? {
                    continue;
                }
                let heading = arcs::heading(self.geographic(), p, endpoint, work)?;
                let mut known = false;
                for prior in &result {
                    let values = refs(&[prior, &heading]);
                    known = crate::exact::arithmetic(work, &values, || {
                        cross(prior, &heading).iter().all(Zero::is_zero)
                            && dot(prior, &heading).is_positive()
                    })?;
                    if known {
                        break;
                    }
                }
                if !known {
                    work.allocate(heading.iter().map(crate::exact::bytes).sum())?;
                    result.push(heading);
                }
            }
        }
        Ok(result)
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
        // The rays are tangents at p, so they are in the plane of the first one
        // and of that one a quarter turn counterclockwise.
        let quarter = crate::exact::arithmetic(work, &refs(&[&p, &first]), || {
            if self.geographic() {
                cross(&p, &first)
            } else {
                [-first[1].clone(), first[0].clone(), Rational::zero()]
            }
        })?;
        let basis = crate::exact::arithmetic(work, &refs(&[&first, &quarter]), || {
            Basis::new(first.clone(), quarter.clone(), &Numbers)
        })?;
        let mut flat = Vec::with_capacity(rays.len());
        for ray in &rays {
            let values = refs(&[&first, &quarter, ray]);
            let parts = crate::exact::arithmetic(work, &values, || basis.flattened(ray, &Numbers))?;
            work.allocate(crate::exact::bytes(&parts.x) + crate::exact::bytes(&parts.y))?;
            flat.push(parts);
        }
        let inside = headings(flat, &Numbers, work)?;
        let mut result = Vec::with_capacity(inside.len());
        for parts in &inside {
            let mut values = refs(&[&first, &quarter]);
            values.extend([&parts.x, &parts.y]);
            let heading = crate::exact::arithmetic(work, &values, || basis.raised(parts, &Numbers))?;
            work.allocate(heading.iter().map(crate::exact::bytes).sum())?;
            result.push(heading);
        }
        Ok(result)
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
        let step = Edge {
            raw: (a, b),
            start,
            end,
            role: Role::Line,
        };
        let (from, to) = step.points();
        if arcs::coincide(&from, &to, work)? {
            return Ok(if self.locate(&from, work)? != 2 {
                vec![crate::trajectory::Interval {
                    from: 0.0,
                    to: 1.0,
                    start: a,
                    end: b,
                }]
            } else {
                vec![]
            });
        }
        if arcs::antipodal_vertices(start, end, work)? {
            return Err(crate::invalid(
                "A trajectory step between antipodal positions fixes no arc",
            ));
        }
        work.allocate(256)?;
        let candidates = self.shape.candidates(&self.shape.arc_box(&from, &to), work)?;
        let cuts = cuts(
            &step,
            candidates.iter().map(|id| &self.shape.edges[*id]),
            work,
        )?;
        let mut fractions = Vec::with_capacity(cuts.len());
        for (point, _) in &cuts {
            fractions.push(arcs::fraction(self.geographic(), &from, &to, point, work)?);
        }
        let mut ranges = Vec::new();
        for index in 0..cuts.len() {
            if self.locate(&cuts[index].0, work)? != 2 {
                ranges.push((index, index));
            }
            if index + 1 < cuts.len() {
                let middle = arcs::between(&cuts[index].0, &cuts[index + 1].0, work)?;
                if self.locate(&middle, work)? != 2 {
                    ranges.push((index, index + 1));
                }
            }
        }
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
        work.allocate(
            merged
                .len()
                .saturating_mul(std::mem::size_of::<crate::trajectory::Interval>()),
        )?;
        let mut result: Vec<crate::trajectory::Interval> = Vec::with_capacity(merged.len());
        for (from, to) in merged {
            let mut endpoint = |index: usize| -> Result<Pos, GeometryRefusal> {
                if index == 0 {
                    return Ok(a);
                }
                if index == cuts.len() - 1 {
                    return Ok(b);
                }
                match cuts[index].1 {
                    Some(raw) => Ok(raw),
                    None => Ok(arcs::snap(&self.frame, &cuts[index].0, work)?.0),
                }
            };
            result.push(crate::trajectory::Interval {
                from: fractions[from],
                to: fractions[to],
                start: endpoint(from)?,
                end: endpoint(to)?,
            });
        }
        Ok(result)
    }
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
    if a.space != b.space || !a.space.is_ground() || a.heights.is_some() || b.heights.is_some() {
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
                let outside = if topology.covers_all(value, work)? { -1 } else { 2 };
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
    let geographic = left.geographic();
    if !reaches(&left.bounds, &right.bounds, geographic) {
        // Disjoint closed sets: each lies in the other's exterior, and two
        // disjoint closed sets never cover the plane or the sphere.
        let left = (left.dimension, left.boundary_dimension(a, None, work)?);
        let right = (right.dimension, right.boundary_dimension(b, None, work)?);
        return Ok(apart_cells(left, right, 2));
    }
    if left.dimension == 0 && right.dimension == 0 {
        return both_points(a, b, left, right, work);
    }
    if left.dimension == 0 || right.dimension == 0 {
        let transposed = left.dimension != 0;
        let (points, cached, topology, other) = if transposed {
            (b, right.points.as_ref(), left, a)
        } else {
            (a, left.points.as_ref(), right, b)
        };
        // Rows: the points (interior only); columns: the other value.
        let mut own = [[-1_i8; 3]; 3];
        let set = point_set(points, cached, work)?;
        for p in set.iter() {
            let location = topology.locate(&Point::vertex(p.map(f64::from_bits)), work)?;
            note(&mut own, 0, location, 0);
        }
        // A finite point set covers no positive-dimensional interior, and
        // leaves the other's boundary uncovered unless that boundary is
        // finitely many points, all of them in the set.
        own[2][0] = topology.dimension;
        own[2][1] = topology.boundary_dimension(other, Some(&*set), work)?;
        own[2][2] = if topology.covers_all(other, work)? { -1 } else { 2 };
        return Ok(if transposed { turned_matrix(&own) } else { own });
    }
    let mut cells = [[-1_i8; 3]; 3];
    // Every edge piece of both values, its cuts and the samples beside it,
    // located in both: the regions they meet are the matrix.
    for own in [left, right] {
        for index in 0..own.shape.edges.len() {
            work.charge(1)?;
            if own.shape.edges[index].role == Role::Collapsed {
                continue;
            }
            work.scoped(|work| refine(own, index, left, right, &mut cells, work))?;
        }
    }
    if !geographic {
        // The plane's exterior to two bounded values is unbounded.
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
        if !self.geographic() || self.shape.polygons.len() < 2 {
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
        if self.shape.has_areas() {
            return Ok(if self.covers_all(geometry, work)? { -1 } else { 1 });
        }
        if self.dimension < 1 {
            return Ok(-1);
        }
        for vertex in self.line_vertices(geometry, work)? {
            let covered = covered.is_some_and(|set| set.contains(&arcs::embed(&self.frame, vertex).map(f64::to_bits)));
            if !covered && self.locate(&self.vertex(vertex), work)? == 1 {
                return Ok(0);
            }
        }
        Ok(-1)
    }

    /// The vertices of a value's lines, each direction once, as it is written first: where each line starts and stops, which
    /// is where most lines end, and then all of them in their order. Every end is one of
    /// them: an edge leaves a point within it both ways, so without a vertex the number of directions is even. A line that
    /// folds back ends at the fold, and one that another line goes on along does not end there.
    fn line_vertices(&self, geometry: &Geometry, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
        let lines = geometry.lines();
        let count = lines.iter().map(|line| line.len()).sum::<usize>();
        work.charge(count.saturating_add(lines.len().saturating_mul(2)))?;
        work.allocate(count.saturating_mul(80))?;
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
            if topology.locate(&topology.vertex(vertex), work)? == 1 {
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
    let geographic = left.geographic();
    if !reaches(&left.bounds, &right.bounds, geographic) {
        return Ok(predicate.apart(false, false));
    }
    if left.dimension == 0 || right.dimension == 0 {
        if left.dimension == 0 && right.dimension == 0 {
            return Ok(evaluate_matrix(both_points(a, b, left, right, work)?, 0, 0, predicate));
        }
        let (points, cached, topology, predicate) = if left.dimension == 0 {
            (a, left.points.as_ref(), right, predicate)
        } else {
            (b, right.points.as_ref(), left, predicate.transposed())
        };
        // A finite point set cannot cover a positive-dimensional interior.
        // Locate each distinct point once; no pair arrangement is needed.
        let mut cells = [[-1_i8; 3]; 3];
        cells[2][0] = topology.dimension;
        for p in point_set(points, cached, work)?.iter() {
            let location = topology.locate(&Point::vertex(p.map(f64::from_bits)), work)?;
            note(&mut cells, 0, location, 0);
        }
        return Ok(evaluate_matrix(cells, 0, topology.dimension, predicate));
    }
    if matches!(predicate, Predicate::Overlaps) && left.dimension != right.dimension {
        return Ok(false);
    }
    let reads = predicate.reads(left.dimension, right.dimension);
    // A sample on an operand's edge lies in its closure and a probe sample
    // lies on no edge, so the left operand's edges reach the right's exterior
    // only through probes into the right's area, and conversely.
    let (left_walked, right_walked) = walked(reads, left.shape.has_areas(), right.shape.has_areas());
    let mut cells = [[-1_i8; 3]; 3];
    for (own, other, visit, outside) in [
        (left, right, left_walked, reads.1),
        (right, left, right_walked, reads.2),
    ] {
        if !visit {
            continue;
        }
        let first = std::ptr::eq(own, left);
        let cell = |own: usize, other: usize| if first { (own, other) } else { (other, own) };
        for index in 0..own.shape.edges.len() {
            work.charge(1)?;
            let edge = &own.shape.edges[index];
            if edge.role == Role::Collapsed {
                continue;
            }
            let bbox = arcs::arc_box(geographic, edge.start, edge.end);
            if !reaches(&bbox, &other.bounds, geographic) {
                // Every sample of an edge away from the other operand, and
                // every probe from it, lies in the other's exterior. A piece
                // has interior points of its own operand beside its middle.
                if outside {
                    let location = if edge.role == Role::Point {
                        own.locate(&Point::vertex(edge.start), work)?
                    } else {
                        0
                    };
                    let (i, j) = cell(location, 2);
                    note(&mut cells, i, j, 0);
                }
                continue;
            }
            work.scoped(|work| refine(own, index, left, right, &mut cells, work))?;
        }
    }
    Ok(evaluate_matrix(
        cells,
        left.dimension,
        right.dimension,
        predicate,
    ))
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
    let mut others = Vec::new();
    for topology in [left, right] {
        for id in topology.shape.candidates(&bbox, work)? {
            if !(std::ptr::eq(topology, own) && id == index) {
                others.push(&topology.shape.edges[id]);
            }
        }
    }
    let cuts = cuts(edge, others, work)?;
    work.charge(cuts.len().saturating_mul(cuts.len()))?;
    for (p, _) in &cuts {
        let (i, j) = (left.locate(p, work)?, right.locate(p, work)?);
        note(cells, i, j, 0);
    }
    let normal = arcs::left_normal(own.geographic(), &a, &b, work)?;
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
    work.charge(count.saturating_mul(count.max(1).ilog2() as usize + 1))?;
    work.allocate(count.saturating_mul(80))?;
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
