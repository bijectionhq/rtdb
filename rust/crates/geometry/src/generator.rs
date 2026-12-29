//! The geo algebra's generators: the
//! semantic core's `generator` operation. Each request is one generator over
//! values in one declared space; the reply is `{ value, usage }` or
//! `{ refusal, usage }`, as the `geometry` operation's.
//!
//! - `relate`: the exact DE-9IM matrix of two terms. A term that creates
//!   coordinates is read through its realization when the other operand
//!   keeps clear of what it created by more than twice its bound
//!   (`readable`), else refused.
//! - `inverse`: the geodesic inverse problem, with the area under the
//!   geodesic (the great circle on a sphere frame).
//! - `direct`: the geodesic direct problem.
//! - `sep`: the separation of two terms (or a term's boundary) and a witness
//!   pair attaining it, within the operands' summed bounds (`deviation_m`).
//! - `chart`: positions through the closed chart table (UTM, UPS, cube face,
//!   affine) and back.
//! - `realize`: a term as an admitted value, with the Hausdorff bound it
//!   meets (0 iff it creates no coordinate) and the side it holds.
//!   - `value` is itself; `union` the collection of its operands.
//!   - `intersection` and `difference` are the gated overlay (`overlay`):
//!     crossings round to binary64, reported.
//!   - `boundary` of areas cuts their edges where they cross and rounds those
//!     crossings, reported.
//!   - `buffer` is the offset (`offset::buffer`), built on the requested side
//!     (`outer` covers the exact buffer, `inner` lies in it) and measured.
//!   - `densify` re-expresses a value in another edge model and `recast` in
//!     another space through a chart, subdivided until within the bound.
//!
//!   A rounded result keeps the `nearest` side only, except a buffer, which
//!   holds the side it was built for. An overlay, boundary, densification or
//!   recast of a rounded operand has no bound from it and is refused; a
//!   buffer carries its operand's bound. Past the bound or the side the core
//!   refuses `SpatialPrecisionLoss` (`RealizeBound`).
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod generator_step;

use crate::measurement_step::{self, PieceEnd, ReadPlan};
use generator_step::{BoundaryKind, Chartless, Side};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    predicates::evaluation::{reply, GeometryLimits},
    overlay::{
        Created,
        Overlay,
    },
    CoordinateFrame,
    GeometryDeclaration,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Gv,
    Pos,
};

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum GeneratorRequest {
    Relate {
        space: GeometrySpace,
        left: Term,
        right: Term,
        #[serde(default)]
        limits: Option<GeometryLimits>,
    },
    Inverse {
        space: GeometrySpace,
        from: [f64; 2],
        to: [f64; 2],
        #[serde(default)]
        limits: Option<GeometryLimits>,
    },
    Direct {
        space: GeometrySpace,
        from: [f64; 2],
        azimuth_degrees: f64,
        distance_m: f64,
        #[serde(default)]
        limits: Option<GeometryLimits>,
    },
    Sep {
        space: GeometrySpace,
        left: Term,
        right: Term,
        #[serde(default)]
        limits: Option<GeometryLimits>,
    },
    Chart {
        space: GeometrySpace,
        chart: Chart,
        direction: Direction,
        positions: Vec<[f64; 2]>,
        #[serde(default)]
        limits: Option<GeometryLimits>,
    },
    Realize {
        space: GeometrySpace,
        term: Term,
        size: String,
        max_deviation_m: f64,
        side: String,
        #[serde(default)]
        limits: Option<GeometryLimits>,
    },
}

/// A term over admitted values. Only `value` leaves are evaluated here.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Term {
    Value { value: Value },
    Union { left: Box<Term>, right: Box<Term> },
    Intersection { left: Box<Term>, right: Box<Term> },
    Difference { left: Box<Term>, right: Box<Term> },
    Boundary { of: Box<Term> },
    Buffer { of: Box<Term>, metres: f64 },
    Densify { of: Box<Term>, segments: Value },
    Recast { of: Box<Term>, target: Value, via: Option<Value> },
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Hemisphere {
    North,
    South,
}

impl From<Hemisphere> for crate::utm::Hemisphere {
    fn from(value: Hemisphere) -> Self {
        match value {
            Hemisphere::North => Self::North,
            Hemisphere::South => Self::South,
        }
    }
}

/// A chart of the closed table.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Chart {
    Utm { zone: u8, hemisphere: Hemisphere },
    Ups { hemisphere: Hemisphere },
    Cube { face: u8 },
    Affine { matrix: [[f64; 3]; 2] },
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Forward,
    Inverse,
}

fn refused(message: impl std::fmt::Display) -> GeometryRefusal {
    crate::invalid(message)
}

/// A space of longitude/latitude ground positions: WGS84, or a sphere frame.
fn geographic(space: &GeometrySpace, operation: &str) -> Result<(), GeometryRefusal> {
    space.validate().map_err(crate::unsupported_space)?;
    if !measurement_step::geodesic(space.frame.is_geographic(), space.is_ground()) {
        return Err(crate::unsupported_space(format!("{operation} is defined on WGS84 or sphere XY positions")));
    }
    Ok(())
}

/// A value leaf, admitted in `space` at the large tier (generator operands
/// are values a caller already admitted).
fn leaf(space: &GeometrySpace, value: &Value, work: &mut GeometryWork) -> Result<crate::Geometry, GeometryRefusal> {
    let declaration = GeometryDeclaration::parse(space.clone(), "large").map_err(crate::unsupported_space)?;
    crate::admit_value_with_work(&Gv::from(value), &declaration, work)
}

/// The largest buffer distance in a term, in metres.
fn widest_buffer(term: &Term) -> f64 {
    match term {
        Term::Value { .. } => 0.0,
        Term::Buffer { of, metres } => metres.abs().max(widest_buffer(of)),
        Term::Union { left, right } | Term::Intersection { left, right } | Term::Difference { left, right } => {
            widest_buffer(left).max(widest_buffer(right))
        },
        Term::Boundary { of } | Term::Densify { of, .. } | Term::Recast { of, .. } => widest_buffer(of),
    }
}

/// The bound `relate` and `sep` realize an operand term within: half the
/// space's absolute distance band, so a separation read through it stays in
/// its band, widened for a buffer to four millionths of its distance (a few
/// thousand vertices a turn). Overlays and boundaries round by far less than
/// either.
fn operand_budget(space: &GeometrySpace, term: &Term) -> f64 {
    (space.numerics.distance_absolute_m.get() / 2.0).max(4e-6 * widest_buffer(term))
}

/// An operand of `relate` or `sep`: a value leaf, or a term realized within
/// `operand_budget` with what it created.
fn operand(space: &GeometrySpace, term: &Term, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    realize_term(space, term, operand_budget(space, term), Side::Nearest, work)
}

/// The least distance from a value to created pieces, 0 when the value
/// holds one of their ends.
fn clearance(space: &GeometrySpace, value: &crate::Geometry, created: &[(Pos, Pos)], work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    let pieces = crate::predicates::segments(value);
    let mut best = f64::INFINITY;
    for &z in created {
        let end = crate::Geometry::new(crate::Kind::Point, crate::Coords::Point(z.0), space.clone());
        if !value.is_empty() && crate::predicates::covered_by(&end, value, work)? {
            return Ok(0.0);
        }
        for &piece in &pieces {
            work.charge(1)?;
            best = best.min(crate::predicates::space_segment_distance(space, z, piece, best, work)?);
        }
    }
    Ok(best)
}

/// The bound and side rule `relate` reads a rounded operand by. `own` is
/// within δ of its exact term T, and the two are one set, with one interior,
/// boundary and exterior, outside the 2δ neighbourhood of what `own` created
/// (`Created`). When the other operand's exact set stays out of that
/// neighbourhood (its realization is clear of the created pieces by more than
/// 2δ, its own bound and the band), every cell the other's interior or
/// boundary enters is the realization's; and the cells of its exterior are
/// too, since next to each created piece both T and `own` have the same parts
/// (interior, boundary and exterior) inside that neighbourhood, unless
/// rounding collapsed a part of T, which is refused.
fn readable(space: &GeometrySpace, own: &Realized, other: &Realized, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
    match measurement_step::read_plan(own.deviation_m == 0.0, own.created.collapsed) {
        ReadPlan::Exact => return Ok(()),
        ReadPlan::Collapsed => return Err(refused(
            "rounding collapses a part of this term, so relate cannot read it exactly; realize it within a bound and relate its value",
        )),
        ReadPlan::CheckClearance => {}
    }
    let d = clearance(space, &other.geometry, &own.created.pieces, work)?;
    let band = space.numerics.distance_absolute_m.get() + space.numerics.distance_relative.get() * d;
    if d - band <= 2.0 * own.deviation_m + other.deviation_m {
        return Err(refused(format!(
            "the operands meet within {} m of a coordinate this term creates, so relate cannot read it exactly; realize it within a bound and relate its value",
            2.0 * own.deviation_m + other.deviation_m
        )));
    }
    Ok(())
}

/// `relate`: the exact DE-9IM matrix of two terms, read through their
/// realizations under the bound and side rule (`readable`).
fn relate(space: &GeometrySpace, left: &Term, right: &Term, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    let a = operand(space, left, work)?;
    let b = operand(space, right, work)?;
    readable(space, &a, &b, work)?;
    readable(space, &b, &a, work)?;
    Ok(Value::String(crate::topology::relation::matrix(&a.geometry, &b.geometry, work)?))
}

/// The area under the geodesic of `inverse` from `from`, in square metres:
/// the integral of the authalic zone area against longitude along it (the
/// counterclockwise area of the quadrilateral the geodesic, its endpoints'
/// meridians and the equator bound), by Gauss-Legendre quadrature over
/// panels of at most 100 km.
fn area_under(from: Pos, azimuth: f64, distance: f64, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    if distance == 0.0 {
        return Ok(0.0);
    }
    let panels = (distance / 100_000.0).ceil().max(1.0) as usize;
    work.charge(measurement_step::quadrature(panels, crate::geodesy::GAUSS.len()))?;
    let width = distance / panels as f64;
    let mut sum = 0.0;
    for panel in 0..panels {
        let middle = width * (panel as f64 + 0.5);
        for (node, weight) in crate::geodesy::GAUSS {
            let s = middle + node * width / 2.0;
            let at = crate::geodesy::direct(from[1], from[0], azimuth, s);
            let phi = at.lat2.to_radians();
            let cos = libm::cos(phi);
            if cos == 0.0 {
                continue;
            }
            let dlon = libm::sin(at.azi2.to_radians()) / (crate::geodesy::prime_vertical_radius(phi) * cos);
            sum += weight * width / 2.0 * crate::geodesy::zone_area_per_radian(phi) * dlon;
        }
    }
    Ok(sum)
}

fn finite(p: [f64; 2]) -> bool {
    let [first, second] = p;
    measurement_step::finite_pair(first.is_finite(), second.is_finite())
}

fn utm_position(zone: u8, hemisphere: Hemisphere, direction: Direction, p: Pos) -> Result<Pos, GeometryRefusal> {
    if !generator_step::zone_valid(zone) {
        return Err(refused("a UTM zone is 1 to 60"));
    }
    match direction {
        Direction::Forward => {
            crate::trajectory::validate_position(p)?;
            let projected = crate::utm::utm_forward(p, zone, hemisphere.into());
            Ok([projected.easting, projected.northing])
        },
        Direction::Inverse => {
            let projected = crate::utm::Projected { easting: p[0], northing: p[1] };
            Ok(crate::utm::utm_inverse(projected, zone, hemisphere.into()))
        },
    }
}

fn ups_position(hemisphere: Hemisphere, direction: Direction, p: Pos) -> Result<Pos, GeometryRefusal> {
    match direction {
        Direction::Forward => {
            crate::trajectory::validate_position(p)?;
            if generator_step::foreign_hemisphere(p[1] > 0.0, hemisphere == Hemisphere::North, p[1] == 0.0) {
                return Err(refused("a UPS chart sees its own hemisphere"));
            }
            let projected = crate::utm::ups_forward(p);
            Ok([projected.easting, projected.northing])
        },
        Direction::Inverse => {
            let projected = crate::utm::Projected { easting: p[0], northing: p[1] };
            Ok(crate::utm::ups_inverse(projected, hemisphere.into()))
        },
    }
}

fn cube_position(face: u8, direction: Direction, p: Pos) -> Result<Option<Pos>, GeometryRefusal> {
    if !generator_step::face_valid(face) {
        return Err(refused("a cube face is 0 to 5"));
    }
    match direction {
        Direction::Forward => cube_forward(face, p),
        Direction::Inverse => Ok(Some(crate::arcs::position(crate::cells::face_xyz(face, p[0], p[1])))),
    }
}

#[allow(clippy::indexing_slicing, reason = "An axis is below the three coordinates of a vector.")]
fn cube_forward(face: u8, p: Pos) -> Result<Option<Pos>, GeometryRefusal> {
    crate::trajectory::validate_position(p)?;
    let v = crate::arcs::direction(p);
    let (axis, along) = generator_step::face_axis(face);
    let outward = if along { v[axis] } else { -v[axis] };
    // A face sees the directions on its own side only.
    Ok((outward > 0.0).then(|| {
        let (u, w) = crate::cells::face_uv(face, v);
        [u, w]
    }))
}

fn affine_position(matrix: [[f64; 3]; 2], direction: Direction, p: Pos) -> Result<Pos, GeometryRefusal> {
    if !matrix.iter().flatten().all(|x| x.is_finite()) {
        return Err(refused("an affine chart's matrix is finite"));
    }
    let [[a, b, c], [d, e, f]] = matrix;
    match direction {
        Direction::Forward => Ok([a * p[0] + b * p[1] + c, d * p[0] + e * p[1] + f]),
        Direction::Inverse => {
            let det = a * e - b * d;
            if !measurement_step::invertible(det == 0.0, det.is_finite()) {
                return Err(refused("a singular affine chart has no inverse"));
            }
            let (x, y) = (p[0] - c, p[1] - f);
            Ok([(e * x - b * y) / det, (a * y - d * x) / det])
        },
    }
}

/// One finite position through a chart, or `None` where a cube face does not see it.
fn mapped(chart: Chart, direction: Direction, p: Pos) -> Result<Option<Pos>, GeometryRefusal> {
    match chart {
        Chart::Utm { zone, hemisphere } => utm_position(zone, hemisphere, direction, p).map(Some),
        Chart::Ups { hemisphere } => ups_position(hemisphere, direction, p).map(Some),
        Chart::Cube { face } => cube_position(face, direction, p),
        Chart::Affine { matrix } => affine_position(matrix, direction, p).map(Some),
    }
}

fn chart(chart: Chart, direction: Direction, positions: &[[f64; 2]], work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    work.charge(positions.len())?;
    let mut out = Vec::with_capacity(positions.len());
    for &p in positions {
        if !finite(p) {
            return Err(refused("a chart takes finite positions"));
        }
        let mapped = mapped(chart, direction, p)?;
        if mapped.is_some_and(|q| !finite(q)) {
            return Err(refused("the chart does not reach this position"));
        }
        out.push(mapped.map_or(Value::Null, |q| serde_json::json!(q)));
    }
    Ok(Value::Array(out))
}

/// One operand of `sep`: a term's realization, or the boundary of one (the
/// pieces of its areas' rings, else its lines' ends), with the bound δ it
/// realizes within.
fn sep_pieces(space: &GeometrySpace, term: &Term, work: &mut GeometryWork) -> Result<(crate::Geometry, Vec<(Pos, Pos)>, bool, f64), GeometryRefusal> {
    match term {
        Term::Boundary { of } => {
            let realized = operand(space, of, work)?;
            let pieces = boundary_pieces(&realized.geometry);
            Ok((realized.geometry, pieces, true, realized.deviation_m))
        },
        _ => {
            let realized = operand(space, term, work)?;
            let pieces = crate::predicates::segments(&realized.geometry);
            Ok((realized.geometry, pieces, false, realized.deviation_m))
        },
    }
}

fn boundary_pieces(geometry: &crate::Geometry) -> Vec<(Pos, Pos)> {
    use crate::{Coords, Kind};
    match (&geometry.coords, geometry.kind) {
        (Coords::Collection(members), _) => members.iter().flat_map(boundary_pieces).collect(),
        (_, Kind::Polygon | Kind::MultiPolygon) => crate::predicates::segments(geometry),
        (Coords::Points(line), Kind::LineString) if line.first() != line.last() => {
            line.first().into_iter().chain(line.last()).map(|p| (*p, *p)).collect()
        },
        (Coords::Lines(lines), Kind::MultiLineString) => lines
            .iter()
            .filter(|line| line.first() != line.last())
            .flat_map(|line| line.first().into_iter().chain(line.last()).map(|p| (*p, *p)))
            .collect(),
        _ => vec![],
    }
}

/// The position at parameter `t` of a kernel piece: along the great
/// elliptic arc (the auxiliary sphere's great circle) in WGS84 and the great
/// circle of a sphere frame, which is the same curve, the straight line in a
/// Cartesian frame.
pub(crate) fn along(space: &GeometrySpace, piece: (Pos, Pos), t: f64) -> Pos {
    match measurement_step::piece_end(t <= 0.0, piece.0 == piece.1, t >= 1.0) {
        PieceEnd::Start => return piece.0,
        PieceEnd::Finish => return piece.1,
        PieceEnd::Interior => {}
    }
    match space.frame {
        // One longitude/latitude curve in both geographic frames.
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => crate::arcs::position(
            crate::arcs::interpolate(
                crate::arcs::direction(piece.0),
                crate::arcs::direction(piece.1),
                t,
            ),
        ),
        CoordinateFrame::Cartesian { .. } => crate::point_along(piece.0, piece.1, t),
    }
}

/// The parameter in [0, 1] minimizing `f`, by golden-section search.
fn golden(mut f: impl FnMut(f64) -> Result<f64, GeometryRefusal>) -> Result<(f64, f64), GeometryRefusal> {
    const R: f64 = 0.618_033_988_749_894_9;
    let (mut lo, mut hi) = (0.0_f64, 1.0_f64);
    let (mut x1, mut x2) = (hi - R * (hi - lo), lo + R * (hi - lo));
    let (mut f1, mut f2) = (f(x1)?, f(x2)?);
    for _ in 0..measurement_step::rounds() {
        if f1 <= f2 {
            hi = x2;
            x2 = x1;
            f2 = f1;
            x1 = hi - R * (hi - lo);
            f1 = f(x1)?;
        } else {
            lo = x1;
            x1 = x2;
            f1 = f2;
            x2 = lo + R * (hi - lo);
            f2 = f(x2)?;
        }
    }
    let mut best = if f1 <= f2 { (x1, f1) } else { (x2, f2) };
    for t in [0.0, 1.0] {
        let value = f(t)?;
        if value < best.1 {
            best = (t, value);
        }
    }
    Ok(best)
}

fn cartesian_witness(
    space: &GeometrySpace,
    unit: f64,
    a: (Pos, Pos),
    b: (Pos, Pos),
) -> Result<(Pos, Pos, f64), GeometryRefusal> {
    let largest = [a.0[0], a.0[1], a.1[0], a.1[1], b.0[0], b.0[1], b.1[0], b.1[1]]
        .into_iter()
        .fold(0.0_f64, |most, value| most.max(value.abs()));
    let (scale, unscale) = if largest > 1e300 { (0.25, 4.0) } else { (1.0, 1.0) };
    let sa = ([a.0[0] * scale, a.0[1] * scale], [a.1[0] * scale, a.1[1] * scale]);
    let sb = ([b.0[0] * scale, b.0[1] * scale], [b.1[0] * scale, b.1[1] * scale]);
    let inner = |s: f64| -> Result<(f64, f64), GeometryRefusal> {
        let p = along(space, sa, s);
        golden(|t| {
            let q = along(space, sb, t);
            Ok(libm::hypot(p[0] - q[0], p[1] - q[1]))
        })
    };
    let (s, _) = golden(|s| inner(s).map(|(_, d)| d))?;
    let (t, d) = inner(s)?;
    let unscaled = |piece: (Pos, Pos), scaled: (Pos, Pos), u: f64| {
        match measurement_step::piece_end(u <= 0.0, piece.0 == piece.1, u >= 1.0) {
            PieceEnd::Start => piece.0,
            PieceEnd::Finish => piece.1,
            PieceEnd::Interior => {
                let p = along(space, scaled, u);
                [p[0] * unscale, p[1] * unscale]
            },
        }
    };
    Ok((unscaled(a, sa, s), unscaled(b, sb, t), d * unit * unscale))
}

/// The closest pair of positions on two pieces.
fn witness(space: &GeometrySpace, a: (Pos, Pos), b: (Pos, Pos), work: &mut GeometryWork) -> Result<(Pos, Pos, f64), GeometryRefusal> {
    work.charge(measurement_step::witness_work())?;
    if !space.is_ground() {
        return Err(crate::invalid("Point coordinates require their declared dimensions"));
    }
    match &space.frame {
        CoordinateFrame::Cartesian { unit, .. } => cartesian_witness(space, unit.metres_per_unit.get(), a, b),
        CoordinateFrame::Wgs84Sphere { radius_m } => {
            let inner = |s: f64| -> Result<(f64, f64), GeometryRefusal> {
                let p = along(space, a, s);
                golden(|t| Ok(crate::sphere::angle(p, along(space, b, t))))
            };
            let (s, _) = golden(|s| inner(s).map(|(_, d)| d))?;
            let (t, angle) = inner(s)?;
            Ok((along(space, a, s), along(space, b, t), radius_m.get() * angle))
        },
        CoordinateFrame::Wgs84 => {
            let inner = |s: f64| -> Result<(f64, f64), GeometryRefusal> {
                let p = along(space, a, s);
                golden(|t| crate::predicates::space_point_distance(space, p, along(space, b, t)))
            };
            let (s, _) = golden(|s| inner(s).map(|(_, d)| d))?;
            let (t, d) = inner(s)?;
            Ok((along(space, a, s), along(space, b, t), d))
        },
    }
}

type Piece = (Pos, Pos);

/// A vertex of one of two values that the other covers.
fn shared_vertex(space: &GeometrySpace, a: &crate::Geometry, b: &crate::Geometry, work: &mut GeometryWork) -> Result<Option<Pos>, GeometryRefusal> {
    for (own, other) in [(a, b), (b, a)] {
        for piece in crate::predicates::segments(own) {
            let point = crate::Geometry::new(crate::Kind::Point, crate::Coords::Point(piece.0), space.clone());
            if crate::predicates::covered_by(&point, other, work)? {
                return Ok(Some(piece.0));
            }
        }
    }
    Ok(None)
}

/// The closest pair of pieces and their distance.
fn closest_pieces(space: &GeometrySpace, a: &[Piece], b: &[Piece], work: &mut GeometryWork) -> Result<Option<(Piece, Piece, f64)>, GeometryRefusal> {
    let mut best: Option<(Piece, Piece, f64)> = None;
    for &p in a {
        for &q in b {
            work.charge(1)?;
            let bound = best.map_or(f64::INFINITY, |(_, _, d)| d);
            let d = crate::predicates::space_segment_distance(space, p, q, bound, work)?;
            if d < bound {
                best = Some((p, q, d));
            }
        }
    }
    Ok(best)
}

/// `sep`: the infimum of distance between two sets and a pair attaining it,
/// or null when either is empty. Zero is decided by the exact topology. A
/// term that creates coordinates is read through its realization: the
/// separation is 1-Lipschitz in Hausdorff distance, so the answer is within
/// `deviation_m`, the operands' bounds summed (0 when both are exact), of
/// the terms' separation, and the witnesses lie on the realizations.
fn sep(space: &GeometrySpace, left: &Term, right: &Term, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    if !space.is_ground() {
        return Err(crate::invalid("Point coordinates require their declared dimensions"));
    }
    let (a, a_pieces, a_boundary, a_deviation) = sep_pieces(space, left, work)?;
    let (b, b_pieces, b_boundary, b_deviation) = sep_pieces(space, right, work)?;
    if generator_step::nothing_between(a_pieces.len(), b_pieces.len()) {
        return Ok(Value::Null);
    }
    let deviation = a_deviation + b_deviation;
    // A shared position: a vertex of one the other covers, else the closest
    // pair of their pieces (which then meet).
    if generator_step::may_share(a_boundary, b_boundary)
        && crate::predicates::intersects(&a, &b, work)?
        && let Some(at) = shared_vertex(space, &a, &b, work)?
    {
        return Ok(serde_json::json!({ "distance_m": 0.0, "witness": [at, at], "deviation_m": deviation }));
    }
    let Some((p, q, distance)) = closest_pieces(space, &a_pieces, &b_pieces, work)? else {
        return Err(crate::invalid("Distance exceeds the numerical domain"));
    };
    let (x, y, _) = witness(space, p, q, work)?;
    Ok(serde_json::json!({ "distance_m": distance, "witness": [x, y], "deviation_m": deviation }))
}

/// A realized term: its admitted value (in the large tier until the reply
/// admits it at the request's), the Hausdorff bound it meets, the sides it
/// holds (both when exact; `nearest` always) and what it created. An overlay
/// leaves out a part that rounds to nothing, and its bound is then at least
/// that part's width.
struct Realized {
    geometry: crate::Geometry,
    deviation_m: f64,
    outer: bool,
    inner: bool,
    created: Created,
}

impl Realized {
    fn exact(geometry: crate::Geometry) -> Self {
        Self { geometry, deviation_m: 0.0, outer: true, inner: true, created: Created::default() }
    }

    /// A value rounded by `deviation_m`, which holds the nearest side only
    /// unless it is exact.
    fn rounded(geometry: crate::Geometry, deviation_m: f64, created: Created) -> Self {
        let exact = deviation_m == 0.0;
        Self { geometry, deviation_m, outer: exact, inner: exact, created }
    }

    /// A re-expression rounded by `deviation_m`: every edge may move, so
    /// every piece is created.
    fn reexpressed(geometry: crate::Geometry, deviation_m: f64) -> Self {
        let created = Created {
            pieces: if deviation_m > 0.0 { crate::predicates::segments(&geometry) } else { Vec::new() },
            collapsed: false,
        };
        Self::rounded(geometry, deviation_m, created)
    }

    fn holds(&self, side: Side) -> bool {
        generator_step::holds_side(self.outer, self.inner, side)
    }
}

/// Which dimensions a value's non-empty members have: (points, lines, areas).
fn dimensions(geometry: &crate::Geometry) -> (bool, bool, bool) {
    use crate::{Coords, Kind};
    if let Coords::Collection(members) = &geometry.coords {
        return members.iter().map(dimensions).fold((false, false, false), generator_step::joined_dimensions);
    }
    generator_step::own_dimensions(
        matches!(geometry.kind, Kind::Point | Kind::MultiPoint),
        matches!(geometry.kind, Kind::LineString | Kind::MultiLineString),
        matches!(geometry.kind, Kind::Polygon | Kind::MultiPolygon),
        geometry.position_count(),
    )
}

use crate::overlay::construct;

fn empty_geometry(space: &GeometrySpace) -> crate::Geometry {
    crate::Geometry::new(crate::Kind::GeometryCollection, crate::Coords::Collection(Vec::new()), space.clone())
}

/// The points that an odd number of a line's directions leave.
fn line_boundary(space: &GeometrySpace, geometry: &crate::Geometry, work: &mut GeometryWork) -> Result<crate::Geometry, GeometryRefusal> {
    let ends = crate::topology::relation::line_ends(geometry, work)?;
    Ok(if ends.is_empty() {
        empty_geometry(space)
    } else {
        crate::Geometry::new(
            crate::Kind::MultiPoint,
            crate::Coords::MultiPoint(ends.into_iter().map(Some).collect()),
            space.clone(),
        )
    })
}

/// The exposed pieces of areas joined into lines, with the rounding they report.
struct Outline<'a> {
    frame: &'a CoordinateFrame,
    chains: Vec<Vec<Pos>>,
    rounding: f64,
    created: Created,
}

impl Outline<'_> {
    fn meets(&self, p: Pos, q: Pos) -> bool {
        crate::overlay::key(self.frame, p) == crate::overlay::key(self.frame, q)
    }

    fn add(&mut self, start: Pos, end: Pos, rounding_error_m: f64) {
        let rounded = rounding_error_m > 0.0;
        if rounded {
            self.created.pieces.push((start, end));
        }
        if self.meets(start, end) {
            self.created.collapsed |= rounded;
            self.rounding = self.rounding.max(2.0 * rounding_error_m);
            return;
        }
        self.rounding = self.rounding.max(rounding_error_m);
        self.join(start, end);
    }

    /// Goes on from the last chain where the piece starts at its end, else starts a chain.
    fn join(&mut self, start: Pos, end: Pos) {
        let goes_on = self.chains.last().and_then(|chain| chain.last()).is_some_and(|p| self.meets(*p, start));
        match self.chains.last_mut() {
            Some(chain) if goes_on => chain.push(end),
            _ => self.chains.push(vec![start, end]),
        }
    }
}

fn area_boundary(space: &GeometrySpace, geometry: &crate::Geometry, work: &mut GeometryWork) -> Result<(crate::Geometry, f64, Created), GeometryRefusal> {
    let mut outline = Outline { frame: &space.frame, chains: Vec::new(), rounding: 0.0, created: Created::default() };
    crate::topology::visit_boundary(geometry, &[geometry], crate::topology::BoundaryDomain::Areas, work, &mut |piece, work| {
        work.allocate(std::mem::size_of::<Pos>())?;
        outline.add(piece.start, piece.end, piece.rounding_error_m);
        Ok(false)
    })?;
    let Outline { mut chains, rounding, created, .. } = outline;
    if generator_step::boundary_vanished(chains.len(), created.collapsed) {
        return Err(refused("realize: the whole boundary is shorter than its coordinates' rounding, so no value writes it"));
    }
    let value = if chains.is_empty() {
        empty_geometry(space)
    } else if chains.len() == 1 && let Some(one) = chains.pop() {
        crate::Geometry::new(crate::Kind::LineString, crate::Coords::Points(one), space.clone())
    } else {
        crate::Geometry::new(crate::Kind::MultiLineString, crate::Coords::Lines(chains), space.clone())
    };
    Ok((value, rounding, created))
}

/// The topological boundary of an admitted value, and the rounding it
/// reports. Points have none; a line's is the points that an odd number of
/// its directions leave, however often a piece is written; areas' is the
/// exposed boundary of their union, cut where edges cross (each crossing
/// rounded to binary64) and joined into lines. A cut along the antimeridian
/// is interior and no part of it.
pub(crate) fn boundary(space: &GeometrySpace, geometry: &crate::Geometry, work: &mut GeometryWork) -> Result<(crate::Geometry, f64, Created), GeometryRefusal> {
    let (points, lines, areas) = dimensions(geometry);
    let (candidate, rounding, created) = match generator_step::boundary_kind(points, lines, areas) {
        BoundaryKind::Empty => (empty_geometry(space), 0.0, Created::default()),
        BoundaryKind::LineEnds => (line_boundary(space, geometry, work)?, 0.0, Created::default()),
        BoundaryKind::AreaEdges => area_boundary(space, geometry, work)?,
        BoundaryKind::Mixed => return Err(refused("realize: boundary takes points, lines or areas, not a mix of dimensions")),
    };
    work.allocate(candidate.retained_bytes())?;
    let declaration = GeometryDeclaration::parse(space.clone(), "large").map_err(crate::unsupported_space)?;
    let admitted = crate::admit_value_with_work(&Gv::from(&candidate), &declaration, work)?;
    Ok((admitted, rounding, created))
}

/// The space a realized term lands in: its operands' space, except a
/// `densify` (another edge model) or a `recast` (its target).
fn term_space(space: &GeometrySpace, term: &Term) -> Result<GeometrySpace, GeometryRefusal> {
    Ok(match term {
        Term::Densify { of, segments } => {
            let mut target = term_space(space, of)?;
            target.segments = serde_json::from_value(segments.clone()).map_err(crate::invalid)?;
            target
        },
        Term::Recast { target, .. } => serde_json::from_value(target.clone()).map_err(crate::invalid)?,
        Term::Value { .. } => space.clone(),
        Term::Union { left, .. } | Term::Intersection { left, .. } | Term::Difference { left, .. } => term_space(space, left)?,
        Term::Boundary { of } | Term::Buffer { of, .. } => term_space(space, of)?,
    })
}

/// An operand an overlay, recast or densification reads exactly: a rounded
/// operand has no bound through them.
fn exact_operand(realized: &Realized, what: &str) -> Result<(), GeometryRefusal> {
    if realized.deviation_m > 0.0 {
        return Err(refused(format!("realize: a {what} of a rounded term has no bound from it; realize the term and {what} its value")));
    }
    Ok(())
}

/// One position through a chart, in the units of the spaces it joins.
fn chart_position(c: Chart, direction: Direction, source: &GeometrySpace, target: &GeometrySpace, p: Pos, work: &mut GeometryWork) -> Result<Pos, GeometryRefusal> {
    let metres = |space: &GeometrySpace| match &space.frame {
        CoordinateFrame::Cartesian { unit, .. } => unit.metres_per_unit.get(),
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => 1.0,
    };
    let projected = matches!(c, Chart::Utm { .. } | Chart::Ups { .. });
    let input = if generator_step::rescales(projected, direction == Direction::Inverse) { p.map(|x| x * metres(source)) } else { p };
    let answer = chart(c, direction, &[input], work)?;
    let Some(q) = answer.get(0).and_then(Value::as_array).and_then(|q| Some([q.first()?.as_f64()?, q.get(1)?.as_f64()?])) else {
        return Err(refused("realize: a recast position lies outside its chart"));
    };
    Ok(if generator_step::rescales(projected, direction == Direction::Forward) { q.map(|x| x / metres(target)) } else { q })
}

/// A recast that names no chart.
fn recast_chartless(source: &GeometrySpace, target: &GeometrySpace, of: &crate::Geometry, budget: f64, work: &mut GeometryWork) -> Result<(crate::Geometry, f64), GeometryRefusal> {
    let both_geographic = measurement_step::geographic_pair(source.frame.is_geographic(), target.frame.is_geographic());
    match generator_step::chartless(source == target, both_geographic, source.frame == target.frame) {
        Chartless::Same => Ok((of.clone(), 0.0)),
        Chartless::Reread => {
            // WGS84 and its sphere readings share coordinates and edge
            // curves (`SegmentModel::GreatCircle`): the same positions name
            // the same set, in the target's metric.
            let mut geometry = of.clone();
            geometry.space = target.clone();
            Ok((geometry, 0.0))
        },
        Chartless::NeedsChart => Err(crate::unsupported_space("a recast between frames names a chart")),
        Chartless::Reexpress => crate::offset::reexpress(source, target, of, &mut |p, _| Ok(p), budget, 0.0, work),
    }
}

/// The direction in which a chart leads from `source` to `target`.
fn chart_direction(c: Chart, source: &GeometrySpace, target: &GeometrySpace) -> Result<Direction, GeometryRefusal> {
    let affine = matches!(c, Chart::Affine { .. });
    match generator_step::chart_route(affine, source.frame.is_geographic(), target.frame.is_geographic()) {
        Some(true) => Ok(Direction::Forward),
        Some(false) => Ok(Direction::Inverse),
        None if affine => Err(crate::unsupported_space("an affine chart joins Cartesian frames")),
        None => Err(crate::unsupported_space("a UTM, UPS or cube chart joins WGS84 (or a sphere reading of it) and a Cartesian frame")),
    }
}

/// The map's own error: the projection series, else binary64 rounding.
fn chart_error(c: Chart, target: &GeometrySpace, largest: f64) -> f64 {
    let unit = match &target.frame {
        CoordinateFrame::Cartesian { unit, .. } => Some(unit),
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => None,
    };
    match measurement_step::metric_error(unit, matches!(c, Chart::Utm { .. } | Chart::Ups { .. })) {
        Some(unit) => 4.0 * f64::EPSILON * largest.max(1.0) * unit.metres_per_unit.get(),
        None => 1e-6,
    }
}

/// `recast`: re-express a value of `source` in `target` through a chart
/// (forward from WGS84, inverse into it, an affine map between Cartesian
/// frames), or without one between equal frames.
fn recast(source: &GeometrySpace, target: &GeometrySpace, via: Option<&Value>, of: &crate::Geometry, budget: f64, work: &mut GeometryWork) -> Result<(crate::Geometry, f64), GeometryRefusal> {
    target.validate().map_err(crate::unsupported_space)?;
    let Some(via) = via.filter(|via| !via.is_null()) else {
        return recast_chartless(source, target, of, budget, work);
    };
    let c: Chart = serde_json::from_value(via.clone()).map_err(crate::invalid)?;
    let direction = chart_direction(c, source, target)?;
    let mut largest = 0.0_f64;
    let (source_space, target_space) = (source.clone(), target.clone());
    let mut map = |p: Pos, work: &mut GeometryWork| {
        let q = chart_position(c, direction, &source_space, &target_space, p, work)?;
        largest = largest.max(q[0].abs()).max(q[1].abs());
        Ok(q)
    };
    let (geometry, deviation) = crate::offset::reexpress(source, target, of, &mut map, budget, 0.0, work)?;
    let deviation = deviation + chart_error(c, target, largest);
    if deviation > budget {
        return Err(crate::offset::bound_refusal(format!("the recast value is within {deviation} m, beyond the bound of {budget} m")));
    }
    Ok((geometry, deviation))
}

fn realize_union(space: &GeometrySpace, left: &Term, right: &Term, budget: f64, side: Side, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    // The union of sets within δ of two sets is within δ of theirs,
    // on the side both hold.
    let (a, b) = (realize_term(space, left, budget, side, work)?, realize_term(space, right, budget, side, work)?);
    let geometry = crate::union::reduce([a.geometry, b.geometry], &term_space(space, left)?, work)?;
    let mut created = a.created;
    created.extend(b.created);
    let (outer, inner) = generator_step::union_sides((a.outer, a.inner), (b.outer, b.inner));
    Ok(Realized {
        geometry,
        deviation_m: a.deviation_m.max(b.deviation_m),
        outer,
        inner,
        created,
    })
}

fn realize_overlay(space: &GeometrySpace, left: &Term, right: &Term, operation: Overlay, budget: f64, side: Side, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    let a = realize_term(space, left, budget, side, work)?;
    let right_side = generator_step::right_side(side, operation == Overlay::Difference);
    let b = realize_term(space, right, budget, right_side, work)?;
    exact_operand(&a, "overlay")?;
    exact_operand(&b, "overlay")?;
    if a.geometry.space != b.geometry.space {
        return Err(crate::unsupported_space("an overlay's operands are in one space"));
    }
    let target = a.geometry.space.clone();
    let (value, deviation_m, created) = crate::overlay::overlay(&target, &a.geometry, &b.geometry, operation, work)?;
    Ok(Realized::rounded(construct(&target, value, work)?, deviation_m, created))
}

fn realize_boundary(space: &GeometrySpace, of: &Term, budget: f64, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    let of = realize_term(space, of, budget, Side::Nearest, work)?;
    if of.deviation_m > 0.0 {
        // A boundary is not bounded by its set's Hausdorff bound.
        return Err(refused("realize: the boundary of a rounded term has no bound from it; realize the term itself"));
    }
    let target = of.geometry.space.clone();
    let (geometry, deviation_m, created) = boundary(&target, &of.geometry, work)?;
    Ok(Realized::rounded(geometry, deviation_m, created))
}

fn realize_buffer(space: &GeometrySpace, of: &Term, metres: f64, budget: f64, side: Side, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    // A buffer is 1-Lipschitz in Hausdorff distance and monotone, so
    // its operand's bound and side carry through it.
    let of = realize_term(space, of, budget, side, work)?;
    let target = of.geometry.space.clone();
    let (geometry, own, mut created) = crate::offset::buffer(&target, &of.geometry, metres, budget - of.deviation_m, side, work)?;
    let curved = own > 0.0;
    created.extend(of.created);
    Ok(Realized {
        geometry,
        deviation_m: of.deviation_m + own,
        outer: generator_step::buffer_side(of.outer, curved, side == Side::Outer),
        inner: generator_step::buffer_side(of.inner, curved, side == Side::Inner),
        created,
    })
}

fn realize_densify(space: &GeometrySpace, of: &Term, target: &GeometrySpace, budget: f64, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    let of = realize_term(space, of, budget, Side::Nearest, work)?;
    exact_operand(&of, "densification")?;
    if target.frame.is_geographic() && target.validate().is_err() {
        // Each geographic frame has one edge model, and both models
        // name the same curve: a change of model is a change of
        // frame, which `recast` makes exactly.
        return Err(crate::unsupported_space(
            "great_elliptic edges belong to WGS84 and great_circle edges to a wgs84_sphere frame; recast between them",
        ));
    }
    target.validate().map_err(crate::unsupported_space)?;
    if *target == of.geometry.space {
        return Ok(of);
    }
    let source = of.geometry.space.clone();
    let (geometry, deviation_m) = crate::offset::reexpress(&source, target, &of.geometry, &mut |p, _| Ok(p), budget, 0.0, work)?;
    Ok(Realized::reexpressed(geometry, deviation_m))
}

fn realize_recast(space: &GeometrySpace, of: &Term, target: &GeometrySpace, via: Option<&Value>, budget: f64, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    let of = realize_term(space, of, budget, Side::Nearest, work)?;
    exact_operand(&of, "recast")?;
    let source = of.geometry.space.clone();
    let (geometry, deviation_m) = recast(&source, target, via, &of.geometry, budget, work)?;
    Ok(Realized::reexpressed(geometry, deviation_m))
}

/// Realize a term: evaluate it to an admitted value, the Hausdorff bound to
/// its exact set that the value meets (within `budget`), and the sides it
/// holds. `side` is the side the caller needs, so a construction that can
/// hold it does (a buffer), and a difference asks its right operand for the
/// opposite side.
fn realize_term(space: &GeometrySpace, term: &Term, budget: f64, side: Side, work: &mut GeometryWork) -> Result<Realized, GeometryRefusal> {
    match term {
        Term::Value { value } => Ok(Realized::exact(leaf(space, value, work)?)),
        Term::Union { left, right } => realize_union(space, left, right, budget, side, work),
        Term::Intersection { left, right } => realize_overlay(space, left, right, Overlay::Intersection, budget, side, work),
        Term::Difference { left, right } => realize_overlay(space, left, right, Overlay::Difference, budget, side, work),
        Term::Boundary { of } => realize_boundary(space, of, budget, work),
        Term::Buffer { of, metres } => realize_buffer(space, of, *metres, budget, side, work),
        Term::Densify { of, .. } => realize_densify(space, of, &term_space(space, term)?, budget, work),
        Term::Recast { of, via, .. } => realize_recast(space, of, &term_space(space, term)?, via.as_ref(), budget, work),
    }
}

fn realize(space: &GeometrySpace, term: &Term, size: &str, max_deviation_m: f64, side: &str, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    space.validate().map_err(crate::unsupported_space)?;
    if !measurement_step::deviation(max_deviation_m.is_finite(), max_deviation_m >= 0.0) {
        return Err(refused("A deviation bound is finite and non-negative metres"));
    }
    let Some(wanted) = Side::parse(side) else {
        return Err(refused("A realized side is outer, inner or nearest"));
    };
    let realized = realize_term(space, term, max_deviation_m, wanted, work)?;
    if realized.deviation_m > max_deviation_m {
        return Err(crate::offset::bound_refusal(format!(
            "the realized value is within {} m of the term, beyond the bound of {max_deviation_m} m",
            realized.deviation_m
        )));
    }
    if !realized.holds(wanted) {
        return Err(crate::offset::bound_refusal(format!("a rounded value holds the nearest side only, not {side}")));
    }
    // The reply admits the value at the request's tier, in its own space.
    let declaration = GeometryDeclaration::parse(realized.geometry.space.clone(), size).map_err(crate::unsupported_space)?;
    let json: Value = serde_json::from_str(&realized.geometry.js_json()).map_err(crate::invalid)?;
    crate::admit_value_with_work(&Gv::from(&json), &declaration, work)?;
    Ok(serde_json::json!({ "value": json, "deviation_m": realized.deviation_m, "side": side }))
}

/// The geodesic inverse problem, with the area under the geodesic.
fn inverse(space: &GeometrySpace, from: Pos, to: Pos, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    geographic(space, "inverse")?;
    crate::trajectory::validate_position(from)?;
    crate::trajectory::validate_position(to)?;
    work.charge(1)?;
    if let Some(radius) = space.frame.sphere_radius_m() {
        // The sphere's geodesic is the great-circle edge, so the area
        // under it is that edge's zone integral.
        let (sigma, azi1, azi2) = crate::sphere::inverse(from, to);
        let (area, _) = crate::measure::arc_zone(&space.frame, from, to, work)?;
        return Ok(serde_json::json!({
            "distance_m": radius * sigma,
            "azimuth_from_degrees": azi1,
            "azimuth_to_degrees": azi2,
            "area_under_m2": area,
        }));
    }
    let solved = crate::geodesy::inverse(from[1], from[0], to[1], to[0]);
    let area = area_under(from, solved.azi1, solved.s12, work)?;
    Ok(serde_json::json!({
        "distance_m": solved.s12,
        "azimuth_from_degrees": solved.azi1,
        "azimuth_to_degrees": solved.azi2,
        "area_under_m2": area,
    }))
}

/// The geodesic direct problem.
fn direct(space: &GeometrySpace, from: Pos, azimuth_degrees: f64, distance_m: f64, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    geographic(space, "direct")?;
    crate::trajectory::validate_position(from)?;
    if !finite([azimuth_degrees, distance_m]) {
        return Err(refused("an azimuth and a distance are finite numbers"));
    }
    work.charge(1)?;
    if let Some(radius) = space.frame.sphere_radius_m() {
        let (to, _) = crate::sphere::direct(from, azimuth_degrees, distance_m / radius);
        return Ok(serde_json::json!(to));
    }
    let to = crate::geodesy::direct(from[1], from[0], azimuth_degrees, distance_m);
    Ok(serde_json::json!([to.lon2, to.lat2]))
}

/// Positions through a chart. Each but the affine one joins a geographic space.
fn chart_in(space: &GeometrySpace, c: Chart, direction: Direction, positions: &[Pos], work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    space.validate().map_err(crate::unsupported_space)?;
    if !matches!(c, Chart::Affine { .. }) {
        geographic(space, "chart")?;
    }
    chart(c, direction, positions, work)
}

fn evaluate(request: GeneratorRequest, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    match request {
        GeneratorRequest::Relate { space, left, right, .. } => {
            space.validate().map_err(crate::unsupported_space)?;
            relate(&space, &left, &right, work)
        },
        GeneratorRequest::Inverse { space, from, to, .. } => inverse(&space, from, to, work),
        GeneratorRequest::Direct { space, from, azimuth_degrees, distance_m, .. } => {
            direct(&space, from, azimuth_degrees, distance_m, work)
        },
        GeneratorRequest::Chart { space, chart: c, direction, positions, .. } => {
            chart_in(&space, c, direction, &positions, work)
        },
        GeneratorRequest::Sep { space, left, right, .. } => {
            space.validate().map_err(crate::unsupported_space)?;
            sep(&space, &left, &right, work)
        },
        GeneratorRequest::Realize { space, term, size, max_deviation_m, side, .. } => {
            realize(&space, &term, &size, max_deviation_m, &side, work)
        },
    }
}

/// Answer one generator request: `{ value, usage }` or `{ refusal, usage }`.
pub fn invoke(input: Value) -> Value {
    let request = match serde_json::from_value::<GeneratorRequest>(input) {
        Ok(request) => request,
        Err(error) => return reply(Err(crate::invalid(error)), GeometryWork::with_limits(0, 0).usage()),
    };
    let limits = match &request {
        GeneratorRequest::Relate { limits, .. }
        | GeneratorRequest::Inverse { limits, .. }
        | GeneratorRequest::Direct { limits, .. }
        | GeneratorRequest::Sep { limits, .. }
        | GeneratorRequest::Chart { limits, .. }
        | GeneratorRequest::Realize { limits, .. } => *limits,
    };
    let mut work = GeometryLimits::start(limits);
    let result = evaluate(request, &mut work);
    reply(result, work.usage())
}

#[cfg(test)]
#[path = "generator_tests.rs"]
mod tests;
