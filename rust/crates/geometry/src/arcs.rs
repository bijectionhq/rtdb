//! Exact predicates for great elliptic arcs on the WGS84 ellipsoid.
//!
//! An edge is the shorter arc of the curve where the ellipsoid meets the plane
//! through its centre and both vertices. Scaling z by a/b maps the ellipsoid
//! to a sphere and keeps planes through the origin, so every such edge is a
//! great-circle arc on that auxiliary sphere, where a vertex sits at its
//! reduced latitude: tan β = (1 − f) tan φ.
//!
//! A vertex is the homogeneous direction (cos λ, sin λ, (1 − f) tan φ), or
//! (0, 0, ±1) at a pole. Orientation is invariant under positive scaling, and
//! this form keeps vertices on one meridian, and on the equator, exactly
//! coplanar. Predicates follow S2 (Apache-2.0): a binary64 filter, exact
//! rational arithmetic, and symbolic perturbation, so only equal vertices are
//! degenerate.
//!
//! A Cartesian frame embeds (x, y) as the direction (x, y, 1): every vertex
//! lies in one open hemisphere, where the arc between two directions is the
//! plane's straight segment, so the same predicates decide planar topology.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arc_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owners;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod point;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod seam;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod signs;

use std::borrow::Cow;

use num_traits::{
    Signed,
    ToPrimitive,
    Zero,
};

pub(crate) use crate::boxes::turns;
use crate::{
    exact::{
        self,
        Rational,
    },
    extent_step,
    geodesy,
    spatial_tree::PackedBoxes,
    vector::{cross, dot},
    CoordinateFrame,
    GeometryRefusal,
    GeometryWork,
    Pos,
    Rel,
    TOLERANCE,
};

pub use point::Vector;
use point::VertexChain;
pub(crate) type Exact = [Rational; 3];

const F1: f64 = 1.0 - geodesy::FLATTENING;
const NORTH: Vector = [0.0, 0.0, 1.0];
const SOUTH: Vector = [0.0, 0.0, -1.0];
/// The Cartesian plane's point at infinity along +x, outside every ring.
const EAST: Vector = [1.0, 0.0, 0.0];

/// The canonical auxiliary-sphere direction of a geodetic position, in degrees.
pub fn direction(p: Pos) -> Vector {
    if p[1] == 90.0 {
        return [0.0, 0.0, 1.0];
    }
    if p[1] == -90.0 {
        return [0.0, 0.0, -1.0];
    }
    let (sin_lon, cos_lon) = geodesy::sincosd(p[0]);
    let (sin_lat, cos_lat) = geodesy::sincosd(p[1]);
    // Adding zero turns -0 into +0, so equal positions compare equal.
    [cos_lon + 0.0, sin_lon + 0.0, F1 * (sin_lat / cos_lat) + 0.0]
}

/// The geodetic position, in degrees, of an auxiliary-sphere direction.
pub fn position(v: Vector) -> Pos {
    let horizontal = libm::hypot(v[0], v[1]);
    if horizontal == 0.0 {
        return [0.0, 90.0_f64.copysign(v[2])];
    }
    // tan φ = tan β / (1 − f), with tan β = z / horizontal.
    [
        libm::atan2(v[1], v[0]).to_degrees(),
        libm::atan2(v[2] / F1, horizontal).to_degrees(),
    ]
}

/// The vertex of a position in its frame. A WGS84 latitude beyond a pole
/// names the pole; a longitude names its turn, so ±180 are one meridian.
pub(crate) fn embed(frame: &CoordinateFrame, p: Pos) -> Vector {
    match frame {
        // A sphere frame's great circle through (cos λ, sin λ, tan φ) is the
        // auxiliary sphere's through the z-scaled direction: one curve, so
        // one embedding decides both frames' topology.
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => {
            direction([p[0], p[1].clamp(-90.0, 90.0)])
        },
        CoordinateFrame::Cartesian { .. } => [p[0] + 0.0, p[1] + 0.0, 1.0],
    }
}

/// The identity of an embedded vertex, independent of signed zero.
pub(crate) fn vertex_key(vertex: Vector) -> [u64; 3] {
    vertex.map(|x| (x + 0.0).to_bits())
}

/// The metres an auxiliary-sphere radian spans at most in a geographic
/// frame: the semi-major axis on WGS84; on a sphere of radius R, R stretched
/// by the z-scaling between the two directions (at most 1 / (1 − f)²).
pub(crate) fn radian_metres(frame: &CoordinateFrame) -> f64 {
    match frame {
        CoordinateFrame::Wgs84Sphere { radius_m } => radius_m.get() / (F1 * F1),
        CoordinateFrame::Wgs84 | CoordinateFrame::Cartesian { .. } => geodesy::SEMI_MAJOR_AXIS_METRES,
    }
}

/// The frame coordinates of a direction, rounded: for bounds and output.
pub(crate) fn coordinates(geographic: bool, v: Vector) -> Pos {
    if geographic {
        position(v)
    } else {
        [v[0] / v[2], v[1] / v[2]]
    }
}

fn norm(a: Vector) -> f64 {
    libm::hypot(libm::hypot(a[0], a[1]), a[2])
}

fn signum(value: &Rational) -> i8 {
    if value.is_positive() {
        1
    } else if value.is_negative() {
        -1
    } else {
        0
    }
}

fn exact_cross(a: &Exact, b: &Exact) -> Exact {
    [
        &a[1] * &b[2] - &a[2] * &b[1],
        &a[2] * &b[0] - &a[0] * &b[2],
        &a[0] * &b[1] - &a[1] * &b[0],
    ]
}

fn exact_dot(a: &Exact, b: &Exact) -> Rational {
    &a[0] * &b[0] + &a[1] * &b[1] + &a[2] * &b[2]
}

#[cfg(test)]
fn exact_vectors(
    vectors: &[Vector],
    work: &mut GeometryWork,
) -> Result<Vec<Exact>, GeometryRefusal> {
    vectors.iter().map(|v| exact::binary64(*v, work)).collect()
}

fn values<'a>(vectors: &[&'a Exact]) -> Vec<&'a Rational> {
    vectors.iter().flat_map(|v| v.iter()).collect()
}

fn dyadic_scale(v: Exact) -> Exact {
    let shift = v.iter().map(|value| value.denom().bits() - 1).fold(0, u64::max);
    let integers = v.map(|value| value.numer() << (shift - (value.denom().bits() - 1)));
    let common = integers.iter().filter_map(|value| value.trailing_zeros()).fold(u64::MAX, u64::min);
    let common = if common == u64::MAX { 0 } else { common };
    integers.map(|value| Rational::from_integer(value >> common))
}

/// The same direction scaled to a primitive integer vector when its
/// coordinates are dyadic, as every construction from binary64 vertices is:
/// scaling never moves a direction, and integers keep sums from growing.
fn primitive(v: Exact) -> Exact {
    let dyadic = v.iter().all(|value| {
        let denom = value.denom();
        arc_step::is_dyadic_denom(denom.trailing_zeros(), denom.bits())
    });
    if !dyadic || v.iter().all(Zero::is_zero) {
        return v;
    }
    dyadic_scale(v)
}

fn approx_of_exact(v: &Exact) -> Vector {
    let largest = v.iter().map(Signed::abs).max();
    let Some(largest) = largest.filter(|value| !value.is_zero()) else {
        return [0.0, 0.0, 0.0];
    };
    [0, 1, 2].map(|i| match (&v[i] / &largest).to_f64() {
        Some(value) => value,
        None => f64::NAN,
    })
}

fn is_well_filtered(approx: Vector, v: &Exact) -> bool {
    (0..3).all(|i| {
        approx[i].is_finite()
            && (approx[i] == 0.0) == v[i].is_zero()
            && (approx[i] == 0.0 || approx[i].abs() >= 1e-290)
    })
}

/// A [`point::Point`] whose exact coordinates are rational numbers.
pub(crate) type Point = point::Point<Rational>;

impl Point {
    pub(crate) fn exact(v: Exact, work: &mut GeometryWork) -> Result<Self, GeometryRefusal> {
        let v = exact::arithmetic(work, &values(&[&v]), || primitive(v.clone()))?;
        work.allocate(v.iter().map(exact::bytes).sum())?;
        // Scaled by its largest coordinate, the approximation never leaves
        // binary64's range, whatever the integers' size.
        let approx = exact::arithmetic(work, &values(&[&v]), || approx_of_exact(&v))?;
        let filtered = is_well_filtered(approx, &v);
        Ok(Self {
            approx,
            exact: Some(Box::new(v)),
            filtered,
        })
    }

    pub(crate) fn approx(&self) -> Vector {
        self.approx
    }

    /// The binary64 vertex this point is, when it is one.
    pub(crate) fn as_vertex(&self) -> Option<Vector> {
        self.exact.is_none().then_some(self.approx)
    }

    pub(crate) fn value(&self, work: &mut GeometryWork) -> Result<Cow<'_, Exact>, GeometryRefusal> {
        match &self.exact {
            Some(value) => Ok(Cow::Borrowed(value.as_ref())),
            None => Ok(Cow::Owned(exact::binary64(self.approx, work)?)),
        }
    }
}

/// The sign of det[a, b, c] from binary64 arithmetic, or 0 when rounding
/// could have changed it.
fn triage(a: Vector, b: Vector, c: Vector, ulps: f64) -> i8 {
    let bc = cross(b, c);
    let det = a[0] * bc[0] + a[1] * bc[1] + a[2] * bc[2];
    // Each term carries two rounded products and their difference; 8 units in
    // the last place of the absolute terms bound the total error.
    let magnitude = a[0].abs() * ((b[1] * c[2]).abs() + (b[2] * c[1]).abs())
        + a[1].abs() * ((b[2] * c[0]).abs() + (b[0] * c[2]).abs())
        + a[2].abs() * ((b[0] * c[1]).abs() + (b[1] * c[0]).abs());
    if magnitude <= 1e-280 || !magnitude.is_finite() {
        return 0;
    }
    // A product of two factors that underflows is off by an absolute amount,
    // which a huge first factor makes visible.
    let underflow = 1e-321 * (a[0].abs() + a[1].abs() + a[2].abs());
    let error = ulps * f64::EPSILON * magnitude + underflow;
    if det > error {
        1
    } else if det < -error {
        -1
    } else {
        0
    }
}

fn filter(a: &Point, b: &Point, c: &Point) -> i8 {
    if !(a.filtered && b.filtered && c.filtered) {
        return 0;
    }
    // A rounded construction moves each factor by an ulp: three more per term.
    let ulps = f64::from(arc_step::triage_ulps_code(
        a.exact.is_none() && b.exact.is_none() && c.exact.is_none(),
    ));
    triage(a.approx, b.approx, c.approx, ulps)
}

/// Whether two points are the same vector, exactly.
fn same(a: &Point, b: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    if a.approx != b.approx {
        return Ok(false);
    }
    if a.exact.is_none() && b.exact.is_none() {
        return Ok(true);
    }
    work.scoped(|work| Ok(a.value(work)? == b.value(work)?))
}

fn coincide_approx_far(a: &Point, b: &Point) -> bool {
    let (x, y) = (a.approx, b.approx);
    a.filtered && b.filtered && (norm(cross(x, y)) > 1e-9 * norm(x) * norm(y) || dot(x, y) <= 0.0)
}

/// Whether two points name one direction, whatever their lengths.
pub(crate) fn coincide(
    a: &Point,
    b: &Point,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    if same(a, b, work)? {
        return Ok(true);
    }
    if (a.exact.is_none() && b.exact.is_none()) || coincide_approx_far(a, b) {
        return Ok(false);
    }
    work.scoped(|work| {
        let (x, y) = (a.value(work)?, b.value(work)?);
        exact::arithmetic(work, &values(&[&x, &y]), || {
            exact_cross(&x, &y).iter().all(Zero::is_zero) && exact_dot(&x, &y).is_positive()
        })
    })
}

/// Whether a and b are antipodal: opposite directions, exactly.
fn opposite(a: &Point, b: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    if a.filtered && b.filtered && dot(a.approx, b.approx) >= 0.0 {
        return Ok(false);
    }
    work.scoped(|work| {
        let (x, y) = (a.value(work)?, b.value(work)?);
        exact::arithmetic(work, &values(&[&x, &y]), || {
            exact_cross(&x, &y).iter().all(Zero::is_zero) && exact_dot(&x, &y).is_negative()
        })
    })
}

fn antipodal(a: Vector, b: Vector, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    opposite(&Point::vertex(a), &Point::vertex(b), work)
}

/// The exact sign of det[a, b, c]: 0 whenever the three are coplanar.
fn coplanar_sign(
    a: &Point,
    b: &Point,
    c: &Point,
    work: &mut GeometryWork,
) -> Result<i8, GeometryRefusal> {
    work.charge(1)?;
    let fast = filter(a, b, c);
    if fast != 0 {
        return Ok(fast);
    }
    if same(a, b, work)? || same(b, c, work)? || same(c, a, work)? {
        return Ok(0);
    }
    work.scoped(|work| {
        let (a, b, c) = (a.value(work)?, b.value(work)?, c.value(work)?);
        exact::arithmetic(work, &values(&[&a, &b, &c]), || {
            signum(&exact_dot(&a, &exact_cross(&b, &c)))
        })
    })
}

/// Whether c lies on the great circle through a and b, exactly.
pub(crate) fn coplanar(
    a: &Point,
    b: &Point,
    c: &Point,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    Ok(coplanar_sign(a, b, c, work)? == 0)
}

/// The exact sign of det[a, b, c]: 0 whenever the three directions are
/// coplanar.
pub fn exact_sign(
    a: Vector,
    b: Vector,
    c: Vector,
    work: &mut GeometryWork,
) -> Result<i8, GeometryRefusal> {
    coplanar_sign(
        &Point::vertex(a),
        &Point::vertex(b),
        &Point::vertex(c),
        work,
    )
}

/// Whether the arc a-b falls (+1) or climbs (-1) at the given meridian, exactly.
/// This is the negative sign of the z component of the tangent (a × b) × at.
pub(crate) fn descent(a: Vector, b: Vector, at: Vector, work: &mut GeometryWork) -> Result<i8, GeometryRefusal> {
    work.charge(1)?;
    let n = cross(a, b);
    let value = at[0] * n[1] - at[1] * n[0];
    let size = at[0].abs() * ((a[2] * b[0]).abs() + (a[0] * b[2]).abs())
        + at[1].abs() * ((a[1] * b[2]).abs() + (a[2] * b[1]).abs());
    // Two rounded products, their difference, a product and a difference.
    if size > 1e-280 && value.abs() > 8.0 * f64::EPSILON * size {
        return Ok(if value > 0.0 { 1 } else { -1 });
    }
    work.scoped(|work| {
        let (a, b, at) = (exact::binary64(a, work)?, exact::binary64(b, work)?, exact::binary64(at, work)?);
        exact::arithmetic(work, &values(&[&a, &b, &at]), || {
            let n = exact_cross(&a, &b);
            signum(&(&at[0] * &n[1] - &at[1] * &n[0]))
        })
    })
}

/// How a stands to b along `axis` in the gnomonic projection about `centre`,
/// exactly, for a and b in the open hemisphere of `centre`: the sign of
/// (axis · a)(centre · b) − (axis · b)(centre · a). It is computed from the
/// vectors of [`exact_sign`], so an order by two axes of a right-handed basis
/// and the turns that `exact_sign` finds never disagree.
pub(crate) fn gnomonic_order(
    axis: Vector,
    centre: Vector,
    a: Vector,
    b: Vector,
    work: &mut GeometryWork,
) -> Result<std::cmp::Ordering, GeometryRefusal> {
    work.charge(1)?;
    if a == b {
        return Ok(std::cmp::Ordering::Equal);
    }
    let extent = |x: Vector, y: Vector| (x[0] * y[0]).abs() + (x[1] * y[1]).abs() + (x[2] * y[2]).abs();
    let value = dot(axis, a) * dot(centre, b) - dot(axis, b) * dot(centre, a);
    let size = extent(axis, a) * extent(centre, b) + extent(axis, b) * extent(centre, a);
    // Two products of rounded dot products and their difference stay within
    // eight half units in the last place of the absolute terms.
    if size > 1e-280 && size.is_finite() && value.abs() > 8.0 * f64::EPSILON * size {
        return Ok(value.total_cmp(&0.0));
    }
    work.scoped(|work| {
        let (axis, centre) = (exact::binary64(axis, work)?, exact::binary64(centre, work)?);
        let (a, b) = (exact::binary64(a, work)?, exact::binary64(b, work)?);
        exact::arithmetic(work, &values(&[&axis, &centre, &a, &b]), || {
            let ahead = exact_dot(&axis, &a) * exact_dot(&centre, &b);
            let behind = exact_dot(&axis, &b) * exact_dot(&centre, &a);
            ahead.cmp(&behind)
        })
    })
}

/// How the highest point of the great circle through a and b stands to the
/// parallel whose directions have the third coordinate `height`, exactly. The
/// lowest point stands to `-height` the other way round.
pub(crate) fn summit(a: Vector, b: Vector, height: f64, work: &mut GeometryWork) -> Result<std::cmp::Ordering, GeometryRefusal> {
    work.charge(1)?;
    if height < 0.0 {
        return Ok(std::cmp::Ordering::Greater);
    }
    let n = cross(a, b);
    let square = |x: f64| x * x;
    let value = square(n[0]) + square(n[1]) - square(height * n[2]);
    let size = square((a[1] * b[2]).abs() + (a[2] * b[1]).abs())
        + square((a[2] * b[0]).abs() + (a[0] * b[2]).abs())
        + square(height * ((a[0] * b[1]).abs() + (a[1] * b[0]).abs()));
    // Each square holds a normal's coordinate off by three halves of a unit
    // in the last place of its terms, twice, and two more roundings.
    if size > 1e-280 && size.is_finite() && value.abs() > 16.0 * f64::EPSILON * size {
        return Ok(value.total_cmp(&0.0));
    }
    work.scoped(|work| {
        let (a, b, height) = (exact::binary64(a, work)?, exact::binary64(b, work)?, exact::binary64([height; 3], work)?);
        exact::arithmetic(work, &values(&[&a, &b, &height]), || {
            let [x, y, z] = exact_cross(&a, &b);
            let z = z * &height[0];
            (&x * &x + &y * &y).cmp(&(&z * &z))
        })
    })
}

/// S2's symbolic perturbation of det[a, b, c] for exactly coplanar a < b < c,
/// with b × c exact: each vertex moves by an infinitesimal that depends on its
/// lexicographic rank, so the first non-zero term decides.
fn perturbed(a: &Exact, b: &Exact, c: &Exact, bc: &Exact) -> i8 {
    let terms: [&dyn Fn() -> i8; 13] = [
        &|| signum(&bc[2]),
        &|| signum(&bc[1]),
        &|| signum(&bc[0]),
        &|| signum(&(&c[0] * &a[1] - &c[1] * &a[0])),
        &|| signum(&c[0]),
        &|| -signum(&c[1]),
        &|| signum(&(&c[2] * &a[0] - &c[0] * &a[2])),
        &|| signum(&c[2]),
        &|| signum(&(&a[0] * &b[1] - &a[1] * &b[0])),
        &|| -signum(&b[0]),
        &|| signum(&b[1]),
        &|| signum(&a[0]),
        &|| 1,
    ];
    terms
        .iter()
        .map(|term| term())
        .find(|sign| *sign != 0)
        .unwrap_or(1)
}

fn sort3_exact(points: &mut [Exact; 3]) -> i8 {
    let lt01 = points[1] < points[0];
    if lt01 { points.swap(0, 1); }
    let lt12 = points[2] < points[1];
    if lt12 { points.swap(1, 2); }
    let lt01_after = points[1] < points[0];
    if lt01_after { points.swap(0, 1); }
    arc_step::sort3_parity(lt01, lt12, lt01_after)
}

/// The perturbed orientation of three points: 0 only when two are equal.
pub(crate) fn orient(
    a: &Point,
    b: &Point,
    c: &Point,
    work: &mut GeometryWork,
) -> Result<i8, GeometryRefusal> {
    work.charge(1)?;
    let fast = filter(a, b, c);
    if fast != 0 {
        return Ok(fast);
    }
    if same(a, b, work)? || same(b, c, work)? || same(c, a, work)? {
        return Ok(0);
    }
    work.scoped(|work| {
        let mut points = [
            a.value(work)?.into_owned(),
            b.value(work)?.into_owned(),
            c.value(work)?.into_owned(),
        ];
        let parity = sort3_exact(&mut points);
        let [a, b, c] = points;
        let sign = exact::arithmetic(work, &values(&[&a, &b, &c]), || {
            let bc = exact_cross(&b, &c);
            match signum(&exact_dot(&a, &bc)) {
                0 => perturbed(&a, &b, &c, &bc),
                sign => sign,
            }
        })?;
        Ok(parity * sign)
    })
}

/// The orientation of a, b, c: +1 when c lies left of the arc from a to b
/// (counterclockwise seen from outside), −1 when right. Symbolic perturbation
/// decides coplanar triples, so the result is 0 only when two are equal.
pub fn sign(
    a: Vector,
    b: Vector,
    c: Vector,
    work: &mut GeometryWork,
) -> Result<i8, GeometryRefusal> {
    orient(
        &Point::vertex(a),
        &Point::vertex(b),
        &Point::vertex(c),
        work,
    )
}

fn orient_ops<'w>() -> signs::OrientOps<
    impl Fn(&'w mut GeometryWork, &Point, &Point) -> Result<(&'w mut GeometryWork, bool), GeometryRefusal>,
    impl Fn(&'w mut GeometryWork, &Point, &Point) -> Result<(&'w mut GeometryWork, bool), GeometryRefusal>,
    impl Fn(&'w mut GeometryWork, &Point, &Point) -> Result<(&'w mut GeometryWork, bool), GeometryRefusal>,
    impl Fn(&'w mut GeometryWork, &Point, &Point, &Point) -> Result<(&'w mut GeometryWork, i8), GeometryRefusal>,
    impl Fn(&'w mut GeometryWork, &Point, &Point, &Point) -> Result<(&'w mut GeometryWork, i8), GeometryRefusal>,
    impl Fn(&'w mut GeometryWork, &Point, &Point, &Point) -> Result<(&'w mut GeometryWork, bool), GeometryRefusal>,
    impl Fn(&Point) -> Point,
    impl Fn(&'w mut GeometryWork, &Point, &Point, &Point, &Point) -> Result<(&'w mut GeometryWork, Point), GeometryRefusal>,
> {
    signs::OrientOps {
        same: |w: &'w mut GeometryWork, a: &Point, b: &Point| { let r = same(a, b, w)?; Ok((w, r)) },
        coincide: |w: &'w mut GeometryWork, a: &Point, b: &Point| { let r = coincide(a, b, w)?; Ok((w, r)) },
        opposite: |w: &'w mut GeometryWork, a: &Point, b: &Point| { let r = opposite(a, b, w)?; Ok((w, r)) },
        orient: |w: &'w mut GeometryWork, a: &Point, b: &Point, c: &Point| { let r = orient(a, b, c, w)?; Ok((w, r)) },
        coplanar_sign: |w: &'w mut GeometryWork, a: &Point, b: &Point, c: &Point| { let r = coplanar_sign(a, b, c, w)?; Ok((w, r)) },
        contains: |w: &'w mut GeometryWork, p: &Point, a: &Point, b: &Point| { let r = contains(p, a, b, w)?; Ok((w, r)) },
        fixed_direction: |p: &Point| ortho(p),
        crossing_point: |w: &'w mut GeometryWork, a: &Point, b: &Point, c: &Point, d: &Point| {
            let r = crossing_point(a, b, c, d, w)?;
            Ok((w, r))
        },
    }
}

/// Whether the arc ab crosses the arc cd at a point interior to both: +1 when
/// it does, 0 when a vertex of one equals a vertex of the other, −1 otherwise.
pub fn crossing_sign(
    a: Vector,
    b: Vector,
    c: Vector,
    d: Vector,
    work: &mut GeometryWork,
) -> Result<i8, GeometryRefusal> {
    let ops = orient_ops();
    let (_, sign) = signs::crossing(
        &Point::vertex(a),
        &Point::vertex(b),
        &Point::vertex(c),
        &Point::vertex(d),
        work,
        &ops,
    )?;
    Ok(sign)
}

/// A direction orthogonal to `a`, fixed by `a` alone (S2's `Ortho`).
fn ortho(a: &Point) -> Point {
    let a = a.approx;
    let largest = (0..3)
        .max_by(|i, j| a[*i].abs().total_cmp(&a[*j].abs()))
        .unwrap_or(2);
    let mut temp = [0.012, 0.0053, 0.00457];
    temp[arc_step::ortho_axis_slot(largest)] = 1.0;
    Point::vertex(cross(a, temp))
}

/// Whether p lies on the closed minor arc ab, exactly, at any scale. A
/// degenerate or antipodal ab contains only its own vertices.
pub(crate) fn contains(
    p: &Point,
    a: &Point,
    b: &Point,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    if same(p, a, work)? || same(p, b, work)? {
        return Ok(true);
    }
    if coplanar_sign(a, b, p, work)? != 0 {
        return Ok(false);
    }
    // On the great circle, p lies on the closed minor arc when neither a→p
    // nor p→b turns against a→b.
    work.scoped(|work| {
        let (p, a, b) = (p.value(work)?, a.value(work)?, b.value(work)?);
        exact::arithmetic(work, &values(&[&p, &a, &b]), || {
            let normal = exact_cross(&a, &b);
            !normal.iter().all(Zero::is_zero)
                && !exact_dot(&exact_cross(&a, &p), &normal).is_negative()
                && !exact_dot(&exact_cross(&p, &b), &normal).is_negative()
        })
    })
}

/// Whether p lies on the closed minor arc ab, exactly. a and b must not be
/// equal or antipodal.
pub fn on_arc(
    p: Vector,
    a: Vector,
    b: Vector,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    contains(
        &Point::vertex(p),
        &Point::vertex(a),
        &Point::vertex(b),
        work,
    )
}

/// The exact direction where arc ab properly crosses arc cd: the cross
/// product of their planes' normals, oriented onto ab.
fn crossing_point(
    a: &Point,
    b: &Point,
    c: &Point,
    d: &Point,
    work: &mut GeometryWork,
) -> Result<Point, GeometryRefusal> {
    let x = work.scoped(|work| {
        let (a, b, c, d) = (
            a.value(work)?,
            b.value(work)?,
            c.value(work)?,
            d.value(work)?,
        );
        exact::arithmetic(work, &values(&[&a, &b, &c, &d]), || {
            let normal = exact_cross(&a, &b);
            let x = exact_cross(&normal, &exact_cross(&c, &d));
            if exact_dot(&exact_cross(&a, &x), &normal).is_negative() {
                x.map(|value| -value)
            } else {
                x
            }
        })
    })?;
    Point::exact(x, work)
}

/// The points where the closed arcs ab and cd meet: a proper crossing, the
/// vertices of one on the other, or the ends of a shared stretch.
pub(crate) fn meet(
    a: &Point,
    b: &Point,
    c: &Point,
    d: &Point,
    work: &mut GeometryWork,
) -> Result<Vec<Point>, GeometryRefusal> {
    work.charge(4)?;
    let ops = orient_ops();
    let (_, found) = signs::meet(a, b, c, d, work, &ops)?;
    Ok(found
        .into_iter()
        .map(|entry| match entry {
            signs::MeetPoint::A => a.clone(),
            signs::MeetPoint::B => b.clone(),
            signs::MeetPoint::C => c.clone(),
            signs::MeetPoint::D => d.clone(),
            signs::MeetPoint::Crossing(p) => p,
        })
        .collect())
}

/// Points on arc ab, each with a payload, ordered from a by a key that
/// rises with the angle from a whatever a point's length. Points naming a
/// are dropped, and at one direction a vertex is kept over a construction.
pub(crate) fn order_along<T>(
    a: &Point,
    b: &Point,
    points: Vec<(Point, T)>,
    work: &mut GeometryWork,
) -> Result<Vec<(Point, T)>, GeometryRefusal> {
    work.scoped(|work| {
        let (start, end) = (a.value(work)?.into_owned(), b.value(work)?.into_owned());
        let normal = exact::arithmetic(work, &values(&[&start, &end]), || {
            exact_cross(&start, &end)
        })?;
        work.allocate(points.len().saturating_mul(256))?;
        let mut keyed = Vec::with_capacity(points.len());
        for (p, payload) in points {
            let key = work.scoped(|work| {
                let value = p.value(work)?.into_owned();
                exact::arithmetic(work, &values(&[&start, &normal, &value]), || {
                    let turn = exact_dot(&exact_cross(&start, &value), &normal);
                    // −cot θ / |n| rises with θ across (0, π).
                    (!turn.is_zero()).then(|| -exact_dot(&start, &value) / turn)
                })
            })?;
            if let Some(key) = key {
                work.allocate(exact::bytes(&key))?;
                keyed.push((key, p, payload));
            }
        }
        work.charge(
            keyed
                .len()
                .saturating_mul(keyed.len().max(2).ilog2() as usize + 1)
                .saturating_mul(8),
        )?;
        keyed.sort_by(|x, y| {
            x.0.cmp(&y.0)
                .then_with(|| y.1.exact.is_none().cmp(&x.1.exact.is_none()))
        });
        keyed.dedup_by(|later, earlier| later.0 == earlier.0);
        Ok(keyed.into_iter().map(|(_, p, payload)| (p, payload)).collect())
    })
}

/// `2^exponent` as a rational.
fn power_of_two(exponent: i64) -> Rational {
    let one = Rational::from_integer(1.into());
    let magnitude = one.numer() << exponent.unsigned_abs();
    if exponent >= 0 {
        Rational::from_integer(magnitude)
    } else {
        Rational::new(1.into(), magnitude)
    }
}

/// About the binary exponent of a point's largest coordinate.
fn exponent(p: &Point) -> i64 {
    match &p.exact {
        Some(v) => v
            .iter()
            .filter(|value| !value.is_zero())
            .map(|value| value.numer().bits() as i64 - value.denom().bits() as i64)
            .max()
            .unwrap_or(0),
        None => {
            let largest = p.approx.iter().fold(0.0_f64, |m, value| m.max(value.abs()));
            if largest.is_finite() && largest > 0.0 {
                libm::ilogb(largest) as i64
            } else {
                0
            }
        },
    }
}

/// A point strictly between two distinct, non-antipodal directions on the
/// arc joining them: their sum, scaled to comparable lengths.
pub(crate) fn between(
    a: &Point,
    b: &Point,
    work: &mut GeometryWork,
) -> Result<Point, GeometryRefusal> {
    let shift = arc_step::shift_clamp(exponent(a) - exponent(b));
    let sum = work.scoped(|work| {
        let (x, y) = (a.value(work)?, b.value(work)?);
        exact::arithmetic(work, &values(&[&x, &y]), || {
            let factor = power_of_two(shift);
            [0, 1, 2].map(|i| &x[i] + &y[i] * &factor)
        })
    })?;
    Point::exact(sum, work)
}

/// The left normal of arc ab where the sphere meets the plane it bounds:
/// the plane's normal on the sphere, the in-plane perpendicular (with no
/// homogeneous part) in a Cartesian frame.
pub(crate) fn left_normal(
    geographic: bool,
    a: &Point,
    b: &Point,
    work: &mut GeometryWork,
) -> Result<Exact, GeometryRefusal> {
    let (a, b) = (a.value(work)?, b.value(work)?);
    exact::arithmetic(work, &values(&[&a, &b]), || {
        if geographic {
            exact_cross(&a, &b)
        } else {
            // For (x, y, w) vertices: (w·a − w'·b) rotated a quarter turn left.
            let dx = &b[0] * &a[2] - &a[0] * &b[2];
            let dy = &b[1] * &a[2] - &a[1] * &b[2];
            [-dy, dx, Rational::zero()]
        }
    })
}

/// The direction leaving p towards q along their arc, as a vector to add to
/// p: tangent on the sphere, and with no homogeneous part in a plane.
pub(crate) fn heading(
    geographic: bool,
    p: &Point,
    q: &Point,
    work: &mut GeometryWork,
) -> Result<Exact, GeometryRefusal> {
    let (p, q) = (p.value(work)?, q.value(work)?);
    exact::arithmetic(work, &values(&[&p, &q]), || {
        let (scale, back) = if geographic {
            (exact_dot(&p, &p), exact_dot(&p, &q))
        } else {
            (p[2].clone(), q[2].clone())
        };
        [0, 1, 2].map(|i| &q[i] * &scale - &p[i] * &back)
    })
}

fn exact_magnitude(v: &Exact) -> f64 {
    v.iter()
        .map(|value| match value.abs().to_f64() { Some(x) => x, None => f64::INFINITY })
        .fold(0.0, f64::max)
}

/// The far end of a short probe from p along `heading`: about a
/// sixty-fourth of a radian on the sphere, of a unit in a plane.
pub(crate) fn probe_end(
    geographic: bool,
    p: &Point,
    heading: &Exact,
    work: &mut GeometryWork,
) -> Result<Point, GeometryRefusal> {
    let end = work.scoped(|work| {
        let p = p.value(work)?;
        // p·2^k + heading moves by |heading| / (2^k |p|): pick k for 1/64.
        let denom = if geographic {
            exact_magnitude(&p)
        } else {
            match p[2].abs().to_f64() { Some(x) => x, None => f64::INFINITY }
        };
        let reach = exact_magnitude(heading) / denom;
        let shift = if reach.is_finite() && reach > 0.0 {
            arc_step::shift_clamp(libm::ilogb(reach) as i64 + 7)
        } else {
            0
        };
        exact::arithmetic(work, &values(&[&p, heading]), || {
            let factor = power_of_two(shift);
            [0, 1, 2].map(|i| &p[i] * &factor + &heading[i])
        })
    })?;
    Point::exact(end, work)
}

fn snap_geographic(frame: &CoordinateFrame, approx: Vector) -> Result<(Pos, f64), GeometryRefusal> {
    let rounded = position(approx);
    let back = direction(rounded);
    let (x, y) = (norm(approx), norm(back));
    let chord = norm([0, 1, 2].map(|i| approx[i] / x - back[i] / y));
    let error = (chord * (1.0 + 1e-12) + 16.0 * f64::EPSILON) * radian_metres(frame);
    if !rounded.iter().all(|v| v.is_finite()) || !error.is_finite() {
        return Err(crate::invalid("Arrangement exceeds the numerical domain"));
    }
    Ok((rounded, error))
}

fn rational_round_error(value: &Rational, rounded: f64) -> f64 {
    match Rational::from_float(rounded) {
        Some(raw) if raw == *value => 0.0,
        Some(raw) => {
            let delta = match (value - raw).abs().to_f64() { Some(x) => x, None => f64::INFINITY };
            delta.max(f64::from_bits(1)) * 2.0
        },
        None => f64::INFINITY,
    }
}

fn snap_cartesian(
    p: &Point,
    metres_per_unit: f64,
    work: &mut GeometryWork,
) -> Result<(Pos, f64), GeometryRefusal> {
    let (rounded, error) = work.scoped(|work| {
        let value = p.value(work)?;
        exact::arithmetic(work, &values(&[&value]), || {
            let point = [&value[0] / &value[2], &value[1] / &value[2]];
            let rounded = point.each_ref().map(|v| match v.to_f64() { Some(x) => x, None => f64::INFINITY });
            let error: f64 = point.iter().zip(rounded).map(|(v, r)| rational_round_error(v, r)).sum();
            (rounded, error)
        })
    })?;
    let error = error * metres_per_unit;
    if !rounded.iter().all(|v| v.is_finite()) || !error.is_finite() {
        return Err(crate::invalid("Arrangement exceeds the numerical domain"));
    }
    Ok((rounded, error))
}

/// The rounded frame coordinates of a construction and their distance from
/// it, in metres: a radian on the auxiliary sphere spans at most a metres.
pub(crate) fn snap(
    frame: &CoordinateFrame,
    p: &Point,
    work: &mut GeometryWork,
) -> Result<(Pos, f64), GeometryRefusal> {
    match frame {
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => {
            snap_geographic(frame, p.approx)
        },
        CoordinateFrame::Cartesian { unit, .. } => {
            snap_cartesian(p, unit.metres_per_unit.get(), work)
        },
    }
}

/// The exact frame coordinates of a Cartesian point.
pub(crate) fn planar(
    p: &Point,
    work: &mut GeometryWork,
) -> Result<[Rational; 2], GeometryRefusal> {
    let value = p.value(work)?;
    exact::arithmetic(work, &values(&[&value]), || {
        [&value[0] / &value[2], &value[1] / &value[2]]
    })
}

/// The fraction of the arc from a to b at p on it: the angle on the
/// auxiliary sphere, the distance along a planar segment.
pub(crate) fn fraction(
    geographic: bool,
    a: &Point,
    b: &Point,
    p: &Point,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    if same(p, a, work)? {
        return Ok(0.0);
    }
    if same(p, b, work)? {
        return Ok(1.0);
    }
    if geographic {
        let angle = |x: Vector, y: Vector| libm::atan2(norm(cross(x, y)), dot(x, y));
        let unit = |v: Vector| {
            let length = norm(v);
            v.map(|value| value / length)
        };
        let (a, b, p) = (unit(a.approx), unit(b.approx), unit(p.approx));
        return Ok((angle(a, p) / angle(a, b)).clamp(0.0, 1.0));
    }
    work.scoped(|work| {
        let (a, b, p) = (planar(a, work)?, planar(b, work)?, planar(p, work)?);
        exact::arithmetic(work, &[&a[0], &a[1], &b[0], &b[1], &p[0], &p[1]], || {
            let d = [&b[0] - &a[0], &b[1] - &a[1]];
            let t = ((&p[0] - &a[0]) * &d[0] + (&p[1] - &a[1]) * &d[1])
                / (&d[0] * &d[0] + &d[1] * &d[1]);
            t.to_f64().unwrap_or(0.0).clamp(0.0, 1.0)
        })
    })
}

/// How far, in degrees, rounding can lower an arc's highest point.
/// The cross product has length sin(ω), small both near zero and near π.
/// Only on the acute side does a small sine also bound the bulge above the ends.
fn plane_rounding(a: Vector, b: Vector) -> f64 {
    let (na, nb) = (norm(a), norm(b));
    let scale = na * nb;
    if scale == 0.0 { return 180.0; }
    let d = norm(arc_normal(a, b)) / scale;
    let acute = dot(a, b) > 0.0;
    if d == 0.0 {
        return if acute { 0.0 } else { 180.0 };
    }
    let mut pad = 8.0 * f64::EPSILON / d;
    if acute {
        let axis = (libm::hypot(a[0], a[1]) / na).min(libm::hypot(b[0], b[1]) / nb);
        if axis > 0.0 {
            pad = pad.min(d * d / axis);
        }
    }
    pad.to_degrees().min(180.0)
}

/// How much the angle of `nearest_on_arc` can exceed the true one, in radians.
/// Normalizing the plane amplifies errors by 1 / sin(ω).
pub(crate) fn nearest_rounding(arc: f64) -> f64 {
    let sine = libm::sin(arc);
    if arc >= std::f64::consts::PI || sine <= 8.0 * f64::EPSILON {
        std::f64::consts::PI
    } else {
        8.0 * f64::EPSILON / sine
    }
}

/// A conservative longitude/latitude (or x/y) box of the arc between two
/// directions, padded by TOLERANCE and by the rounding of its plane:
/// `arc_bounds`, so a WGS84 arc's poleward bulge is inside and east may pass
/// 180 across the seam. One reaching near a pole spans every
/// longitude, since a rounded direction's longitude is unreliable there.
pub(crate) fn arc_box(geographic: bool, a: Vector, b: Vector) -> [f64; 4] {
    let (p, q) = (coordinates(geographic, a), coordinates(geographic, b));
    if !geographic {
        // A rounded construction is off by ulps of its own coordinates.
        let pad = |x: f64, y: f64| 1e-12 * x.abs().max(y.abs());
        let (dx, dy) = (pad(p[0], q[0]), pad(p[1], q[1]));
        let bounds = crate::edge_box(&(p, q));
        return [bounds[0] - dx, bounds[1] - dy, bounds[2] + dx, bounds[3] + dy];
    }
    // Reconstructing the plane from rounded longitudes and latitudes can
    // change it substantially for almost antipodal ends.
    let (south, north) = arc_pole_extrema(a, b, p[1].min(q[1]), p[1].max(q[1]));
    let pad = TOLERANCE + plane_rounding(a, b);
    let (south, north) = ((south - pad).max(-90.0), (north + pad).min(90.0));
    // Either longitude interval is possible if the difference rounds to a half turn.
    let (west, east) = arc_lon_bounds(p, q, a, b);
    let half_turn = ((east - west) - 180.0).abs() <= TOLERANCE;
    if arc_step::arc_box_spans_world(north >= 89.99, south <= -89.99, half_turn || east - west >= 360.0) {
        return [-180.0 - TOLERANCE, south, 180.0 + TOLERANCE, north];
    }
    [west - TOLERANCE, south, east + TOLERANCE, north]
}

/// The box of an edge between two positions of a frame.
pub(crate) fn edge_bounds(frame: &CoordinateFrame, p: Pos, q: Pos) -> [f64; 4] {
    match frame {
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => {
            arc_box(true, embed(frame, p), embed(frame, q))
        },
        CoordinateFrame::Cartesian { .. } => crate::edge_box(&(p, q)),
    }
}

/// A closed interval on a parameterized arc, with its endpoint positions.
#[derive(Clone, Debug, PartialEq)]
pub struct Interval {
    pub from: f64,
    pub to: f64,
    pub start: Pos,
    pub end: Pos,
}

/// The auxiliary-sphere frame of the great elliptic arc p-q: unit start
/// vector, unit tangent there, and the arc's angle in radians.
pub(crate) fn arc_frame(p: Pos, q: Pos) -> Result<([f64; 3], [f64; 3], f64), GeometryRefusal> {
    let (dp, dq) = (direction(p), direction(q));
    let a = unit(dp);
    let normal = arc_normal(dp, dq);
    let length = libm::hypot(libm::hypot(normal[0], normal[1]), normal[2]);
    let along = crate::vector::dot(dp, dq);
    let zero_normal = length == 0.0;
    let omega = if zero_normal { 0.0 } else { libm::atan2(length, along) };
    match arc_step::frame_plan(zero_normal, along >= 0.0, omega == 0.0) {
        arc_step::ArcFrame::Antipodal => return Err(crate::invalid(
            "An edge joins antipodal vertices, which fix no unique arc",
        )),
        arc_step::ArcFrame::Point => return Ok((a, [0.0; 3], 0.0)),
        arc_step::ArcFrame::Tangent => {}
    }
    let n = [normal[0] / length, normal[1] / length, normal[2] / length];
    let tangent = unit(crate::vector::cross(n, a));
    Ok((a, tangent, omega))
}

/// The position at parameter `t` of a kernel piece: along the great
/// elliptic arc (the auxiliary sphere's great circle) in WGS84 and the great
/// circle of a sphere frame, which is the same curve, the straight line in a
/// Cartesian frame.
pub(crate) fn along(space: &crate::GeometrySpace, piece: (Pos, Pos), t: f64) -> Pos {
    use crate::measurement_step::{self, PieceEnd};
    match measurement_step::piece_end(t <= 0.0, piece.0 == piece.1, t >= 1.0) {
        PieceEnd::Start => return piece.0,
        PieceEnd::Finish => return piece.1,
        PieceEnd::Interior => {}
    }
    match space.frame {
        // One longitude/latitude curve in both geographic frames.
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => position(
            interpolate(
                direction(piece.0),
                direction(piece.1),
                t,
            ),
        ),
        CoordinateFrame::Cartesian { .. } => crate::point_along(piece.0, piece.1, t),
    }
}

/// The box of one direction.
pub(crate) fn point_box(geographic: bool, v: Vector) -> [f64; 4] {
    arc_box(geographic, v, v)
}

/// A packed tree of arc boxes. In WGS84 a box touching the seam also
/// appears one turn away, so arcs meeting across ±180 are candidates.
pub(crate) struct ArcIndex {
    tree: PackedBoxes,
    owners: Vec<usize>,
    aliased: bool,
    geographic: bool,
}

impl ArcIndex {
    pub(crate) fn new(
        geographic: bool,
        boxes: &[[f64; 4]],
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        work.allocate(boxes.len().saturating_mul(2 * (32 + 8)))?;
        let (packed, owners) = owners::images(geographic, boxes);
        let aliased = arc_step::arc_index_is_aliased(owners.len(), boxes.len());
        Ok(Self {
            tree: PackedBoxes::new(&packed, work)?,
            owners,
            aliased,
            geographic,
        })
    }

    /// The distinct arcs whose boxes meet `bounds`, in index order.
    pub(crate) fn search(
        &self,
        bounds: &[f64; 4],
        work: &mut GeometryWork,
    ) -> Result<Vec<usize>, GeometryRefusal> {
        let mut found = Vec::new();
        for query in turns(self.geographic, *bounds) {
            let mut count: usize = 0;
            self.tree.search(
                &query,
                &mut |_| {
                    count += 1;
                    false
                },
                work,
            )?;
            work.allocate(count.saturating_mul(8))?;
            found.reserve(count);
            self.tree.search(
                &query,
                &mut |item| {
                    found.push(self.owners[item]);
                    false
                },
                work,
            )?;
        }
        work.charge(found.len().saturating_mul(found.len().max(2).ilog2() as usize + 1))?;
        found.sort_unstable();
        found.dedup();
        Ok(found)
    }

    /// Every unordered pair of distinct arcs whose boxes meet, once.
    pub(crate) fn pairs(
        &self,
        visit: &mut dyn FnMut(usize, usize, &mut GeometryWork) -> Result<bool, GeometryRefusal>,
        work: &mut GeometryWork,
    ) -> Result<bool, GeometryRefusal> {
        let mut seen = std::collections::BTreeSet::new();
        let owners = &self.owners;
        let aliased = self.aliased;
        self.tree.pairs(
            &mut |_, _| true,
            &mut |i, j, work| {
                let Some((i, j)) = owners::pair_of(owners, i, j) else {
                    return Ok(false);
                };
                if aliased {
                    if !seen.insert((i, j)) {
                        return Ok(false);
                    }
                    work.allocate(32)?;
                }
                visit(i, j, work)
            },
            work,
        )
    }
}

/// A ring as the sphere reads it: each cut along the antimeridian
/// ([`seam::Ends::uncut`]) is interior, so its positions after the first are
/// dropped and the ring joins straight on from the direction the cut left (the
/// same direction it returns to). Rings without one are returned as they are.
pub(crate) fn without_seam_cuts(geographic: bool, ring: &[Pos]) -> Cow<'_, [Pos]> {
    match geographic.then(|| seam::Ends::new().uncut(ring)).flatten() {
        Some(kept) => Cow::Owned(kept),
        None => Cow::Borrowed(ring),
    }
}

/// A simple closed chain of arcs. Its left side is the region it bounds when
/// it is a shell, as GeoJSON's counterclockwise outer rings put it; rings may
/// contain a pole or more than a hemisphere, since orientation fixes the
/// side. Consecutive positions naming one direction, such as a pole's
/// longitudes, are one vertex.
#[derive(Clone, Debug)]
pub struct Ring {
    geographic: bool,
    vertices: Vec<Vector>,
    /// The position each vertex was admitted from, its first when several
    /// name one direction.
    positions: Vec<Pos>,
    /// Whether the left side contains each reference direction: the north
    /// and south poles, or a Cartesian plane's point at infinity.
    left: [bool; 2],
}

fn valid_ring_position(geographic: bool, p: Pos) -> bool {
    p[0].is_finite() && p[1].is_finite() && (!geographic || crate::boxes::on_earth(p[0], p[1]))
}

fn collect_ring_vertices(
    frame: &CoordinateFrame,
    geographic: bool,
    open: &[Pos],
) -> Result<(Vec<Vector>, Vec<Pos>), GeometryRefusal> {
    let mut vertices: Vec<Vector> = Vec::with_capacity(open.len());
    let mut kept: Vec<Pos> = Vec::with_capacity(open.len());
    for p in open {
        if !valid_ring_position(geographic, *p) {
            return Err(crate::invalid("Ring positions are finite coordinates of their frame"));
        }
        let v = embed(frame, *p);
        if vertices.last() != Some(&v) {
            vertices.push(v);
            kept.push(*p);
        }
    }
    while vertices.len() > 1 && vertices.first() == vertices.last() {
        vertices.pop();
        kept.pop();
    }
    Ok((vertices, kept))
}

fn has_duplicate_vertex(vertices: &[Vector]) -> bool {
    let mut sorted = vertices.to_vec();
    sorted.sort_by(|a, b| {
        a[0].total_cmp(&b[0])
            .then_with(|| a[1].total_cmp(&b[1]))
            .then_with(|| a[2].total_cmp(&b[2]))
    });
    sorted.windows(2).any(|pair| pair[0] == pair[1])
}

fn check_ring_antipodal(vertices: &[Vector], work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    let n = vertices.len();
    for i in 0..n {
        let next = arc_step::ring_next_vertex(i, n);
        if opposite(&Point::vertex(vertices[i]), &Point::vertex(vertices[next]), work)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn ring_edge_pair_intersects(
    vertices: &[Vector],
    i: usize,
    j: usize,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    let n = vertices.len();
    let (a, b) = (Point::vertex(vertices[i]), Point::vertex(vertices[arc_step::ring_next_vertex(i, n)]));
    let (c, d) = (Point::vertex(vertices[j]), Point::vertex(vertices[arc_step::ring_next_vertex(j, n)]));
    if !arc_step::ring_edges_adjacent(i, j, n) && signs::crossing(&a, &b, &c, &d, &mut *work, &orient_ops())?.1 > 0 {
        return Ok(true);
    }
    for (p, (e, f)) in [(&c, (&a, &b)), (&d, (&a, &b)), (&a, (&c, &d)), (&b, (&c, &d))] {
        if !same(p, e, work)? && !same(p, f, work)? && contains(p, e, f, work)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn check_ring_simple(
    geographic: bool,
    vertices: &[Vector],
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    work.scoped(|work| {
        let n = vertices.len();
        let boxes: Vec<_> = (0..n)
            .map(|i| arc_box(geographic, vertices[i], vertices[arc_step::ring_next_vertex(i, n)]))
            .collect();
        let index = ArcIndex::new(geographic, &boxes, work)?;
        Ok(!index.pairs(&mut |i, j, work| ring_edge_pair_intersects(vertices, i, j, work), work)?)
    })
}

impl Ring {
    /// Admits a closed ring of WGS84 positions in degrees, its last position
    /// repeating its first.
    pub fn new(positions: &[Pos], work: &mut GeometryWork) -> Result<Self, GeometryRefusal> {
        Self::admit(&CoordinateFrame::Wgs84, positions, work)?.map_err(crate::invalid)
    }

    /// A closed ring in its frame, or why it is not simple.
    pub(crate) fn admit(
        frame: &CoordinateFrame,
        positions: &[Pos],
        work: &mut GeometryWork,
    ) -> Result<Result<Self, &'static str>, GeometryRefusal> {
        let Some((last, open)) = positions.split_last() else {
            return Err(crate::invalid("A ring needs positions"));
        };
        if open.first() != Some(last) {
            return Err(crate::invalid("A ring must end at its first position"));
        }
        let geographic = frame.is_geographic();
        let positions = without_seam_cuts(geographic, positions);
        let open = &positions[..positions.len() - 1];
        work.charge(open.len())?;
        work.allocate(open.len().saturating_mul(2 * std::mem::size_of::<Vector>()))?;
        let (vertices, kept) = collect_ring_vertices(frame, geographic, open)?;
        if !arc_step::ring_has_area(vertices.len()) {
            return Ok(Err("zero area ring"));
        }
        if has_duplicate_vertex(&vertices) {
            return Ok(Err("self intersection"));
        }
        if check_ring_antipodal(&vertices, work)? {
            return Ok(Err("An edge joins antipodal vertices, which fix no unique arc"));
        }
        if !check_ring_simple(geographic, &vertices, work)? {
            return Ok(Err("self intersection"));
        }
        let mut ring = Self::trusted(geographic, vertices, work)?;
        ring.positions = kept;
        Ok(Ok(ring))
    }

    /// A ring of already admitted vertices.
    pub(crate) fn trusted(
        geographic: bool,
        vertices: Vec<Vector>,
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        let references = if geographic { [NORTH, SOUTH] } else { [EAST, EAST] };
        let mut left = [false; 2];
        for (k, reference) in references.into_iter().enumerate() {
            left[k] = if k == 1 && !geographic {
                left[0]
            } else {
                left_contains(&vertices, reference, work)?
            };
        }
        let positions = vertices
            .iter()
            .map(|v| coordinates(geographic, *v))
            .collect();
        Ok(Self {
            geographic,
            vertices,
            positions,
            left,
        })
    }

    /// A ring of a closed run of positions taken as they are: consecutive
    /// positions naming one direction are one vertex, and simplicity is not
    /// checked. None when fewer than three vertices remain.
    pub(crate) fn of_positions(
        geographic: bool,
        positions: &[Pos],
        work: &mut GeometryWork,
    ) -> Result<Option<Self>, GeometryRefusal> {
        let mut vertices: Vec<Vector> = Vec::with_capacity(positions.len());
        for p in &positions[..positions.len().saturating_sub(1)] {
            let v = if geographic { direction(*p) } else { [p[0] + 0.0, p[1] + 0.0, 1.0] };
            if vertices.last() != Some(&v) {
                vertices.push(v);
            }
        }
        if vertices.len() > 1 && vertices.first() == vertices.last() {
            vertices.pop();
        }
        if !arc_step::ring_has_area(vertices.len()) {
            return Ok(None);
        }
        work.allocate(vertices.len().saturating_mul(48))?;
        Self::trusted(geographic, vertices, work).map(Some)
    }

    /// The reference direction for crossing parity from p, and whether the
    /// left side contains it: the pole of p's hemisphere, which is never
    /// antipodal to p.
    pub(crate) fn reference(geographic: bool, p: &Point) -> (Point, usize) {
        let slot = arc_step::ring_reference_slot(geographic, p.approx[2] >= 0.0);
        let dir = if !geographic { EAST } else if slot == 0 { NORTH } else { SOUTH };
        (Point::vertex(dir), slot)
    }

    /// Where a point lies relative to the left side: on an edge or vertex,
    /// inside, or outside.
    pub(crate) fn locate_point(
        &self,
        p: &Point,
        work: &mut GeometryWork,
    ) -> Result<Rel, GeometryRefusal> {
        let (reference, k) = Self::reference(self.geographic, p);
        let vertices = VertexChain(&self.vertices);
        let (_, placed) = signs::located(p, &reference, self.left[k], &vertices, work, &orient_ops())?;
        Ok(match placed {
            None => Rel::Boundary,
            Some(true) => Rel::Inside,
            Some(false) => Rel::Outside,
        })
    }

    /// Where a direction lies: on an edge or vertex, inside, or outside.
    pub fn locate_direction(
        &self,
        p: Vector,
        work: &mut GeometryWork,
    ) -> Result<Rel, GeometryRefusal> {
        self.locate_point(&Point::vertex(p), work)
    }

    /// Where a geodetic position, in degrees, lies.
    pub fn locate(&self, p: Pos, work: &mut GeometryWork) -> Result<Rel, GeometryRefusal> {
        self.locate_direction(direction(p), work)
    }

    pub fn vertices(&self) -> &[Vector] {
        &self.vertices
    }

    pub(crate) fn positions(&self) -> &[Pos] {
        &self.positions
    }

    /// Whether the left side contains the reference `k` (see `reference`).
    pub(crate) fn left_contains(&self, k: usize) -> bool {
        self.left[k]
    }

    /// A Cartesian ring's left side is bounded, so it runs counterclockwise.
    pub(crate) fn counterclockwise(&self) -> bool {
        !self.left[0]
    }

    /// The box of the region on one side of the ring: its arcs' boxes, and
    /// every longitude to each pole that side contains. A ring that crosses the
    /// seam has a box of a whole turn, so compare it by [`turns`] alone.
    pub(crate) fn bounds(&self, left: bool) -> [f64; 4] {
        let n = self.vertices.len();
        let mut bounds = [
            f64::INFINITY,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NEG_INFINITY,
        ];
        for i in 0..n {
            let b = arc_box(self.geographic, self.vertices[i], self.vertices[arc_step::ring_next_vertex(i, n)]);
            bounds = [
                bounds[0].min(b[0]),
                bounds[1].min(b[1]),
                bounds[2].max(b[2]),
                bounds[3].max(b[3]),
            ];
        }
        let (north, south) = arc_step::ring_pole_covers(self.geographic, self.left[0], self.left[1], left);
        if north {
            bounds = [-180.0 - TOLERANCE, bounds[1], 180.0 + TOLERANCE, 90.0 + TOLERANCE];
        }
        if south {
            bounds = [-180.0 - TOLERANCE, -90.0 - TOLERANCE, 180.0 + TOLERANCE, bounds[3]];
        }
        bounds
    }
}

/// Whether the left side of the closed chain `vertices` contains
/// `reference`, by S2's convention for a reference on the boundary: a
/// vertex is inside when the fixed direction ortho(vertex) points inside.
pub(crate) fn left_contains(
    vertices: &[Vector],
    reference: Vector,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    Ok(signs::has_on_its_left(&Point::vertex(reference), &VertexChain(vertices), work, &orient_ops())?.1)
}

/// Crossing parity of the arc from `reference` to p with arc ab, by S2's
/// convention at shared vertices.
pub(crate) fn parity(
    reference: &Point,
    p: &Point,
    a: &Point,
    b: &Point,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    Ok(signs::edge_or_vertex_crossing(reference, p, a, b, work, &orient_ops())?.1)
}

/// Whether a and b are antipodal, which fixes no arc.
pub(crate) fn antipodal_vertices(
    a: Vector,
    b: Vector,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    antipodal(a, b, work)
}

/// The unit vector along a direction.
pub fn unit(a: Vector) -> Vector {
    let length = norm(a);
    [a[0] / length, a[1] / length, a[2] / length]
}

/// The angle between two directions on the auxiliary sphere, in radians.
pub fn angle(a: Vector, b: Vector) -> f64 {
    libm::atan2(norm(cross(a, b)), dot(a, b))
}

/// Form the plane on the original directions, before rounding either to unit length.
/// A fused difference plus the discarded part of the second product keeps
/// the small determinants that distinguish nearly antipodal directions.
pub(crate) fn arc_normal(a: Vector, b: Vector) -> Vector {
    let minor = |x: f64, y: f64, z: f64, w: f64| {
        let zw = z * w;
        libm::fma(x, y, -zw) + libm::fma(-z, w, zw)
    };
    [
        minor(a[1], b[2], a[2], b[1]),
        minor(a[2], b[0], a[0], b[2]),
        minor(a[0], b[1], a[1], b[0]),
    ]
}

/// The point `fraction` of the way along the minor arc from a to b on the
/// auxiliary sphere, by angle; the ends are returned exactly.
pub fn interpolate(a: Vector, b: Vector, fraction: f64) -> Vector {
    if fraction <= 0.0 {
        return a;
    }
    if fraction >= 1.0 {
        return b;
    }
    let along = dot(a, b);
    if along < 0.0 {
        // Rotate in the plane instead of cancelling two weights of order 1 / sin(ω).
        let normal = arc_normal(a, b);
        let length = norm(normal);
        if length == 0.0 {
            return a;
        }
        let theta = fraction * libm::atan2(length, along);
        let (s, c) = (libm::sin(theta), libm::cos(theta));
        let start = unit(a);
        let tangent = cross(normal.map(|value| value / length), start);
        return [0, 1, 2].map(|i| c * start[i] + s * tangent[i]);
    }
    let (a, b) = (unit(a), unit(b));
    let omega = angle(a, b);
    if omega == 0.0 {
        return a;
    }
    let scale = libm::sin(omega);
    let p = libm::sin((1.0 - fraction) * omega) / scale;
    let q = libm::sin(fraction * omega) / scale;
    [
        p * a[0] + q * b[0],
        p * a[1] + q * b[1],
        p * a[2] + q * b[2],
    ]
}

/// The auxiliary-sphere angle from p to the nearest point of the minor arc
/// ab, and that point's fraction of the arc by angle.
pub fn nearest_on_arc(p: Vector, a: Vector, b: Vector) -> (f64, f64) {
    let normal = arc_normal(a, b);
    let length = norm(normal);
    let omega = libm::atan2(length, dot(a, b));
    let (p, a, b) = (unit(p), unit(a), unit(b));
    if length == 0.0 || omega == 0.0 {
        return (angle(p, a), 0.0);
    }
    let normal = [normal[0] / length, normal[1] / length, normal[2] / length];
    // The foot of p on the arc's great circle lies on the arc when it is on
    // the arc's side of both ends.
    let foot = cross(normal, cross(p, normal));
    let projected = norm(foot);
    if dot(cross(a, foot), normal) >= 0.0 && dot(cross(foot, b), normal) >= 0.0 && projected > 0.0
    {
        let along = angle(a, foot);
        return (
            libm::atan2(dot(p, normal).abs(), projected),
            (along / omega).clamp(0.0, 1.0),
        );
    }
    let (start, end) = (angle(p, a), angle(p, b));
    if start <= end {
        (start, 0.0)
    } else {
        (end, 1.0)
    }
}

/// The lowest and the highest latitude of an arc between its ends, each where the arc turns there. An arc turns at most
/// once. A turn can round to the latitude of an end, or below it.
fn arc_summits(a: Vector, b: Vector) -> (Option<f64>, Option<f64>) {
    let normal = arc_normal(a, b);
    let horizontal = libm::hypot(normal[0], normal[1]);
    if horizontal == 0.0 {
        return (None, None);
    }
    // The tangent n × v rises or falls with its z component. At a summit
    // the reduced latitude has tangent |n_xy| / |n_z|.
    let start = cross(normal, a)[2];
    let end = cross(normal, b)[2];
    let summit = libm::atan2(horizontal, F1 * normal[2].abs()).to_degrees();
    ((start < 0.0 && end > 0.0).then_some(-summit), (start > 0.0 && end < 0.0).then_some(summit))
}

fn arc_pole_extrema(a: Vector, b: Vector, south: f64, north: f64) -> (f64, f64) {
    let (lowest, highest) = arc_summits(a, b);
    (lowest.map_or(south, |summit| south.min(summit)), highest.map_or(north, |summit| north.max(summit)))
}

/// `a + b` rounded outward toward +∞ via Knuth's error-free TwoSum.
pub(crate) fn add_up(a: f64, b: f64) -> f64 {
    let s = a + b;
    if !s.is_finite() {
        return s;
    }
    let v = s - a;
    let err = (a - (s - v)) + (b - v);
    if err > 0.0 { s.next_up() } else { s }
}

/// `a + b` rounded outward toward -∞ via Knuth's error-free TwoSum.
pub(crate) fn add_down(a: f64, b: f64) -> f64 {
    let s = a + b;
    if !s.is_finite() {
        return s;
    }
    let v = s - a;
    let err = (a - (s - v)) + (b - v);
    if err < 0.0 { s.next_down() } else { s }
}

fn arc_lon_bounds(p: Pos, q: Pos, a: Vector, b: Vector) -> (f64, f64) {
    let delta = q[0] - p[0];
    if delta.abs() == 360.0 {
        return (-180.0, -180.0);
    }
    let turn = if (delta.abs() - 180.0).abs() <= TOLERANCE {
        // The subtraction may have lost which way the arc turns.
        arc_normal(a, b)[2]
    } else if delta > 180.0 {
        delta - 360.0
    } else if delta < -180.0 {
        delta + 360.0
    } else {
        delta
    };
    let (west, far) = if turn >= 0.0 { (p[0], q[0]) } else { (q[0], p[0]) };
    let east = if far >= west { far } else { add_up(far, 360.0) };
    (west, east)
}

/// The longitude/latitude bounds, in degrees, of the great elliptic arc
/// between two positions: [west, south, east, north], with east up to 360°
/// past west so a box across the antimeridian stays one interval. An arc may
/// reach beyond its ends' latitudes to its great ellipse's highest or lowest
/// point; an arc over a pole spans every longitude.
pub fn arc_bounds(p: Pos, q: Pos) -> [f64; 4] {
    let (a, b) = (direction(p), direction(q));
    let (south, north) = arc_pole_extrema(a, b, p[1].min(q[1]), p[1].max(q[1]));
    arc_extent(p, q, a, b, south, north)
}

fn arc_extent(p: Pos, q: Pos, a: Vector, b: Vector, south: f64, north: f64) -> [f64; 4] {
    if north >= 90.0 || south <= -90.0 {
        return [-180.0, south.max(-90.0), 180.0, north.min(90.0)];
    }
    let (west, east) = arc_lon_bounds(p, q, a, b);
    [west, south, east, north]
}

/// How far, in degrees, a summit is moved outward: a tenth of a millimetre on the ground. Rounding the summit and then the
/// direction of a position at its latitude moves neither by as much, and the filter of [`exact_sign`] tells the arc from
/// that position without exact arithmetic.
const SUMMIT_PADDING: f64 = 1e-9;

/// The bounds of an arc for a region that has to cover it: [`arc_bounds`]
/// with a summit between the ends moved outward, so a position at that
/// latitude never falls short of the arc. The latitudes of ends stay exact.
/// Whether there is a summit is read from the arc: one less than a rounding
/// beyond an end has the latitude of that end.
pub fn covering_arc_bounds(p: Pos, q: Pos) -> [f64; 4] {
    let (a, b) = (direction(p), direction(q));
    let (lowest, highest) = arc_summits(a, b);
    let (south, north) = (p[1].min(q[1]), p[1].max(q[1]));
    // Any distinct non-equatorial endpoints at equal reduced latitude bow poleward
    // even when 1-ULP rounding in (cos λ, sin λ) hides the summit from `arc_summits`.
    let bows = |poleward| arc_step::hidden_bow(a != b, a[2] == b[2], p[1].abs() < 90.0, poleward);
    let south = match lowest {
        Some(summit) => south.min(summit) - SUMMIT_PADDING,
        None if bows(a[2] < 0.0) => south - SUMMIT_PADDING,
        None => south,
    };
    let north = match highest {
        Some(summit) => north.max(summit) + SUMMIT_PADDING,
        None if bows(a[2] > 0.0) => north + SUMMIT_PADDING,
        None => north,
    };
    arc_extent(p, q, a, b, south, north)
}

fn validate_bounds_space(
    geometries: &[crate::Geometry],
    first: &crate::Geometry,
    work: &mut GeometryWork,
) -> Result<usize, GeometryRefusal> {
    first.space.validate_kernel()?;
    let mut positions = 0usize;
    for geometry in geometries {
        if geometry.space != first.space {
            return Err(crate::unsupported_space("Bounds require one coordinate space"));
        }
        work.charge(geometry.position_count().saturating_add(1))?;
        positions = positions.saturating_add(geometry.position_count());
    }
    Ok(positions)
}

fn cartesian_bounds(geometries: &[crate::Geometry]) -> Option<[f64; 4]> {
    let mut bounds: Option<[f64; 4]> = None;
    for geometry in geometries {
        geometry.for_each(|p| {
            bounds = Some(match bounds {
                None => [p[0], p[1], p[0], p[1]],
                Some(b) => [b[0].min(p[0]), b[1].min(p[1]), b[2].max(p[0]), b[3].max(p[1])],
            });
        });
    }
    bounds
}

/// Which of the north and the south pole a ring has beside it, by one reading of beside.
type PoleSides = fn(&Ring, &mut GeometryWork) -> Result<[bool; 2], GeometryRefusal>;

/// The poles on the left of a ring.
fn poles_on_left(ring: &Ring, _: &mut GeometryWork) -> Result<[bool; 2], GeometryRefusal> {
    Ok([ring.left_contains(0), ring.left_contains(1)])
}

/// The poles strictly on the left of a ring: one that lies on the ring is not.
pub(crate) fn poles_clear_on_left(ring: &Ring, work: &mut GeometryWork) -> Result<[bool; 2], GeometryRefusal> {
    Ok([ring.locate([0.0, 90.0], work)? == Rel::Inside, ring.locate([0.0, -90.0], work)? == Rel::Inside])
}

/// The poles beside a ring. A ring without a turn has no left.
fn poles_beside(
    ring: &[Pos], sides: PoleSides, work: &mut GeometryWork,
) -> Result<Option<[bool; 2]>, GeometryRefusal> {
    let ring = work.scoped(|work| Ring::of_positions(true, ring, work))?;
    ring.map(|ring| sides(&ring, work)).transpose()
}

/// The north and the south pole, where a polygon holds it.
/// Every geographic ring puts polygon material on its left, so a pole lies in
/// the polygon only when the shell and every hole keep it left.
pub(crate) fn poles_within(
    polygon: &[Vec<Pos>], sides: PoleSides, work: &mut GeometryWork,
) -> Result<[bool; 2], GeometryRefusal> {
    let Some((shell, holes)) = polygon.split_first() else {
        return Ok([false; 2]);
    };
    let Some(mut held) = poles_beside(shell, sides, work)? else {
        return Ok([false; 2]);
    };
    for hole in holes {
        if held == [false; 2] {
            break;
        }
        if let Some(left) = poles_beside(hole, sides, work)? {
            held = [extent_step::still_holds(held[0], left[0]), extent_step::still_holds(held[1], left[1])];
        }
    }
    Ok(held)
}

fn collect_ring_poles(
    geometry: &crate::Geometry,
    boxes: &mut Vec<[f64; 4]>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    for polygon in geometry.polygons() {
        let poles = poles_within(polygon, poles_on_left, work)?;
        for (held, pole) in poles.into_iter().zip([90.0, -90.0]) {
            if held {
                boxes.push([-180.0, pole, 180.0, pole]);
            }
        }
    }
    Ok(())
}

fn collect_geographic_boxes(
    geometry: &crate::Geometry,
    boxes: &mut Vec<[f64; 4]>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    if let crate::Coords::Collection(members) = &geometry.coords {
        for member in members {
            collect_geographic_boxes(member, boxes, work)?;
        }
        return Ok(());
    }
    geometry.for_each(|p| boxes.push([p[0], p[1], p[0], p[1]]));
    let rings = geometry.polygons().into_iter().flatten();
    for path in geometry.lines().into_iter().chain(rings) {
        work.charge(path.len())?;
        boxes.extend(path.windows(2).map(|pair| arc_bounds(pair[0], pair[1])));
    }
    collect_ring_poles(geometry, boxes, work)
}

/// Aggregate native bounds before closing longitude gaps. Unioning each
/// member's already closed box can fill the largest gap of the whole group.
pub fn geometries_bounds(
    geometries: &[crate::Geometry],
    work: &mut GeometryWork,
) -> Result<Option<[f64; 4]>, GeometryRefusal> {
    let Some(first) = geometries.first() else {
        return Ok(None);
    };
    let positions = validate_bounds_space(geometries, first, work)?;
    if matches!(first.space.frame, CoordinateFrame::Cartesian { .. }) {
        return Ok(cartesian_bounds(geometries));
    }
    let rings = geometries.iter().fold(0usize, |total, g| total.saturating_add(g.ring_count()));
    let capacity = arc_step::geometries_box_capacity(positions, rings);
    let width = std::mem::size_of::<[f64; 4]>() + 6 * std::mem::size_of::<(f64, f64)>();
    work.allocate(capacity.saturating_mul(width))?;
    let mut boxes = Vec::with_capacity(capacity);
    for geometry in geometries {
        collect_geographic_boxes(geometry, &mut boxes, work)?;
    }
    if boxes.is_empty() {
        return Ok(None);
    }
    let south = boxes.iter().map(|b| b[1]).fold(f64::INFINITY, f64::min);
    let north = boxes.iter().map(|b| b[3]).fold(f64::NEG_INFINITY, f64::max);
    let (west, east) = covering(boxes.iter().map(|b| (b[0], b[2])));
    Ok(Some([west, south, east, north]))
}

fn split_seam_spans(intervals: impl Iterator<Item = (f64, f64)>) -> Option<Vec<(f64, f64)>> {
    let mut spans: Vec<(f64, f64)> = Vec::with_capacity(intervals.size_hint().0.saturating_mul(2));
    for (west, east) in intervals {
        let length = east - west;
        if length.is_nan() || length >= 360.0 {
            return None;
        }
        let shift = (west + 180.0).div_euclid(360.0) * 360.0;
        let (start, end) = (add_down(west, -shift), add_up(east, -shift));
        if end > 180.0 {
            spans.extend([(start, 180.0), (-180.0, add_up(end, -360.0))]);
        } else {
            spans.push((start, end));
        }
    }
    Some(spans)
}

fn merge_spans(mut spans: Vec<(f64, f64)>) -> Vec<(f64, f64)> {
    spans.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut runs: Vec<(f64, f64)> = Vec::with_capacity(spans.len());
    for (start, end) in spans {
        match runs.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => runs.push((start, end)),
        }
    }
    runs
}

fn widest_gap(runs: &[(f64, f64)]) -> Option<(f64, f64)> {
    let n = runs.len();
    let mut widest: Option<(f64, f64, f64)> = None;
    for k in 0..n {
        let next = arc_step::covering_gap_next(k, n);
        let (gap, west, east) = if next > k {
            (runs[next].0 - runs[k].1, runs[next].0, add_up(runs[k].1, 360.0))
        } else {
            (runs[next].0 + 360.0 - runs[k].1, runs[next].0, runs[k].1)
        };
        if gap > 0.0 && widest.is_none_or(|(best, ..)| gap > best) {
            widest = Some((gap, west, east));
        }
    }
    widest.map(|(_, west, east)| (west, east))
}

/// The shortest longitude interval, as (west, east) with west in [-180, 180)
/// and east up to a turn past it, covering intervals given as (west, east)
/// with east at or past west: the complement of the widest uncovered gap.
pub fn covering(intervals: impl Iterator<Item = (f64, f64)>) -> (f64, f64) {
    let Some(spans) = split_seam_spans(intervals) else {
        return (-180.0, 180.0);
    };
    if spans.is_empty() {
        return (f64::INFINITY, f64::NEG_INFINITY);
    }
    let runs = merge_spans(spans);
    let Some((west, east)) = widest_gap(&runs) else {
        return (-180.0, 180.0);
    };
    let shift = (west + 180.0).div_euclid(360.0) * 360.0;
    let (west, east) = (add_down(west, -shift), add_up(east, -shift));
    if east - west >= 360.0 || (east > 180.0 && east - 360.0 >= west) {
        return (-180.0, 180.0);
    }
    (west, east)
}

#[cfg(test)]
#[path = "arcs_tests.rs"]
mod tests;
