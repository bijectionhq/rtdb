//! Centre of mass of the highest-dimensional nonempty support. Components
//! form a set: duplicate points, overlapping lines and overlapping polygons
//! contribute once. Cartesian support uses Euclidean mass; WGS84 support uses
//! the unit-sphere integral along declared coordinate-linear boundaries.
use std::collections::BTreeMap;

use crate::{
    topology::{
        visit_boundary,
        BoundaryDomain,
    },
    Coords,
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Kind,
    Pos,
};

#[path = "centroid_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod centroid_step;
mod double;
use centroid_step::{Meridian, Support, Weighing};
use double::Double;

/// The highest dimension of which `value` holds a part, unless it is empty.
#[allow(clippy::unreachable, reason = "A geometry of this kind holds `Coords::Collection`, which has returned.")]
fn support(value: &Geometry) -> Option<Support> {
    if value.is_empty() {
        return None;
    }
    if let Coords::Collection(members) = &value.coords {
        return members.iter().map(support).fold(None, centroid_step::higher);
    }
    Some(match value.kind {
        Kind::Point | Kind::MultiPoint => Support::Points,
        Kind::LineString | Kind::MultiLineString => Support::Lines,
        Kind::Polygon | Kind::MultiPolygon => Support::Areas,
        Kind::GeometryCollection => unreachable!("collection coordinates"),
    })
}

pub fn centroid(value: &Geometry, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    value.space.validate_kernel()?;
    if !value.space.is_ground() {
        return Err(crate::invalid(
            "Centroid requires explicit ground projection",
        ));
    }
    work.scoped(|work| {
        work.charge(centroid_step::visits(value.component_count(), value.position_count()))?;
        if let Coords::Point(point) = value.coords {
            return placed(value, point, work);
        }
        match support(value) {
            Some(support) => centre(value, support, work),
            None => Ok(Geometry::new(Kind::Point, Coords::Empty, value.space.clone())),
        }
    })
}

/// A point in the space of `value`.
fn placed(value: &Geometry, point: Pos, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    work.allocate(std::mem::size_of::<Geometry>())?;
    Ok(Geometry::new(Kind::Point, Coords::Point(point), value.space.clone()))
}

fn centre(value: &Geometry, support: Support, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    let spherical = value.space.frame.is_geographic();
    let mass = match centroid_step::weighing(spherical, support) {
        None => point_mass(value, spherical, work)?,
        Some(weighing) => boundary_mass(value, weighing, work)?,
    };
    let point = if spherical { mass.on_sphere()? } else { mass.on_plane()? };
    if point.iter().any(|v| !v.is_finite()) {
        return Err(crate::invalid("Centroid exceeds finite binary64"));
    }
    placed(value, point.map(|v| if v == 0.0 { 0.0 } else { v }), work)
}

fn point_mass(value: &Geometry, spherical: bool, work: &mut GeometryWork) -> Result<Mass, GeometryRefusal> {
    work.allocate(centroid_step::held_bytes(value.position_count(), std::mem::size_of::<Pos>()))?;
    let mut points = Vec::with_capacity(value.position_count());
    value.for_each(|point| points.push(normalized(*point, spherical)));
    work.charge(centroid_step::sort_work(points.len(), usize::BITS - points.len().leading_zeros()))?;
    points.sort_by(|a, b| a[0].total_cmp(&b[0]).then_with(|| a[1].total_cmp(&b[1])));
    points.dedup();
    let mut mass = Mass::default();
    if !spherical && let Some(&anchor) = points.first() {
        let scale = crate::measure::headroom(points.iter().copied());
        let anchor = scaled(anchor, scale);
        let count = points.len() as f64;
        let mut offset = [0.0, 0.0];
        for point in points {
            work.charge(1)?;
            let delta = from(anchor, scaled(point, scale));
            offset = [offset[0] + delta[0], offset[1] + delta[1]];
        }
        mass.origin = [(anchor[0] + offset[0] / count) / scale, (anchor[1] + offset[1] / count) / scale];
        mass.add([0.0; 3], count);
        return Ok(mass);
    }
    for point in points {
        work.charge(1)?;
        mass.add(direction(point, spherical), 1.0);
    }
    Ok(mass)
}

fn normalized(point: Pos, spherical: bool) -> Pos {
    match centroid_step::meridian(spherical, point[1].abs() == 90.0, point[0] == 180.0) {
        Meridian::Own => point,
        Meridian::Prime => [0.0, point[1]],
        Meridian::West => [-180.0, point[1]],
    }
}

fn direction(point: Pos, spherical: bool) -> [f64; 3] {
    if spherical {
        crate::arcs::unit(crate::arcs::direction(point))
    } else {
        [point[0], point[1], 0.0]
    }
}

fn boundary_mass(value: &Geometry, weighing: Weighing, work: &mut GeometryWork) -> Result<Mass, GeometryRefusal> {
    let mut pieces = Pieces::of(weighing);
    let domain = if centroid_step::is_linear(weighing) {
        BoundaryDomain::Lines
    } else {
        BoundaryDomain::Areas
    };
    visit_boundary(value, &[value], domain, work, &mut |piece, work| {
        pieces.add(piece.start, piece.end, piece.interior_left, work)?;
        Ok(false)
    })?;
    pieces.finish(work)
}

/// The pieces of a boundary as they are weighed.
enum Pieces {
    Arc(Mass),
    Sector(Walks<[u64; 3], [f64; 3]>),
    Segment(SegmentMass),
    Triangle(Walks<[u64; 2], Pos>),
}

impl Pieces {
    fn of(weighing: Weighing) -> Self {
        match weighing {
            Weighing::Arc => Self::Arc(Mass::default()),
            Weighing::Sector => Self::Sector(Walks::new()),
            Weighing::Segment => Self::Segment(SegmentMass::new()),
            Weighing::Triangle => Self::Triangle(Walks::new()),
        }
    }

    fn add(
        &mut self, start: Pos, end: Pos, interior_left: bool, work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        let (from, to) = if interior_left { (start, end) } else { (end, start) };
        match self {
            Self::Arc(mass) => mass.add_arc(start, end, work),
            Self::Sector(walks) => walks.add(sector_vertex(from), sector_vertex(to), work),
            Self::Segment(segments) => segments.add_edge(start, end, work),
            Self::Triangle(walks) => walks.add((planar_key(from), from), (planar_key(to), to), work),
        }
    }

    fn finish(self, work: &mut GeometryWork) -> Result<Mass, GeometryRefusal> {
        match self {
            Self::Arc(mass) => Ok(mass),
            Self::Sector(walks) => sector_mass(walks, work),
            Self::Segment(segments) => Ok(Mass::about(Weighing::Segment, segments.finish())),
            Self::Triangle(walks) => Ok(Mass::about(Weighing::Triangle, planar_centre(walks, work)?)),
        }
    }
}

fn scaled(point: Pos, scale: f64) -> Pos {
    [point[0] * scale, point[1] * scale]
}

fn from(origin: Pos, point: Pos) -> Pos {
    [point[0] - origin[0], point[1] - origin[1]]
}

fn planar_key(point: Pos) -> [u64; 2] {
    [(point[0] + 0.0).to_bits(), (point[1] + 0.0).to_bits()]
}

fn vec_norm(a: [f64; 3]) -> f64 {
    libm::hypot(libm::hypot(a[0], a[1]), a[2])
}

/// A moment on the sphere up to this share of the mass beside it names no
/// direction: the mass cancels.
const CANCELLED: f64 = 1e-9;

/// The share of the terms of a loop up to which its moment is the rounding of its vertices: they are off by a few 1e-16, and
/// a strip less wide than some fifty of that has no sides to tell apart. The terms themselves are summed beyond binary64.
const VERTEX_ROUNDING: f64 = 1e-14;

/// The exact name of a vertex on the sphere, and its unnormalized direction.
fn sector_vertex(point: Pos) -> ([u64; 3], [f64; 3]) {
    let direction = crate::arcs::direction(point);
    (crate::arcs::vertex_key(direction), direction)
}

/// An edge between two vertices, each known by an exact name.
struct Edge<K, P> {
    start_key: K,
    end_key: K,
    start: P,
    end: P,
}

/// The exposed edges of a boundary by the vertex that each one leaves. They are taken back as Eulerian walks, so that
/// each connected part is measured from one of its own vertices, whatever the order of the members.
struct Walks<K, P> {
    outgoing: BTreeMap<K, Vec<Edge<K, P>>>,
}

impl<K: Ord + Copy, P> Walks<K, P> {
    fn new() -> Self {
        Self { outgoing: BTreeMap::new() }
    }

    fn add(&mut self, from: (K, P), to: (K, P), work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        work.charge(1)?;
        let ((start_key, start), (end_key, end)) = (from, to);
        if start_key == end_key {
            return Ok(());
        }
        work.allocate(std::mem::size_of::<Edge<K, P>>() + 32)?;
        self.outgoing.entry(start_key).or_default().push(Edge { start_key, end_key, start, end });
        Ok(())
    }

    fn pop_edge(&mut self, key: &K) -> Option<Edge<K, P>> {
        let edges = self.outgoing.get_mut(key)?;
        let edge = edges.pop();
        if edges.is_empty() {
            self.outgoing.remove(key);
        }
        edge
    }

    /// The walk from the first vertex that an edge still leaves.
    fn next(&mut self, work: &mut GeometryWork) -> Result<Option<Vec<Edge<K, P>>>, GeometryRefusal> {
        let Some(mut at) = self.outgoing.keys().next().copied() else {
            return Ok(None);
        };
        let (mut trail, mut walk) = (Vec::new(), Vec::new());
        loop {
            work.charge(1)?;
            if let Some(edge) = self.pop_edge(&at) {
                at = edge.end_key;
                trail.push(edge);
            } else if let Some(edge) = trail.pop() {
                at = edge.start_key;
                walk.push(edge);
            } else {
                break;
            }
        }
        walk.reverse();
        Ok(Some(walk))
    }
}

/// Where a walk is measured from: the vertex that it starts from and comes back to. An open one has no such vertex.
fn anchor<K: Eq, P: Copy>(walk: &[Edge<K, P>]) -> Option<P> {
    let (first, last) = (walk.first()?, walk.last()?);
    let joined = walk.iter().zip(walk.iter().skip(1)).all(|(edge, next)| edge.end_key == next.start_key);
    (joined && first.start_key == last.end_key).then_some(first.start)
}

/// The moment of an area on the sphere. A loop weighs what its moment does: along a thin strip the terms of opposite
/// sides cancel, and its area does not. Only a moment within the rounding of its vertices is no moment.
fn sector_mass(
    mut walks: Walks<[u64; 3], [f64; 3]>, work: &mut GeometryWork,
) -> Result<Mass, GeometryRefusal> {
    let mut mass = Mass::default();
    while let Some(walk) = walks.next(work)? {
        let (moment, length) = sector_sum(&walk)?;
        mass.add(moment, vec_norm(moment).max(length * (VERTEX_ROUNDING / CANCELLED)));
    }
    Ok(mass)
}

/// The sum of what the edges of a walk add, and of the lengths of it. The sum is half that of each edge's angle times its
/// unit normal, which needs no origin.
fn sector_sum(walk: &[Edge<[u64; 3], [f64; 3]>]) -> Result<([f64; 3], f64), GeometryRefusal> {
    let (mut moment, mut length) = ([Double::default(); 3], 0.0);
    for edge in walk {
        let Some(term) = double::arc_moment(edge.start, edge.end) else {
            return Err(crate::invalid("An edge joins antipodal vertices, which fix no unique arc"));
        };
        for (sum, part) in moment.iter_mut().zip(term) {
            *sum = sum.plus(part);
        }
        length += vec_norm(term.map(Double::rounded));
    }
    Ok((moment.map(Double::rounded), length))
}

/// A walk on the plane, measured in units of its own size to prevent cancellation far from the origin and overflow.
struct PlanarLoop {
    twice_area: f64,
    scale: f64,
    centre: Pos,
}

impl PlanarLoop {
    /// The area and centre of a walk under a scale of its coordinates, unless it holds no area.
    fn of(walk: &[Edge<[u64; 2], Pos>], headroom: f64) -> Option<Self> {
        let origin = anchor(walk).map_or([0.0, 0.0], |at| scaled(at, headroom));
        let scale = walk
            .iter()
            .flat_map(|edge| [edge.start, edge.end].map(|at| from(origin, scaled(at, headroom))))
            .fold(0.0_f64, |most, at| most.max(at[0].abs()).max(at[1].abs()));
        if centroid_step::cancels(scale.is_finite(), scale == 0.0) {
            return None;
        }
        let (mut twice_area, mut moment) = (0.0, [0.0, 0.0]);
        for edge in walk {
            let [a, b] = [edge.start, edge.end].map(|at| from(origin, scaled(at, headroom)).map(|v| v / scale));
            let cross = a[0] * b[1] - b[0] * a[1];
            twice_area += cross;
            moment[0] += (a[0] + b[0]) * cross;
            moment[1] += (a[1] + b[1]) * cross;
        }
        if twice_area == 0.0 {
            return None;
        }
        let denom = 3.0 * twice_area;
        let centre = [origin[0] + scale * (moment[0] / denom), origin[1] + scale * (moment[1] / denom)];
        Some(Self { twice_area, scale, centre })
    }

    /// Twice the area in units of `scale`.
    fn area_at(&self, scale: f64) -> f64 {
        let ratio = self.scale / scale;
        self.twice_area * ratio * ratio
    }
}

/// The centre of an area on the plane, unless its loops hold none.
fn planar_centre(
    mut walks: Walks<[u64; 2], Pos>, work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    work.charge(walks.outgoing.len())?;
    let headroom = crate::measure::headroom(walks.outgoing.values().flatten().flat_map(|edge| [edge.start, edge.end]));
    let mut loops: Vec<PlanarLoop> = Vec::new();
    while let Some(walk) = walks.next(work)? {
        if let Some(part) = PlanarLoop::of(&walk, headroom) {
            work.allocate(std::mem::size_of::<PlanarLoop>())?;
            loops.push(part);
        }
    }
    let Some(base) = loops.first().map(|first| first.centre) else {
        return Ok(None);
    };
    Ok(mean_offset(&loops, base).map(|offset| [(base[0] + offset[0]) / headroom, (base[1] + offset[1]) / headroom]))
}

/// Where the areas balance, from `base`, unless they cancel.
fn mean_offset(loops: &[PlanarLoop], base: Pos) -> Option<[f64; 2]> {
    let scale = loops.iter().map(|part| part.scale).fold(0.0_f64, f64::max);
    let total = loops.iter().fold(0.0, |sum, part| sum + part.area_at(scale));
    if centroid_step::cancels(total.is_finite(), total == 0.0) {
        return None;
    }
    let mut offset = [0.0, 0.0];
    for part in loops {
        let weight = part.area_at(scale) / total;
        let away = from(base, part.centre);
        offset[0] += weight * away[0];
        offset[1] += weight * away[1];
    }
    Some(offset)
}

/// Accumulates Cartesian linear centroids with normalized segment weights so
/// neither extreme large (`1e200`) nor tiny (`1e-200`) coordinates overflow or
/// underflow.
struct SegmentMass {
    segments: Vec<(Pos, Pos)>,
}

impl SegmentMass {
    fn new() -> Self {
        Self { segments: Vec::new() }
    }

    fn add_edge(&mut self, start: Pos, end: Pos, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        work.charge(1)?;
        work.allocate(std::mem::size_of::<(Pos, Pos)>())?;
        self.segments.push((start, end));
        Ok(())
    }

    /// The centre of mass, unless no segment has a length.
    fn finish(mut self) -> Option<Pos> {
        let scale = crate::measure::headroom(self.segments.iter().flat_map(|&(s, e)| [s, e]));
        for (start, end) in &mut self.segments {
            (*start, *end) = (scaled(*start, scale), scaled(*end, scale));
        }
        let &(anchor, _) = self.segments.first()?;
        let max_weight = self
            .segments
            .iter()
            .map(|&(s, e)| libm::hypot(e[0] - s[0], e[1] - s[1]))
            .fold(0.0_f64, f64::max);
        if centroid_step::cancels(max_weight.is_finite(), max_weight == 0.0) {
            return None;
        }
        let mut total_w = 0.0;
        for &(s, e) in &self.segments {
            total_w += libm::hypot(e[0] - s[0], e[1] - s[1]) / max_weight;
        }
        if centroid_step::cancels(total_w.is_finite(), total_w == 0.0) {
            return None;
        }
        let mut offset = [0.0, 0.0];
        for &(s, e) in &self.segments {
            let weight = (libm::hypot(e[0] - s[0], e[1] - s[1]) / max_weight) / total_w;
            let a = from(anchor, s);
            let b = from(anchor, e);
            offset[0] += (a[0] * 0.5 + b[0] * 0.5) * weight;
            offset[1] += (a[1] * 0.5 + b[1] * 0.5) * weight;
        }
        Some([(anchor[0] + offset[0]) / scale, (anchor[1] + offset[1]) / scale])
    }
}

/// The mass of the pieces that were seen, and its moment.
#[derive(Default)]
struct Mass {
    origin: Pos,
    moment: [f64; 3],
    total: f64,
}

impl Mass {
    /// One mass at its centre, or none.
    fn about(weighing: Weighing, centre: Option<Pos>) -> Self {
        let mut mass = Self::default();
        if let Some(centre) = centre {
            mass.add([0.0; 3], 1.0);
            if centroid_step::returns_to_origin(weighing, mass.total == 0.0) {
                mass.origin = centre;
            }
        }
        mass
    }

    fn add(&mut self, moment: [f64; 3], mass: f64) {
        for (sum, part) in self.moment.iter_mut().zip(moment) {
            *sum += part;
        }
        self.total += mass;
    }

    /// The mean direction on the auxiliary sphere: an arc of angle ω from a, with unit tangent t there, has
    /// ∫u dσ = a sin ω + t (1 − cos ω).
    fn add_arc(&mut self, start: Pos, end: Pos, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        work.charge(1)?;
        let (a, t, omega) = crate::measure::arc_frame(start, end)?;
        let (sine, rest) = (libm::sin(omega), 1.0 - libm::cos(omega));
        self.add(
            [a[0] * sine + t[0] * rest, a[1] * sine + t[1] * rest, a[2] * sine + t[2] * rest],
            omega,
        );
        Ok(())
    }

    fn on_sphere(&self) -> Result<Pos, GeometryRefusal> {
        let norm = libm::hypot(libm::hypot(self.moment[0], self.moment[1]), self.moment[2]);
        if centroid_step::cancels(norm.is_finite(), norm <= self.total.abs() * CANCELLED) {
            return Err(crate::invalid(
                "The centroid is undefined: the geometry's mass cancels on the sphere",
            ));
        }
        Ok(crate::arcs::position(self.moment))
    }

    fn on_plane(&self) -> Result<Pos, GeometryRefusal> {
        if self.total == 0.0 {
            return Err(crate::invalid("The centroid has no positive support mass"));
        }
        Ok([
            self.origin[0] + self.moment[0] / self.total,
            self.origin[1] + self.moment[1] / self.total,
        ])
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::CoordinateFrame;

    #[test]
    fn centroid_uses_unique_highest_dimensional_support_and_preserves_space() -> anyhow::Result<()>
    {
        for spherical in [false, true] {
            let space = if spherical {
                crate::GeometrySpace::wgs84_xy()
            } else {
                crate::GeometrySpace {
                    segments: crate::SegmentModel::CoordinateLinear,
                    frame: CoordinateFrame::Cartesian {
                        name: "local".into(),
                        unit: crate::LinearUnit::metre(),
                    },
                    ..crate::GeometrySpace::wgs84_xy()
                }
            };
            let polygon = json!({"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]]]});
            let admit =
                |raw| crate::admit_geometry(&crate::Gv::from(&raw), &space, &crate::STANDARD);
            let point =
                admit(json!({"type":"Point","coordinates":[2.123456789123,48.123456789123]}))?;
            assert_eq!(centroid(&point, &mut GeometryWork::default())?, point);
            let expected = centroid(&admit(polygon.clone())?, &mut GeometryWork::default())?;
            let collection = admit(
                json!({"type":"GeometryCollection","geometries":[polygon,polygon,{"type":"Point","coordinates":[80,80]}]}),
            )?;
            let actual = centroid(&collection, &mut GeometryWork::default())?;
            assert_eq!(actual.space, space);
            let (Coords::Point(a), Coords::Point(b)) = (actual.coords, expected.coords) else {
                anyhow::bail!("points")
            };
            assert!((a[0] - b[0]).abs() < 1e-10 && (a[1] - b[1]).abs() < 1e-10);
            if !spherical {
                assert!((a[0] - 1.).abs() < 1e-12 && (a[1] - 1.).abs() < 1e-12);
            }
            let empty = admit(json!({"type":"GeometryCollection","geometries":[]}))?;
            assert_eq!(
                centroid(&empty, &mut GeometryWork::default())?.coords,
                Coords::Empty
            );
            assert!(centroid(&collection, &mut GeometryWork::with_limits(0, 0)).is_err());
        }
        Ok(())
    }

    #[test]
    fn spherical_area_centroid_stays_accurate_from_centimetre_to_global_scale() -> anyhow::Result<()>
    {
        let space = crate::GeometrySpace::wgs84_xy();
        let admit = |raw| crate::admit_geometry(&crate::Gv::from(&raw), &space, &crate::STANDARD);
        let point_of = |geometry: &Geometry| -> anyhow::Result<Pos> {
            let result = centroid(geometry, &mut GeometryWork::default())?;
            let Coords::Point(p) = result.coords else { anyhow::bail!("expected point") };
            Ok(p)
        };

        // Centimetre-scale squares (1.1 cm, 2.2 cm, 11 cm) at equator and mid-latitude must
        // neither refuse nor drift outside the square.
        for (lon0, lat0) in [(0.0, 0.0), (45.0, 45.0), (-120.0, -70.0)] {
            for size in [1e-7, 2e-7, 1e-6] {
                let square = admit(json!({
                    "type": "Polygon",
                    "coordinates": [[[lon0, lat0], [lon0 + size, lat0], [lon0 + size, lat0 + size], [lon0, lat0 + size], [lon0, lat0]]]
                }))?;
                let c = point_of(&square)?;
                assert!(
                    c[0] > lon0 && c[0] < lon0 + size && c[1] > lat0 && c[1] < lat0 + size,
                    "({lon0},{lat0}) size={size} centroid {c:?} fell outside square",
                );
                let tol = size * 1e-3;
                assert!(
                    (c[0] - (lon0 + size / 2.0)).abs() < tol
                        && (c[1] - (lat0 + size / 2.0)).abs() < tol,
                    "({lon0},{lat0}) size={size} centroid {c:?}",
                );
            }
        }

        // Large 10-degree square.
        let ten = admit(json!({
            "type": "Polygon",
            "coordinates": [[[0.0, 0.0], [10.0, 0.0], [10.0, 10.0], [0.0, 10.0], [0.0, 0.0]]]
        }))?;
        let c10 = point_of(&ten)?;
        assert!((c10[0] - 5.0).abs() < 1e-6 && c10[1] > 4.9 && c10[1] < 5.1, "{c10:?}");

        // Antimeridian-crossing squares (both centimetre-scale and 10-degree).
        for half in [5e-8, 5.0] {
            let seam = admit(json!({
                "type": "Polygon",
                "coordinates": [[[180.0 - half, 10.0], [-180.0 + half, 10.0], [-180.0 + half, 10.0 + 2.0 * half], [180.0 - half, 10.0 + 2.0 * half], [180.0 - half, 10.0]]]
            }))?;
            let cs = point_of(&seam)?;
            assert!((cs[0].abs() - 180.0).abs() < 1e-6, "half={half} cs={cs:?}");
            assert!((cs[1] - (10.0 + half)).abs() < half * 0.1 + 1e-9, "half={half} cs={cs:?}");
        }

        // Polar cap around North Pole.
        let cap = admit(json!({
            "type": "Polygon",
            "coordinates": [[[0.0, 80.0], [120.0, 80.0], [-120.0, 80.0], [0.0, 80.0]]]
        }))?;
        let cp = point_of(&cap)?;
        assert!((cp[1] - 90.0).abs() < 1e-9, "{cp:?}");

        // Holed polygons (both sub-metre and 10-degree) retain exact centered centroid.
        let small_holed = admit(json!({
            "type": "Polygon",
            "coordinates": [
                [[10.0, 20.0], [10.0 + 1e-6, 20.0], [10.0 + 1e-6, 20.0 + 1e-6], [10.0, 20.0 + 1e-6], [10.0, 20.0]],
                [[10.0 + 2.5e-7, 20.0 + 2.5e-7], [10.0 + 2.5e-7, 20.0 + 7.5e-7], [10.0 + 7.5e-7, 20.0 + 7.5e-7], [10.0 + 7.5e-7, 20.0 + 2.5e-7], [10.0 + 2.5e-7, 20.0 + 2.5e-7]]
            ]
        }))?;
        let ch = point_of(&small_holed)?;
        assert!((ch[0] - (10.0 + 5e-7)).abs() < 1e-9 && (ch[1] - (20.0 + 5e-7)).abs() < 1e-9, "{ch:?}");

        // Symmetric equatorial band cancels cleanly on the sphere.
        let band = admit(json!({
            "type": "Polygon",
            "coordinates": [
                [[0.0, -10.0], [90.0, -10.0], [180.0, -10.0], [-90.0, -10.0], [0.0, -10.0]],
                [[0.0, 10.0], [-90.0, 10.0], [180.0, 10.0], [90.0, 10.0], [0.0, 10.0]]
            ]
        }))?;
        let err = centroid(&band, &mut GeometryWork::default()).expect_err("symmetric band cancels");
        assert!(err.message.contains("cancels on the sphere"), "{err:?}");

        // Tiny near-pole edge far from the loop anchor must not falsely refuse as antipodal.
        let near_pole = admit(json!({
            "type": "Polygon",
            "coordinates": [[[45.0, 0.0], [46.0, 0.0], [0.1, 89.99999999999999], [0.0, 89.99999999999999], [45.0, 0.0]]]
        }))?;
        let cnp = point_of(&near_pole)?;
        assert!(cnp[0] > 44.0 && cnp[0] < 47.0 && cnp[1] > 20.0 && cnp[1] < 60.0, "{cnp:?}");

        // Overlapping cm-scale squares in a GeometryCollection with a distant lower-dimensional point
        // anchor fallback on the overlapping area itself rather than the distant point.
        let overlapping_with_distant_point = admit(json!({
            "type": "GeometryCollection",
            "geometries": [
                {"type": "Point", "coordinates": [80.0, 80.0]},
                {"type": "Polygon", "coordinates": [[[0.0, 0.0], [1e-7, 0.0], [1e-7, 1e-7], [0.0, 1e-7], [0.0, 0.0]]]},
                {"type": "Polygon", "coordinates": [[[5e-8, 5e-8], [1.5e-7, 5e-8], [1.5e-7, 1.5e-7], [5e-8, 1.5e-7], [5e-8, 5e-8]]]}
            ]
        }))?;
        let cov = point_of(&overlapping_with_distant_point)?;
        assert!(
            (cov[0] - 7.5e-8).abs() < 1e-10 && (cov[1] - 7.5e-8).abs() < 1e-10,
            "expected centroid near (7.5e-8, 7.5e-8), got {cov:?}",
        );

        // Subsequent closed loops stay locally anchored even after an earlier overlapping
        // polygon pair flushed open fragments to the lazy global anchor (member-order invariant).
        let overlap_a = json!({"type": "Polygon", "coordinates": [[[80.0, 80.0], [80.0 + 1e-7, 80.0], [80.0 + 1e-7, 80.0 + 1e-7], [80.0, 80.0 + 1e-7], [80.0, 80.0]]]});
        let overlap_b = json!({"type": "Polygon", "coordinates": [[[80.0 + 5e-8, 80.0 + 5e-8], [80.0 + 1.5e-7, 80.0 + 5e-8], [80.0 + 1.5e-7, 80.0 + 1.5e-7], [80.0 + 5e-8, 80.0 + 1.5e-7], [80.0 + 5e-8, 80.0 + 5e-8]]]});
        let disjoint = json!({"type": "Polygon", "coordinates": [[[0.0, 0.0], [1e-7, 0.0], [1e-7, 1e-7], [0.0, 1e-7], [0.0, 0.0]]]});
        let forward = point_of(&admit(json!({
            "type": "GeometryCollection",
            "geometries": [overlap_a.clone(), overlap_b.clone(), disjoint.clone()]
        }))?)?;
        let reversed = point_of(&admit(json!({
            "type": "GeometryCollection",
            "geometries": [disjoint, overlap_a, overlap_b]
        }))?)?;
        assert!(
            (forward[0] - reversed[0]).abs() < 1e-9 && (forward[1] - reversed[1]).abs() < 1e-9,
            "member order changed spherical area centroid: forward={forward:?} reversed={reversed:?}",
        );
        Ok(())
    }

    #[test]
    fn cartesian_boundary_origin_ignores_distant_lower_dimensional_members() -> anyhow::Result<()> {
        let space = crate::GeometrySpace {
            segments: crate::SegmentModel::CoordinateLinear,
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: crate::LinearUnit::metre(),
            },
            ..crate::GeometrySpace::wgs84_xy()
        };
        let admit = |raw| crate::admit_geometry(&crate::Gv::from(&raw), &space, &crate::STANDARD);
        let area_gc = admit(json!({
            "type": "GeometryCollection",
            "geometries": [
                {"type": "Point", "coordinates": [1e10, 1e10]},
                {"type": "Polygon", "coordinates": [[[0.0, 0.0], [1e-4, 0.0], [1e-4, 1e-4], [0.0, 1e-4], [0.0, 0.0]]]}
            ]
        }))?;
        let Coords::Point(ca) = centroid(&area_gc, &mut GeometryWork::default())?.coords else {
            anyhow::bail!("expected point")
        };
        assert!((ca[0] - 5e-5).abs() < 1e-12 && (ca[1] - 5e-5).abs() < 1e-12, "{ca:?}");

        let line_gc = admit(json!({
            "type": "GeometryCollection",
            "geometries": [
                {"type": "Point", "coordinates": [1e10, 1e10]},
                {"type": "LineString", "coordinates": [[0.0, 0.0], [1e-4, 0.0]]}
            ]
        }))?;
        let Coords::Point(cl) = centroid(&line_gc, &mut GeometryWork::default())?.coords else {
            anyhow::bail!("expected point")
        };
        assert!((cl[0] - 5e-5).abs() < 1e-12 && cl[1].abs() < 1e-12, "{cl:?}");
        Ok(())
    }

    #[test]
    fn eulerian_loop_stitching_handles_disjoint_overlapping_spherical_clusters() -> anyhow::Result<()> {
        let space = crate::GeometrySpace::wgs84_xy();
        let admit = |raw| crate::admit_geometry(&crate::Gv::from(&raw), &space, &crate::STANDARD);
        let square = |lon: f64, lat: f64, size: f64| {
            json!({
                "type": "Polygon",
                "coordinates": [[[lon, lat], [lon + size, lat], [lon + size, lat + size], [lon, lat + size], [lon, lat]]]
            })
        };
        let point_of = |geometry: &Geometry| -> anyhow::Result<Pos> {
            let result = centroid(geometry, &mut GeometryWork::default())?;
            let Coords::Point(p) = result.coords else { anyhow::bail!("expected point") };
            Ok(p)
        };

        // Two disjoint overlapping cm-scale clusters at (0, 0) and (90, 0) with equal areas: `90 + SIZE` is exact.
        const SIZE: f64 = 1.0 / 8_388_608.0;
        let c1_a = square(0.0, 0.0, SIZE);
        let c1_b = square(SIZE / 2.0, SIZE / 2.0, SIZE);
        let c2_a = square(90.0, 0.0, SIZE);
        let c2_b = square(90.0 + SIZE / 2.0, SIZE / 2.0, SIZE);
        let forward = point_of(&admit(json!({
            "type": "GeometryCollection",
            "geometries": [c1_a.clone(), c1_b.clone(), c2_a.clone(), c2_b.clone()]
        }))?)?;
        let reversed = point_of(&admit(json!({
            "type": "GeometryCollection",
            "geometries": [c2_a, c2_b, c1_a, c1_b]
        }))?)?;
        assert!(
            (forward[0] - 45.0).abs() < 1e-6 && forward[1].abs() < 1e-6,
            "expected centroid near (45, 0), got {forward:?}",
        );
        assert!(
            (forward[0] - reversed[0]).abs() < 1e-9 && (forward[1] - reversed[1]).abs() < 1e-9,
            "member order changed spherical cluster centroid: forward={forward:?} reversed={reversed:?}",
        );
        Ok(())
    }

    #[test]
    fn cartesian_utm_multipolygon_and_extreme_scale_lines_avoid_cancellation_and_overflow() -> anyhow::Result<()> {
        let space = crate::GeometrySpace {
            segments: crate::SegmentModel::CoordinateLinear,
            frame: CoordinateFrame::Cartesian {
                name: "utm".into(),
                unit: crate::LinearUnit::metre(),
            },
            ..crate::GeometrySpace::wgs84_xy()
        };
        let admit = |raw| crate::admit_geometry(&crate::Gv::from(&raw), &space, &crate::STANDARD);
        let point_of = |geometry: &Geometry| -> anyhow::Result<Pos> {
            let result = centroid(geometry, &mut GeometryWork::default())?;
            let Coords::Point(p) = result.coords else { anyhow::bail!("expected point") };
            Ok(p)
        };

        for size in [0.0078125_f64, 0.01_f64] {
            let far = 5_000_000.0_f64;
            let mp = admit(json!({
                "type": "MultiPolygon",
                "coordinates": [
                    [[[0.0, 0.0], [size, 0.0], [size, size], [0.0, size], [0.0, 0.0]]],
                    [[[far, far], [far + size, far], [far + size, far + size], [far, far + size], [far, far]]]
                ]
            }))?;
            let c = point_of(&mp)?;
            let far_size = (far + size) - far;
            let share = far_size * far_size / (size * size + far_size * far_size);
            let expected = (1.0 - share) * (size / 2.0) + share * (far + far_size / 2.0);
            assert!(
                (c[0] - expected).abs() < 1e-6 && (c[1] - expected).abs() < 1e-6,
                "size={size}: expected ({expected}, {expected}), got {c:?}",
            );
        }

        // Extreme-scale Cartesian LineStrings must not overflow anchor * total or underflow moment.
        let huge = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[1e200, 0.0], [1e200, 1e150]]),
            space.clone(),
        );
        let ch = point_of(&huge)?;
        assert_eq!(ch, [1e200, 5e149]);

        let tiny = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[1e-200, 0.0], [1e-200, 1e-200]]),
            space,
        );
        let ct = point_of(&tiny)?;
        assert_eq!(ct, [1e-200, 5e-201]);
        Ok(())
    }

    #[test]
    fn cartesian_centroids_reach_the_ends_of_binary64() -> anyhow::Result<()> {
        let space = crate::GeometrySpace {
            segments: crate::SegmentModel::CoordinateLinear,
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: crate::LinearUnit::metre(),
            },
            ..crate::GeometrySpace::wgs84_xy()
        };
        let end = 1e308;
        let square = vec![[-end, -end], [end, -end], [end, end], [-end, end], [-end, -end]];
        for (kind, coords) in [
            (Kind::Polygon, Coords::Lines(vec![square])),
            (Kind::LineString, Coords::Points(vec![[-end, 0.0], [end, 0.0]])),
            (Kind::MultiPoint, Coords::MultiPoint(vec![Some([-end, 0.0]), Some([end, 0.0])])),
        ] {
            let input = Geometry::new(kind, coords, space.clone());
            let centre = centroid(&input, &mut GeometryWork::default())?;
            assert_eq!(centre.coords, Coords::Point([0.0, 0.0]), "{kind:?}");
        }
        Ok(())
    }

    #[test]
    fn a_thin_strip_has_a_centre_and_a_strip_of_no_width_has_none() -> anyhow::Result<()> {
        let space = crate::GeometrySpace::wgs84_xy();
        let strip = |length: f64, width: f64| Geometry::new(
            Kind::Polygon,
            Coords::Lines(vec![vec![[0.0, 0.0], [length, 0.0], [length, width], [0.0, width], [0.0, 0.0]]]),
            space.clone(),
        );
        for (length, width) in [(60.0, 5e-9), (170.0, 5e-8)] {
            let result = centroid(&strip(length, width), &mut GeometryWork::default())?;
            let Coords::Point(p) = result.coords else { anyhow::bail!("expected point") };
            assert!((p[0] - length / 2.0).abs() < 1e-3 && p[1].abs() < 1e-3, "{length} x {width}: {p:?}");
        }
        assert!(centroid(&strip(60.0, 1e-300), &mut GeometryWork::default()).is_err());
        Ok(())
    }

    #[test]
    fn an_edge_just_short_of_half_a_turn_has_a_centre() -> anyhow::Result<()> {
        // The first edge passes over the north pole, and the other two lie on one great ellipse through latitude 45. The
        // area on the left is all but the lune between them.
        for text in ["POLYGON ((0 0, 180 1e-153, 90 45, 0 0))", "POLYGON ((0 0, 180 1e-165, 90 45, 0 0))"] {
            let space = crate::GeometrySpace::wgs84_xy();
            let area = crate::wkt::decode_with_work(text, &space, &crate::STANDARD, &mut GeometryWork::default())?;
            let Coords::Point(p) = centroid(&area, &mut GeometryWork::default())?.coords else {
                anyhow::bail!("expected point")
            };
            assert!((p[0] + 90.0).abs() < 1e-9 && (p[1] + 67.51995968125657).abs() < 1e-9, "{text}: {p:?}");
        }
        Ok(())
    }

    #[test]
    fn the_centre_of_a_strip_lies_within_its_width() -> anyhow::Result<()> {
        let space = crate::GeometrySpace::wgs84_xy();
        let strip = |west: Pos, east: Pos, width: f64| Geometry::new(
            Kind::Polygon,
            Coords::Lines(vec![vec![west, east, [east[0], east[1] + width], [west[0], west[1] + width], west]]),
            space.clone(),
        );
        let centre = |value: &Geometry| -> anyhow::Result<Pos> {
            let Coords::Point(p) = centroid(value, &mut GeometryWork::default())?.coords else {
                anyhow::bail!("expected point")
            };
            Ok(p)
        };
        for width in [5e-9, 1e-10, 1e-12] {
            let p = centre(&strip([0.0, 0.0], [60.0, 0.0], width))?;
            assert!((p[0] - 30.0).abs() < 1e-9 && p[1] > 0.0 && p[1] < width, "{width}: {p:?}");
        }
        // Narrower than the rounding of its vertices, it has no centre instead of one far away.
        let refusal = centroid(&strip([0.0, 0.0], [60.0, 0.0], 1e-13), &mut GeometryWork::default())
            .expect_err("too thin");
        assert!(refusal.message.contains("cancels on the sphere"), "{refusal:?}");

        // Away from the equator the centre stays within a width of the plane of a long side.
        let (west, east, width) = ([-20.0, 12.0], [35.0, 51.0], 5e-9_f64);
        let p = centre(&strip(west, east, width))?;
        let normal = crate::arcs::unit(crate::vector::cross(crate::arcs::direction(west), crate::arcs::direction(east)));
        let away = crate::vector::dot(normal, crate::arcs::unit(crate::arcs::direction(p)));
        assert!(p[0] > -20.0 && p[0] < 35.0 && away.abs() < width.to_radians(), "{p:?} {away}");
        Ok(())
    }

    #[test]
    fn oblique_nearly_antipodal_edges_keep_accurate_centroids() -> anyhow::Result<()> {
        let space = crate::GeometrySpace::wgs84_xy();
        let decode = |text: &str| {
            crate::wkt::decode_with_work(text, &space, &crate::STANDARD, &mut GeometryWork::default())
        };
        let centre = |text: &str| -> anyhow::Result<Pos> {
            let value = decode(text)?;
            let Coords::Point(p) = centroid(&value, &mut GeometryWork::default())?.coords else {
                anyhow::bail!("expected point")
            };
            Ok(p)
        };

        let poly = centre("POLYGON ((57 45, -123 -44.99999999999999, 0 0, 57 45))")?;
        assert!(
            (poly[0] - (-57.36802053)).abs() < 1e-4 && (poly[1] - 22.55686278).abs() < 1e-4,
            "{poly:?}",
        );

        let shallow = centre("LINESTRING (45 0.1, -135 -0.09999999999999999)")?;
        assert!(shallow[0].is_finite() && shallow[1].is_finite(), "{shallow:?}");

        let oblique = centre("LINESTRING (45 45, -135 -44.99999999999999)")?;
        assert!(
            (oblique[0] - (-135.0)).abs() < 1e-2 && (oblique[1] - 45.192).abs() < 1e-2,
            "{oblique:?}",
        );
        Ok(())
    }
}
