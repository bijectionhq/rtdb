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
use centroid_step::{Meridian, Support, Weighing};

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
        mass.origin = anchor;
        for point in points {
            work.charge(1)?;
            let delta = from(anchor, point);
            mass.add([delta[0], delta[1], 0.0], 1.0);
        }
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
    let mut origin: Option<Pos> = None;
    let mut mass = Mass::default();
    let mut sectors = SectorMass::new();
    let mut segments = SegmentMass::new();
    let mut planar = PlanarMass::new();
    let domain = if centroid_step::is_linear(weighing) {
        BoundaryDomain::Lines
    } else {
        BoundaryDomain::Areas
    };
    visit_boundary(value, &[value], domain, work, &mut |piece, work| {
        match weighing {
            Weighing::Arc => mass.add_arc(piece.start, piece.end, work)?,
            Weighing::Sector => sectors.add_edge(piece.start, piece.end, piece.interior_left, work)?,
            Weighing::Segment => segments.add_edge(piece.start, piece.end, work)?,
            Weighing::Triangle => planar.add_edge(piece.start, piece.end, piece.interior_left, work)?,
        }
        Ok(false)
    })?;
    match weighing {
        Weighing::Arc => {},
        Weighing::Sector => sectors.finish(&mut mass, work)?,
        Weighing::Segment => {
            if let Some((anchor, offset, total)) = segments.finish() {
                origin = Some(anchor);
                mass.add([offset[0], offset[1], 0.0], total);
            }
        },
        Weighing::Triangle => {
            if let Some((anchor, offset, total)) = planar.finish(work)? {
                origin = Some(anchor);
                mass.add([offset[0], offset[1], 0.0], total);
            }
        },
    }
    if centroid_step::returns_to_origin(weighing, mass.total == 0.0)
        && let Some(anchor) = origin
    {
        mass.origin = anchor;
    }
    Ok(mass)
}

fn from(origin: Pos, point: Pos) -> Pos {
    [point[0] - origin[0], point[1] - origin[1]]
}

fn planar_key(point: Pos) -> [u64; 2] {
    [(point[0] + 0.0).to_bits(), (point[1] + 0.0).to_bits()]
}

fn vec_add(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [a[0] + b[0], a[1] + b[1], a[2] + b[2]]
}

fn vec_sub(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [a[0] - b[0], a[1] - b[1], a[2] - b[2]]
}

fn vec_scale(a: [f64; 3], s: f64) -> [f64; 3] {
    [a[0] * s, a[1] * s, a[2] * s]
}

fn vec_norm(a: [f64; 3]) -> f64 {
    libm::hypot(libm::hypot(a[0], a[1]), a[2])
}

/// `a - anchor` on the unit sphere without `cos(ε) - 1` radial cancellation
/// when `a` lies in `anchor`'s open hemisphere.
fn unit_delta(a: [f64; 3], anchor: [f64; 3]) -> [f64; 3] {
    if crate::vector::dot(a, anchor) <= 0.0 {
        return vec_sub(a, anchor);
    }
    let raw = vec_sub(a, anchor);
    let proj = crate::vector::dot(raw, anchor);
    let perp = vec_sub(raw, vec_scale(anchor, proj));
    let perp_sq = crate::vector::dot(perp, perp);
    let par = -perp_sq / (1.0 + libm::sqrt((1.0 - perp_sq).max(0.0)));
    vec_add(perp, vec_scale(anchor, par))
}

/// One edge's exact contribution to the unit-sphere area moment anchored at
/// `anchor`: over any closed loop, `∑ (a - anchor) × (b - anchor) == ∑ a × b`,
/// so subtracting `anchor` eliminates O(ε) tangential cancellation while
/// keeping `½ ∑ ω n = ½ ∑ [(a - anchor) × (b - anchor) + (ω / sin ω - 1)(a × b)]`
/// exact at every scale.
fn sector_term(
    anchor: [f64; 3], a: [f64; 3], b: [f64; 3],
) -> Result<[f64; 3], GeometryRefusal> {
    let ab = unit_delta(b, a);
    let chord = vec_norm(ab);
    if chord == 0.0 {
        return Ok([0.0; 3]);
    }
    let du = unit_delta(a, anchor);
    let du_x_dv = crate::vector::cross(du, ab);
    let a_x_b = crate::vector::cross(a, ab);
    if a_x_b == [0.0; 3] {
        if crate::vector::dot(a, b) < 0.0 {
            return Err(crate::invalid(
                "An edge joins antipodal vertices, which fix no unique arc",
            ));
        }
        return Ok([0.0; 3]);
    }
    let omega = 2.0 * libm::asin((chord / 2.0).min(1.0));
    let curved = if omega < 1e-2 {
        let w2 = omega * omega;
        let g = w2 * (1.0 / 6.0 + w2 * (7.0 / 360.0 + w2 * (31.0 / 15120.0)));
        vec_scale(a_x_b, g)
    } else {
        vec_scale(crate::arcs::unit(a_x_b), omega - libm::sin(omega))
    };
    Ok(vec_scale(vec_add(du_x_dv, curved), 0.5))
}

struct SectorEdge {
    start_key: [u64; 3],
    end_key: [u64; 3],
    start_vec: [f64; 3],
    end_vec: [f64; 3],
}

/// Accumulates spherical area moments by stitching exposed boundary pieces into
/// Eulerian loops so every connected boundary component is anchored locally at
/// one of its own vertices, independent of member order.
struct SectorMass {
    outgoing: BTreeMap<[u64; 3], Vec<SectorEdge>>,
}

impl SectorMass {
    fn new() -> Self {
        Self { outgoing: BTreeMap::new() }
    }

    fn add_edge(
        &mut self, start: Pos, end: Pos, interior_left: bool, work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        work.charge(1)?;
        let (from_pos, to_pos) = if interior_left { (start, end) } else { (end, start) };
        let start_dir = crate::arcs::direction(from_pos);
        let end_dir = crate::arcs::direction(to_pos);
        let start_key = crate::arcs::vertex_key(start_dir);
        let end_key = crate::arcs::vertex_key(end_dir);
        if start_key == end_key {
            return Ok(());
        }
        work.allocate(std::mem::size_of::<SectorEdge>() + 32)?;
        self.outgoing.entry(start_key).or_default().push(SectorEdge {
            start_key,
            end_key,
            start_vec: crate::arcs::unit(start_dir),
            end_vec: crate::arcs::unit(end_dir),
        });
        Ok(())
    }

    fn pop_edge(&mut self, key: &[u64; 3]) -> Option<SectorEdge> {
        let edges = self.outgoing.get_mut(key)?;
        let edge = edges.pop();
        let empty = edges.is_empty();
        if empty {
            self.outgoing.remove(key);
        }
        edge
    }

    fn finish(mut self, mass: &mut Mass, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let mut stack: Vec<SectorEdge> = Vec::new();
        let mut circuit: Vec<SectorEdge> = Vec::new();
        while let Some(start_key) = self.outgoing.keys().next().copied() {
            stack.clear();
            circuit.clear();
            let mut cur = start_key;
            loop {
                work.charge(1)?;
                if let Some(edge) = self.pop_edge(&cur) {
                    cur = edge.end_key;
                    stack.push(edge);
                } else if let Some(edge) = stack.pop() {
                    cur = edge.start_key;
                    circuit.push(edge);
                } else {
                    break;
                }
            }
            circuit.reverse();
            let (Some(first), Some(last)) = (circuit.first(), circuit.last()) else {
                continue;
            };
            let closed = first.start_key == last.end_key
                && circuit.windows(2).all(|pair| match pair {
                    [a, b] => a.end_key == b.start_key,
                    _ => false,
                });
            if closed {
                let anchor = first.start_vec;
                let mut loop_moment = [0.0; 3];
                let mut loop_total = 0.0;
                for edge in &circuit {
                    let term = sector_term(anchor, edge.start_vec, edge.end_vec)?;
                    loop_moment = vec_add(loop_moment, term);
                    loop_total += vec_norm(term);
                }
                mass.add(loop_moment, loop_total);
            } else {
                let mut trail_moment = [0.0; 3];
                for edge in &circuit {
                    let term = sector_term([0.0; 3], edge.start_vec, edge.end_vec)?;
                    trail_moment = vec_add(trail_moment, term);
                }
                mass.add(trail_moment, vec_norm(trail_moment));
            }
        }
        Ok(())
    }
}

struct PlanarEdge {
    start_key: [u64; 2],
    end_key: [u64; 2],
    start: Pos,
    end: Pos,
}

/// Accumulates Cartesian area moments by stitching exposed boundary pieces into
/// Eulerian loops, computing each loop's area and centroid locally with scale
/// normalization to prevent UTM-scale cancellation and extreme-scale overflow.
struct PlanarMass {
    outgoing: BTreeMap<[u64; 2], Vec<PlanarEdge>>,
}

impl PlanarMass {
    fn new() -> Self {
        Self { outgoing: BTreeMap::new() }
    }

    fn add_edge(
        &mut self, start: Pos, end: Pos, interior_left: bool, work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        work.charge(1)?;
        let (from_pos, to_pos) = if interior_left { (start, end) } else { (end, start) };
        let (start_key, end_key) = (planar_key(from_pos), planar_key(to_pos));
        if start_key == end_key {
            return Ok(());
        }
        work.allocate(std::mem::size_of::<PlanarEdge>() + 32)?;
        self.outgoing.entry(start_key).or_default().push(PlanarEdge {
            start_key,
            end_key,
            start: from_pos,
            end: to_pos,
        });
        Ok(())
    }

    fn pop_edge(&mut self, key: &[u64; 2]) -> Option<PlanarEdge> {
        let edges = self.outgoing.get_mut(key)?;
        let edge = edges.pop();
        let empty = edges.is_empty();
        if empty {
            self.outgoing.remove(key);
        }
        edge
    }

    fn finish(mut self, work: &mut GeometryWork) -> Result<Option<(Pos, [f64; 2], f64)>, GeometryRefusal> {
        let mut stack: Vec<PlanarEdge> = Vec::new();
        let mut circuit: Vec<PlanarEdge> = Vec::new();
        let mut loops: Vec<(f64, f64, Pos)> = Vec::new();
        while let Some(start_key) = self.outgoing.keys().next().copied() {
            stack.clear();
            circuit.clear();
            let mut cur = start_key;
            loop {
                work.charge(1)?;
                if let Some(edge) = self.pop_edge(&cur) {
                    cur = edge.end_key;
                    stack.push(edge);
                } else if let Some(edge) = stack.pop() {
                    cur = edge.start_key;
                    circuit.push(edge);
                } else {
                    break;
                }
            }
            circuit.reverse();
            let (Some(first), Some(last)) = (circuit.first(), circuit.last()) else {
                continue;
            };
            let closed = first.start_key == last.end_key
                && circuit.windows(2).all(|pair| match pair {
                    [a, b] => a.end_key == b.start_key,
                    _ => false,
                });
            let origin = if closed { first.start } else { [0.0, 0.0] };
            let scale = circuit.iter().fold(0.0_f64, |m, e| {
                let a = from(origin, e.start);
                let b = from(origin, e.end);
                m.max(a[0].abs()).max(a[1].abs()).max(b[0].abs()).max(b[1].abs())
            });
            if scale == 0.0 || !scale.is_finite() {
                continue;
            }
            let mut norm_twice_area = 0.0;
            let mut norm_mx = 0.0;
            let mut norm_my = 0.0;
            for edge in &circuit {
                let a = [(edge.start[0] - origin[0]) / scale, (edge.start[1] - origin[1]) / scale];
                let b = [(edge.end[0] - origin[0]) / scale, (edge.end[1] - origin[1]) / scale];
                let cross = a[0] * b[1] - b[0] * a[1];
                norm_twice_area += cross;
                norm_mx += (a[0] + b[0]) * cross;
                norm_my += (a[1] + b[1]) * cross;
            }
            if norm_twice_area != 0.0 {
                let denom = 3.0 * norm_twice_area;
                let centroid = [
                    origin[0] + scale * (norm_mx / denom),
                    origin[1] + scale * (norm_my / denom),
                ];
                work.allocate(std::mem::size_of::<(f64, f64, Pos)>())?;
                loops.push((norm_twice_area, scale, centroid));
            }
        }
        let Some(&(_, _, base)) = loops.first() else {
            return Ok(None);
        };
        let max_scale = loops.iter().map(|(_, s, _)| *s).fold(0.0_f64, f64::max);
        let mut total_r = 0.0;
        for &(norm_twice_area, scale, _) in &loops {
            let ratio = scale / max_scale;
            total_r += norm_twice_area * ratio * ratio;
        }
        if total_r == 0.0 || !total_r.is_finite() {
            return Ok(None);
        }
        let mut offset = [0.0, 0.0];
        for &(norm_twice_area, scale, center) in &loops {
            let ratio = scale / max_scale;
            let weight = (norm_twice_area * ratio * ratio) / total_r;
            offset[0] += weight * (center[0] - base[0]);
            offset[1] += weight * (center[1] - base[1]);
        }
        Ok(Some((base, offset, 1.0)))
    }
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

    fn finish(self) -> Option<(Pos, [f64; 2], f64)> {
        let &(anchor, _) = self.segments.first()?;
        let max_weight = self
            .segments
            .iter()
            .map(|&(s, e)| libm::hypot(e[0] - s[0], e[1] - s[1]))
            .fold(0.0_f64, f64::max);
        if max_weight == 0.0 || !max_weight.is_finite() {
            return None;
        }
        let mut total_w = 0.0;
        for &(s, e) in &self.segments {
            total_w += libm::hypot(e[0] - s[0], e[1] - s[1]) / max_weight;
        }
        if total_w == 0.0 || !total_w.is_finite() {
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
        Some((anchor, offset, 1.0))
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
        if centroid_step::cancels(norm.is_finite(), norm <= self.total.abs() * 1e-9) {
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
}
