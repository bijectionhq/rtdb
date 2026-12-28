//! Centre of mass of the highest-dimensional nonempty support. Components
//! form a set: duplicate points, overlapping lines and overlapping polygons
//! contribute once. Cartesian support uses Euclidean mass; WGS84 support uses
//! the unit-sphere integral along declared coordinate-linear boundaries.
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
    let domain = if centroid_step::is_linear(weighing) {
        BoundaryDomain::Lines
    } else {
        BoundaryDomain::Areas
    };
    visit_boundary(value, &[value], domain, work, &mut |piece, work| {
        match weighing {
            Weighing::Arc => mass.add_arc(piece.start, piece.end, work)?,
            Weighing::Sector => sectors.add_edge(piece.start, piece.end, side(piece.interior_left), work)?,
            Weighing::Segment => {
                let anchor = *origin.get_or_insert(piece.start);
                mass.add_segment(anchor, piece.start, piece.end);
            },
            Weighing::Triangle => {
                let anchor = *origin.get_or_insert(piece.start);
                mass.add_triangle(from(anchor, piece.start), from(anchor, piece.end), side(piece.interior_left));
            },
        }
        Ok(false)
    })?;
    if matches!(weighing, Weighing::Sector) {
        sectors.finish(&mut mass);
    }
    if centroid_step::returns_to_origin(weighing, mass.total == 0.0) {
        if let Some(anchor) = origin {
            mass.add([anchor[0] * mass.total, anchor[1] * mass.total, 0.0], 0.0);
        }
    }
    Ok(mass)
}

fn from(origin: Pos, point: Pos) -> Pos {
    [point[0] - origin[0], point[1] - origin[1]]
}

/// The sign of what an edge adds to an area.
fn side(interior_left: bool) -> f64 {
    if interior_left { 1.0 } else { -1.0 }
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
    anchor: [f64; 3], a: [f64; 3], b: [f64; 3], side: f64,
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
    Ok(vec_scale(vec_add(du_x_dv, curved), 0.5 * side))
}

struct SectorChain {
    start_key: [u64; 3],
    start_vec: [f64; 3],
    end_key: [u64; 3],
    end_vec: [f64; 3],
    side: f64,
    moment: [f64; 3],
    total: f64,
}

/// Accumulates spherical area moments with a local anchor per closed boundary
/// loop, falling back via an exact shift to a lazy area anchor if exposed edges
/// from overlapping polygons arrive out of loop order.
struct SectorMass {
    global_anchor: Option<[f64; 3]>,
    moment: [f64; 3],
    total: f64,
    chain: Option<SectorChain>,
}

impl SectorMass {
    fn new() -> Self {
        Self {
            global_anchor: None,
            moment: [0.0; 3],
            total: 0.0,
            chain: None,
        }
    }

    fn flush_to_global(&mut self, chain: SectorChain) {
        let anchor = *self.global_anchor.get_or_insert(chain.start_vec);
        let shift = vec_scale(
            crate::vector::cross(
                unit_delta(chain.start_vec, anchor),
                unit_delta(chain.end_vec, chain.start_vec),
            ),
            0.5 * chain.side,
        );
        let shifted = vec_add(chain.moment, shift);
        self.moment = vec_add(self.moment, shifted);
        self.total += chain.total.max(vec_norm(shifted));
    }

    fn add_edge(
        &mut self, start: Pos, end: Pos, side: f64, work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        work.charge(1)?;
        let start_dir = crate::arcs::direction(start);
        let end_dir = crate::arcs::direction(end);
        let start_key = crate::arcs::vertex_key(start_dir);
        let end_key = crate::arcs::vertex_key(end_dir);
        let a = crate::arcs::unit(start_dir);
        let b = crate::arcs::unit(end_dir);
        match self.chain.take() {
            Some(mut chain) if start_key == chain.end_key && side == chain.side => {
                let term = sector_term(chain.start_vec, a, b, side)?;
                chain.moment = vec_add(chain.moment, term);
                chain.total += vec_norm(term);
                if end_key == chain.start_key {
                    self.moment = vec_add(self.moment, chain.moment);
                    self.total += chain.total;
                } else {
                    chain.end_key = end_key;
                    chain.end_vec = b;
                    self.chain = Some(chain);
                }
            },
            previous => {
                if let Some(chain) = previous {
                    self.flush_to_global(chain);
                }
                let term = sector_term(a, a, b, side)?;
                if end_key == start_key {
                    self.moment = vec_add(self.moment, term);
                    self.total += vec_norm(term);
                } else {
                    self.chain = Some(SectorChain {
                        start_key,
                        start_vec: a,
                        end_key,
                        end_vec: b,
                        side,
                        moment: term,
                        total: vec_norm(term),
                    });
                }
            },
        }
        Ok(())
    }

    fn finish(mut self, mass: &mut Mass) {
        if let Some(chain) = self.chain.take() {
            self.flush_to_global(chain);
        }
        mass.add(self.moment, self.total);
    }
}

/// The mass of the pieces that were seen, and its moment.
#[derive(Default)]
struct Mass {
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

    fn add_segment(&mut self, origin: Pos, start: Pos, end: Pos) {
        let weight = libm::hypot(end[0] - start[0], end[1] - start[1]);
        let (a, b) = (from(origin, start), from(origin, end));
        self.add([(a[0] / 2.0 + b[0] / 2.0) * weight, (a[1] / 2.0 + b[1] / 2.0) * weight, 0.0], weight);
    }

    fn add_triangle(&mut self, a: Pos, b: Pos, side: f64) {
        let twice_area = side * (a[0] * b[1] - b[0] * a[1]);
        self.add(
            [(a[0] + b[0]) * twice_area / 6.0, (a[1] + b[1]) * twice_area / 6.0, 0.0],
            twice_area / 2.0,
        );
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
        Ok([self.moment[0] / self.total, self.moment[1] / self.total])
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
}
