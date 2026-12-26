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
    let origin = first_position(value);
    let mut mass = Mass::default();
    let domain = if centroid_step::is_linear(weighing) {
        BoundaryDomain::Lines
    } else {
        BoundaryDomain::Areas
    };
    visit_boundary(value, &[value], domain, work, &mut |piece, work| {
        match weighing {
            Weighing::Arc => mass.add_arc(piece.start, piece.end, work)?,
            Weighing::Sector => mass.add_sector(piece.start, piece.end, side(piece.interior_left), work)?,
            Weighing::Segment => mass.add_segment(origin, piece.start, piece.end),
            Weighing::Triangle => {
                mass.add_triangle(from(origin, piece.start), from(origin, piece.end), side(piece.interior_left));
            }
        }
        Ok(false)
    })?;
    if centroid_step::returns_to_origin(weighing, mass.total == 0.0) {
        mass.add([origin[0] * mass.total, origin[1] * mass.total, 0.0], 0.0);
    }
    Ok(mass)
}

fn first_position(value: &Geometry) -> Pos {
    let mut first = None;
    value.for_each(|point| {
        first.get_or_insert(*point);
    });
    first.unwrap_or([0.0; 2])
}

fn from(origin: Pos, point: Pos) -> Pos {
    [point[0] - origin[0], point[1] - origin[1]]
}

/// The sign of what an edge adds to an area.
fn side(interior_left: bool) -> f64 {
    if interior_left { 1.0 } else { -1.0 }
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

    /// The moment of an area is half the sum of its edges' ω times their unit normals.
    fn add_sector(&mut self, start: Pos, end: Pos, side: f64, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        work.charge(1)?;
        let (a, t, omega) = crate::measure::arc_frame(start, end)?;
        self.add(crate::vector::cross(a, t).map(|normal| side * (omega * normal / 2.0)), omega / 2.0);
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
}
