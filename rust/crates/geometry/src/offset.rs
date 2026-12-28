//! The metric constructions behind `realize`: `buffer` (the offset
//! `{p : sep(p, of) <= r}`) and the re-expression of a value through a map
//! of positions (`densify` and `recast`).
//!
//! A buffer is the union of `of`'s areas and, around each of its pieces (a
//! point, or an edge), the stadium of positions within `r` of it: two offset
//! curves and two caps, as chords between offset positions. A chord of a
//! circle or of an offset curve lies inside it and its ends on it, so a
//! stadium is held inside the exact set (`inner`) with its offset positions
//! at `r`, and around it (`outer`) with them at `r / cos(π/N)`. Each stadium
//! is measured: its boundary's distance to its piece, sampled at every vertex
//! and minimized along every chord, sets its Hausdorff bound and corrects its
//! radius until its side holds by a margin larger than the rounding of the
//! union's crossings. The union of stadiums within δ of theirs, on one side,
//! is within δ of the buffer on that side.
//!
//! A re-expression maps each edge's positions and subdivides the edge until
//! the target edge between mapped positions stays within the bound of the
//! mapped source edge, sampled at its quarter points.
#[path = "offset_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod offset_step;
#[path = "offset_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod offset_w29_step;
use offset_w29_step as bounds;

use serde_json::{
    json,
    Value,
};

use crate::{
    generator::generator_step::Side,
    overlay::{
        self,
        Piece,
    },
    CoordinateFrame,
    Geometry,
    GeometryRefusal,
    GeometryRefusalCode,
    GeometrySpace,
    GeometryWork,
    Pos,
};

impl Side {
    pub(crate) fn parse(side: &str) -> Option<Self> {
        match side {
            "outer" => Some(Self::Outer),
            "inner" => Some(Self::Inner),
            "nearest" => Some(Self::Nearest),
            _ => None,
        }
    }
}

pub(crate) fn bound_refusal(message: impl std::fmt::Display) -> GeometryRefusal {
    GeometryRefusal {
        code: GeometryRefusalCode::SpatialPrecisionLoss,
        message: format!("RealizeBound: {message}"),
        bound: None,
    }
}

fn refused(message: impl std::fmt::Display) -> GeometryRefusal {
    crate::invalid(format!("realize: {message}"))
}

/// The most vertices a buffer spends on a full turn.
const MAX_TURN: usize = 4096;

/// The position `metres` from `p` at `azimuth` degrees (clockwise from
/// north, or from +y): along the geodesic in WGS84 and on a sphere frame,
/// straight in a plane.
fn offset(space: &GeometrySpace, p: Pos, azimuth: f64, metres: f64) -> Pos {
    match &space.frame {
        CoordinateFrame::Wgs84 => {
            let to = crate::geodesy::direct(p[1], p[0], azimuth, metres);
            [to.lon2, to.lat2]
        },
        CoordinateFrame::Wgs84Sphere { radius_m } => crate::sphere::direct(p, azimuth, metres / radius_m.get()).0,
        CoordinateFrame::Cartesian { unit, .. } => {
            let (sin, cos) = crate::geodesy::sincosd(azimuth);
            let units = metres / unit.metres_per_unit.get();
            [p[0] + units * sin, p[1] + units * cos]
        },
    }
}

/// The length of a piece in metres and its forward azimuth at `from`
/// towards `to`.
fn towards(space: &GeometrySpace, from: Pos, to: Pos) -> (f64, f64, f64) {
    match &space.frame {
        CoordinateFrame::Wgs84 => {
            let solved = crate::geodesy::inverse(from[1], from[0], to[1], to[0]);
            (solved.s12, solved.azi1, solved.azi2)
        },
        CoordinateFrame::Wgs84Sphere { radius_m } => {
            let (sigma, azi1, azi2) = crate::sphere::inverse(from, to);
            (radius_m.get() * sigma, azi1, azi2)
        },
        CoordinateFrame::Cartesian { unit, .. } => {
            let (dx, dy) = (to[0] - from[0], to[1] - from[1]);
            let azimuth = libm::atan2(dx, dy).to_degrees();
            (libm::hypot(dx, dy) * unit.metres_per_unit.get(), azimuth, azimuth)
        },
    }
}

/// The distance in metres from `x` to a piece.
fn distance(space: &GeometrySpace, x: Pos, piece: (Pos, Pos), work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    crate::predicates::space_segment_distance(space, (x, x), piece, f64::INFINITY, work)
}

/// Golden-section search along `[0, 1]` for the interior minimum or maximum of `at`.
fn chord_extremum(
    mut at: impl FnMut(f64) -> Result<f64, GeometryRefusal>,
    maximize: bool,
) -> Result<f64, GeometryRefusal> {
    const R: f64 = 0.618_033_988_749_894_9;
    let (mut lo, mut hi) = (0.0_f64, 1.0_f64);
    let (mut x1, mut x2) = (hi - R * (hi - lo), lo + R * (hi - lo));
    let (mut f1, mut f2) = (at(x1)?, at(x2)?);
    for _ in 0..36 {
        let take_left = if maximize {
            bounds::lies_before(f2, f1)
        } else {
            bounds::lies_before(f1, f2)
        };
        if take_left {
            hi = x2;
            x2 = x1;
            f2 = f1;
            x1 = hi - R * (hi - lo);
            f1 = at(x1)?;
        } else {
            lo = x1;
            x1 = x2;
            f1 = f2;
            x2 = lo + R * (hi - lo);
            f2 = at(x2)?;
        }
    }
    Ok(if maximize { f1.max(f2) } else { f1.min(f2) })
}

/// The least and greatest distance from a closed ring's chords to a piece:
/// minimized along every chord, and also maximized on geographic frames where
/// great-circle chords bow outward past a quarter meridian.
fn measure(space: &GeometrySpace, ring: &[Pos], piece: (Pos, Pos), work: &mut GeometryWork) -> Result<(f64, f64), GeometryRefusal> {
    let geographic = space.frame.is_geographic();
    let (mut least, mut most) = (f64::INFINITY, 0.0_f64);
    for pair in ring.windows(2) {
        work.charge(if geographic { 80 } else { 40 })?;
        let chord = (pair[0], pair[1]);
        let ends = (
            distance(space, chord.0, piece, work)?,
            distance(space, chord.1, piece, work)?,
        );
        least = least.min(ends.0).min(ends.1);
        most = most.max(ends.0).max(ends.1);
        least = least.min(chord_extremum(
            |t| distance(space, crate::generator::along(space, chord, t), piece, work),
            false,
        )?);
        if geographic {
            most = most.max(chord_extremum(
                |t| distance(space, crate::generator::along(space, chord, t), piece, work),
                true,
            )?);
        }
    }
    Ok((least, most))
}

/// The stadium of positions within `radius` of a piece, counterclockwise:
/// `turn` vertices on a full turn, `stations` chords along an edge.
fn stadium(space: &GeometrySpace, piece: (Pos, Pos), radius: f64, turn: usize, stations: usize, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
    let (a, b) = piece;
    let step = 360.0 / turn as f64;
    let mut ring = Vec::new();
    if overlay::key(&space.frame, a) == overlay::key(&space.frame, b) {
        work.charge(turn)?;
        work.allocate(bounds::ring_bytes(turn))?;
        for j in 0..turn {
            ring.push(offset(space, a, -(j as f64) * step, radius));
        }
    } else {
        edge_stadium(space, piece, radius, turn, stations, work, &mut ring)?;
    }
    if !ring.iter().flatten().all(|x| x.is_finite()) {
        return Err(refused("a buffer leaves the numerical domain"));
    }
    closed_ring(&space.frame, ring)
}

/// A ring that ends where it starts, without repeated positions.
fn closed_ring(frame: &CoordinateFrame, mut ring: Vec<Pos>) -> Result<Vec<Pos>, GeometryRefusal> {
    ring.dedup_by(|x, y| overlay::key(frame, *x) == overlay::key(frame, *y));
    while let [first, .., last] = ring.as_slice()
        && overlay::key(frame, *first) == overlay::key(frame, *last)
    {
        ring.pop();
    }
    ring.extend(ring.first().copied());
    if ring.len() < 4 {
        return Err(bound_refusal("a buffer stadium collapses below coordinate resolution"));
    }
    Ok(ring)
}

fn edge_stadium(
    space: &GeometrySpace, piece: (Pos, Pos), radius: f64, turn: usize, stations: usize, work: &mut GeometryWork, ring: &mut Vec<Pos>,
) -> Result<(), GeometryRefusal> {
    let (a, b) = piece;
    let half = offset_step::cap_steps(turn);
    work.charge(offset_step::edge_work(stations, turn))?;
    work.allocate(offset_step::edge_bytes(stations, half))?;
    let (_, start_azimuth, end_azimuth) = towards(space, a, b);
    let stops: Vec<(Pos, f64)> = (0..=stations)
        .map(|i| match offset_step::station_end(i, stations) {
            Some(false) => (a, start_azimuth),
            Some(true) => (b, end_azimuth),
            None => {
                let p = crate::generator::along(space, piece, i as f64 / stations as f64);
                (p, towards(space, p, b).1)
            }
        })
        .collect();
    // Right side forward, the cap round b, the left side back, the cap
    // round a: decreasing azimuth turns counterclockwise.
    for &(p, azimuth) in &stops {
        ring.push(offset(space, p, azimuth + 90.0, radius));
    }
    for j in 1..half {
        ring.push(offset(space, b, end_azimuth + 90.0 - 180.0 * j as f64 / half as f64, radius));
    }
    for &(p, azimuth) in stops.iter().rev() {
        ring.push(offset(space, p, azimuth - 90.0, radius));
    }
    for j in 1..half {
        ring.push(offset(space, a, start_azimuth - 90.0 - 180.0 * j as f64 / half as f64, radius));
    }
    Ok(())
}

/// The pieces of a value a buffer offsets: its points, and the edges of its
/// lines and rings.
fn pieces(geometry: &Geometry) -> Vec<(Pos, Pos)> {
    let mut out = Vec::new();
    if matches!(geometry.kind, crate::Kind::Point | crate::Kind::MultiPoint) {
        geometry.for_each(|p| out.push((*p, *p)));
        return out;
    }
    if let crate::Coords::Collection(members) = &geometry.coords {
        return members.iter().flat_map(pieces).collect();
    }
    for line in geometry.lines() {
        out.extend(line.windows(2).map(|w| (w[0], w[1])));
        if offset_step::singleton(line.len()) {
            out.push((line[0], line[0]));
        }
    }
    for ring in geometry.polygons().into_iter().flatten() {
        out.extend(ring.windows(2).map(|w| (w[0], w[1])));
    }
    out
}

/// The pieces of a value a buffer offsets: its points, and the edges of its
/// lines and rings. On a sphere at or past the quarter meridian (`πR / 2`),
/// the complement of a segment's buffer is the intersection of strictly convex
/// antipodal disks of radius `πR - r <= πR / 2`, so `{p : sep(p, AB) <= r}` is
/// identically `disk(A, r) ∪ disk(B, r)` and every edge reduces to its two
/// endpoint disks with no caustic bow-tie.
fn buffer_pieces(
    space: &GeometrySpace, of: &Geometry, metres: f64, work: &mut GeometryWork,
) -> Result<Vec<(Pos, Pos)>, GeometryRefusal> {
    let raw = pieces(of);
    let decompose = matches!(
        &space.frame,
        CoordinateFrame::Wgs84Sphere { radius_m }
            if metres >= core::f64::consts::FRAC_PI_2 * radius_m.get()
    );
    if !decompose {
        return Ok(raw);
    }
    work.charge(raw.len().saturating_mul(2))?;
    work.allocate(raw.len().saturating_mul(2 * std::mem::size_of::<([u64; 3], (Pos, Pos))>()))?;
    let mut seen = std::collections::BTreeSet::new();
    let mut endpoints = Vec::new();
    for (a, b) in raw {
        for p in [a, b] {
            if seen.insert(overlay::key(&space.frame, p)) {
                endpoints.push((p, p));
            }
        }
    }
    Ok(endpoints)
}

/// The distance that no buffer of a space reaches, if it has one. A distance at or past it is refused, and so is a
/// bound that no curve meets.
fn curved_limit(space: &GeometrySpace, metres: f64, budget: f64) -> Result<Option<f64>, GeometryRefusal> {
    if !space.is_ground() {
        return Err(crate::unsupported_space("a buffer is defined on XY positions"));
    }
    if bounds::allows_none(budget) {
        return Err(bound_refusal("a buffer of a positive distance is curved; it needs a positive deviation bound"));
    }
    let limit = match &space.frame {
        CoordinateFrame::Wgs84 => Some(crate::predicates::MAX_POINT_DISTANCE_METRES),
        CoordinateFrame::Wgs84Sphere { radius_m } => Some(core::f64::consts::PI * radius_m.get()),
        CoordinateFrame::Cartesian { .. } => None,
    };
    if limit.is_some_and(|max| metres >= max) {
        return Err(refused("the buffer covers the whole earth, which has no boundary, so no polygon writes it"));
    }
    Ok(limit)
}

/// A stadium that is no valid polygon has collapsed.
fn collapsed(refusal: GeometryRefusal) -> GeometryRefusal {
    if refusal.code == GeometryRefusalCode::InvalidGeometry {
        bound_refusal("a buffer stadium collapses below coordinate resolution")
    } else {
        refusal
    }
}

/// `{p : sep(p, of) <= metres}` within `budget` metres on `side`: the
/// admitted value, the Hausdorff bound it meets and what it created. The
/// exact buffer and the realized one differ only near the stadia's chords
/// (each stadium is within the bound of its exact one, and the union of the
/// exact stadia and the operand's areas is the exact buffer), so every chord
/// is created, dissolved or not.
pub(crate) fn buffer(space: &GeometrySpace, of: &Geometry, metres: f64, budget: f64, side: Side, work: &mut GeometryWork) -> Result<(Geometry, f64, overlay::Created), GeometryRefusal> {
    if !offset_step::valid_distance(metres.is_finite(), metres >= 0.0) {
        return Err(refused("a buffer distance is finite and non-negative metres"));
    }
    if offset_step::unchanged(metres == 0.0, of.is_empty()) {
        // The closed value is its own zero buffer.
        work.allocate(of.retained_bytes())?;
        return Ok((of.clone(), 0.0, overlay::Created::default()));
    }
    let limit = curved_limit(space, metres, budget)?;
    let sampling = Sampling::new(space, metres, budget, side, limit)?;
    let mut components = Vec::new();
    let mut deviation = 0.0_f64;
    let mut created = overlay::Created::default();
    for piece in buffer_pieces(space, of, metres, work)? {
        let (ring, off) = sampling.settle(space, piece, work)?;
        deviation = deviation.max(off);
        work.allocate(ring.len().saturating_mul(std::mem::size_of::<(Pos, Pos)>()))?;
        created.pieces.extend(ring.windows(2).map(|w| (w[0], w[1])));
        let stadium = overlay::construct(space, json!({ "type": "Polygon", "coordinates": [ring] }), work)
            .map_err(collapsed)?;
        components.push(stadium);
    }
    for polygon in of.polygons() {
        components.push(overlay::construct(space, json!({ "type": "Polygon", "coordinates": polygon }), work)?);
    }
    dissolve(space, &components, side, sampling.margin, deviation, created, work)
}

fn buffer_turn(sag: f64, metres: f64, budget: f64) -> Result<usize, GeometryRefusal> {
    let turn = if bounds::spans_distance(sag, metres) {
        8
    } else {
        let needed = core::f64::consts::PI / libm::acos(1.0 - sag / metres);
        if !bounds::turn_fits(needed.is_finite(), needed, MAX_TURN as f64) {
            return Err(bound_refusal(format!("a buffer of {metres} m within {budget} m needs more than {MAX_TURN} vertices a turn")));
        }
        offset_step::turn_size(needed.ceil() as usize)
    };
    Ok(turn)
}

struct Sampling {
    earth: f64,
    sag: f64,
    base: f64,
    margin: f64,
    side: Side,
    metres: f64,
    budget: f64,
    turn: usize,
    limit: Option<f64>,
    edge_caustic: Option<f64>,
}

impl Sampling {
    fn new(space: &GeometrySpace, metres: f64, budget: f64, side: Side, limit: Option<f64>) -> Result<Self, GeometryRefusal> {
        // Half the bound to the chords' sag; the rest to measurement.
        let sag = bounds::chord_sag(budget, metres);
        let turn = buffer_turn(sag, metres, budget)?;
        // The side holds by more than any crossing's rounding.
        let margin = bounds::side_margin(metres, budget);
        let base = match side {
            Side::Inner => metres - margin,
            Side::Nearest => metres,
            Side::Outer => metres / libm::cos(core::f64::consts::PI / turn as f64) + margin,
        };
        let earth = space.frame.sphere_radius_m().unwrap_or(crate::geodesy::SEMI_MAJOR_AXIS_METRES);
        // Perpendicular geodesics launched from a segment focus at the quarter-meridian
        // caustic (at `π/2 * R` on a sphere, and no earlier than `π/2 * b` on WGS84).
        let edge_caustic = match &space.frame {
            CoordinateFrame::Wgs84 => Some(core::f64::consts::FRAC_PI_2 * crate::geodesy::SEMI_MINOR_AXIS_METRES),
            CoordinateFrame::Wgs84Sphere { radius_m } => Some(core::f64::consts::FRAC_PI_2 * radius_m.get()),
            CoordinateFrame::Cartesian { .. } => None,
        };
        Ok(Self { earth, sag, base, margin, side, metres, budget, turn, limit, edge_caustic })
    }

    /// Whether a trial can have this radius. An edge at its caustic has no offset curve at all.
    fn reaches(&self, radius: f64, is_edge: bool) -> Result<bool, GeometryRefusal> {
        if !radius.is_finite() || self.limit.is_some_and(|max| radius >= max) {
            return Ok(false);
        }
        if is_edge && self.edge_caustic.is_some_and(|caustic| radius >= caustic) {
            return Err(bound_refusal(format!(
                "a buffer of {} m reaches the geographic edge caustic",
                self.metres
            )));
        }
        Ok(true)
    }

    fn settle(&self, space: &GeometrySpace, piece: (Pos, Pos), work: &mut GeometryWork) -> Result<(Vec<Pos>, f64), GeometryRefusal> {
        let Self { earth, sag, base, metres, budget, turn, .. } = *self;
        let is_edge = overlay::key(&space.frame, piece.0) != overlay::key(&space.frame, piece.1);
        let (length, ..) = towards(space, piece.0, piece.1);
        let reach = earth * libm::sqrt(8.0 * sag / base.max(sag));
        let mut stations = offset_step::station_count((length / reach).ceil() as usize);
        let mut radius = base;
        for _ in 0..8 {
            if !self.reaches(radius, is_edge)? {
                break;
            }
            let ring = stadium(space, piece, radius, turn, stations, work)?;
            let (least, most) = measure(space, &ring, piece, work)?;
            let off = self.deviation(least, most);
            if bounds::exceeds(off, budget) {
                let Some(next) = offset_step::refine(stations) else { break };
                stations = next;
                continue;
            }
            let Some(adjusted) = self.adjust(radius, least, most) else { return Ok((ring, off)) };
            radius = adjusted;
            if bounds::is_used_up(radius) {
                break;
            }
        }
        Err(bound_refusal(format!("a buffer of {metres} m does not meet the bound of {budget} m on its side")))
    }

    fn deviation(&self, least: f64, most: f64) -> f64 {
        match self.side {
            Side::Outer => most - self.metres,
            Side::Inner => self.metres - least,
            Side::Nearest => bounds::strays(least, most, self.metres),
        }
    }

    fn adjust(&self, radius: f64, least: f64, most: f64) -> Option<f64> {
        let Self { side, metres, margin, .. } = *self;
        match side {
            Side::Outer => bounds::pushed_out(radius, least, metres, margin),
            Side::Inner => bounds::pulled_in(radius, most, metres, margin),
            Side::Nearest => None,
        }
    }
}

fn dissolve(
    space: &GeometrySpace, components: &[Geometry], side: Side, margin: f64, deviation: f64, created: overlay::Created, work: &mut GeometryWork,
) -> Result<(Geometry, f64, overlay::Created), GeometryRefusal> {
    // Dissolve: the exposed boundary of the union, rings reassembled.
    let members: Vec<&Geometry> = components.iter().collect();
    let mut found = Vec::new();
    let Some(&first) = members.first() else {
        return Err(refused("a buffer has no parts"));
    };
    crate::topology::visit_boundary(first, &members, crate::topology::BoundaryDomain::Areas, work, &mut |piece, work| {
        work.allocate(std::mem::size_of::<Piece>())?;
        let index = found.len();
        let piece = Piece {
            start: piece.start,
            end: piece.end,
            start_error_m: piece.rounding_error_m,
            end_error_m: piece.rounding_error_m,
            origin: (0, index),
        }
        .oriented(piece.interior_left);
        found.push(piece);
        Ok(false)
    })?;
    let bounded = !found.is_empty();
    let mut rounding = 0.0_f64;
    // A dissolve that rounds a piece away stays within the stadia's chords.
    let mut collapsed = false;
    let rings = overlay::rings(&space.frame, found, &mut rounding, &mut collapsed, work)?;
    if offset_step::rounding_refused(side == Side::Nearest, bounds::passes_half(rounding, margin)) {
        return Err(bound_refusal("the buffer's crossings round past its side's margin"));
    }
    let polygons = overlay::polygons(space, rings, &mut collapsed, work)?;
    if polygons.is_empty() {
        // Each stadium has an area, so their union is not empty.
        return Err(refused(if bounded {
            "the boundary of the buffer rounds to nothing, so no polygon writes it"
        } else {
            "the buffer covers the whole earth, which has no boundary, so no polygon writes it"
        }));
    }
    let value = overlay::assemble(&polygons, &[], &[]);
    Ok((overlay::construct(space, value, work)?, deviation + rounding, created))
}

/// Re-express a value from `source` into `target` through `map`,
/// subdividing each edge until the target edge stays within `budget` of the
/// mapped source edge. Answers the value (admitted in `target`) and the
/// bound met, plus `numeric_m` for the map's own error.
pub(crate) fn reexpress(
    source: &GeometrySpace,
    target: &GeometrySpace,
    of: &Geometry,
    map: &mut dyn FnMut(Pos, &mut GeometryWork) -> Result<Pos, GeometryRefusal>,
    budget: f64,
    numeric_m: f64,
    work: &mut GeometryWork,
) -> Result<(Geometry, f64), GeometryRefusal> {
    if !offset_step::ground_map(source.is_ground(), target.is_ground()) {
        return Err(crate::unsupported_space("a re-expression is defined on XY positions"));
    }
    let json: Value = serde_json::from_str(&of.js_json()).map_err(crate::invalid)?;
    let mut deviation = 0.0_f64;
    let value = walk(source, target, &json, map, budget, &mut deviation, work)?;
    let deviation = deviation + numeric_m;
    if bounds::exceeds(deviation, budget) {
        return Err(bound_refusal(format!("the re-expressed value is within {deviation} m, beyond the bound of {budget} m")));
    }
    Ok((overlay::construct(target, value, work)?, deviation))
}

type Map<'a> = dyn FnMut(Pos, &mut GeometryWork) -> Result<Pos, GeometryRefusal> + 'a;

fn position(value: &Value) -> Result<Pos, GeometryRefusal> {
    match value.as_array().map(Vec::as_slice) {
        Some([x, y, ..]) => Ok([x.as_f64().unwrap_or(f64::NAN), y.as_f64().unwrap_or(f64::NAN)]),
        _ => Err(refused("a position has two ordinates")),
    }
}

fn walk(source: &GeometrySpace, target: &GeometrySpace, value: &Value, map: &mut Map<'_>, budget: f64, deviation: &mut f64, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    let kind = value.get("type").and_then(Value::as_str).unwrap_or_default();
    let coordinates = value.get("coordinates").cloned().unwrap_or(Value::Null);
    Ok(match kind {
        "GeometryCollection" => mapped_collection(source, target, value, map, budget, deviation, work)?,
        "Point" | "MultiPoint" => mapped_points(kind, value, &coordinates, map, work)?,
        _ => mapped_lines(kind, &coordinates, |part| line(source, target, &positions(part)?, map, budget, deviation, work))?,
    })
}

fn mapped_collection(
    source: &GeometrySpace, target: &GeometrySpace, value: &Value, map: &mut Map<'_>, budget: f64,
    deviation: &mut f64, work: &mut GeometryWork,
) -> Result<Value, GeometryRefusal> {
    let members = value.get("geometries").and_then(Value::as_array).cloned().unwrap_or_default();
    let mut out = Vec::with_capacity(members.len());
    for member in &members {
        out.push(walk(source, target, member, map, budget, deviation, work)?);
    }
    Ok(json!({ "type": "GeometryCollection", "geometries": out }))
}

fn positions(list: &Value) -> Result<Vec<Pos>, GeometryRefusal> {
    list.as_array().map_or(Ok(Vec::new()), |items| items.iter().map(position).collect())
}

fn mapped_points(kind: &str, value: &Value, coordinates: &Value, map: &mut Map<'_>, work: &mut GeometryWork) -> Result<Value, GeometryRefusal> {
    if kind == "Point" {
        if coordinates.as_array().is_none_or(Vec::is_empty) { return Ok(value.clone()); }
        return Ok(json!({ "type": kind, "coordinates": map(position(coordinates)?, work)? }));
    }
    let mut out = Vec::new();
    for item in parts(coordinates) {
        if item.as_array().is_some_and(Vec::is_empty) {
            out.push(json!([]));
        } else {
            out.push(json!(map(position(item)?, work)?));
        }
    }
    Ok(json!({ "type": kind, "coordinates": out }))
}

fn parts(value: &Value) -> &[Value] {
    value.as_array().map(Vec::as_slice).unwrap_or_default()
}

fn mapped_lines(
    kind: &str, coordinates: &Value, mut mapped: impl FnMut(&Value) -> Result<Vec<Pos>, GeometryRefusal>,
) -> Result<Value, GeometryRefusal> {
    Ok(match kind {
        "LineString" => json!({ "type": kind, "coordinates": mapped(coordinates)? }),
        "MultiLineString" | "Polygon" => {
            let out = parts(coordinates).iter().map(&mut mapped).collect::<Result<Vec<_>, _>>()?;
            json!({ "type": kind, "coordinates": out })
        },
        "MultiPolygon" => {
            let mut out = Vec::new();
            for polygon in parts(coordinates) {
                out.push(parts(polygon).iter().map(&mut mapped).collect::<Result<Vec<_>, _>>()?);
            }
            json!({ "type": kind, "coordinates": out })
        },
        _ => return Err(refused("an unknown geometry type")),
    })
}

/// A line's mapped positions, each edge subdivided until within budget.
fn line(source: &GeometrySpace, target: &GeometrySpace, positions: &[Pos], map: &mut Map<'_>, budget: f64, deviation: &mut f64, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
    let mut out = Vec::new();
    let Some(&first) = positions.first() else {
        return Ok(out);
    };
    out.push(map(first, work)?);
    for pair in positions.windows(2) {
        let edge = (pair[0], pair[1]);
        let end = map(pair[1], work)?;
        // A stack of open intervals: (t0, image at t0, t1, image at t1).
        let Some(&start) = out.last() else {
            return Err(refused("a line has no first position"));
        };
        let emitted = mapped_edge(source, target, edge, (start, end), map, budget, deviation, work)?;
        out.extend(emitted);
    }
    Ok(out)
}

fn mapped_edge(
    source: &GeometrySpace, target: &GeometrySpace, edge: (Pos, Pos), mapped: (Pos, Pos),
    map: &mut Map<'_>, budget: f64, deviation: &mut f64, work: &mut GeometryWork,
) -> Result<Vec<Pos>, GeometryRefusal> {
    let (start, end) = mapped;
    let mut stack = vec![(0.0_f64, start, 1.0_f64, end, 0u32)];
    let mut emitted = Vec::new();
    while let Some((t0, p0, t1, p1, depth)) = stack.pop() {
        work.charge(8)?;
        let mut worst = 0.0_f64;
        let mut middle = p0;
        for (i, t) in [0.25, 0.5, 0.75].into_iter().enumerate() {
            let s = t0 + (t1 - t0) * t;
            let image = map(crate::generator::along(source, edge, s), work)?;
            if offset_step::middle_sample(i) {
                middle = image;
            }
            worst = worst.max(crate::predicates::space_segment_distance(target, (image, image), (p0, p1), f64::INFINITY, work)?);
        }
        if let Some(next) = offset_step::next_depth(bounds::passes_half(worst, budget), depth) {
            let tm = (t0 + t1) / 2.0;
            // Later half first on the stack, so the earlier pops first.
            stack.push((tm, middle, t1, p1, next));
            stack.push((t0, p0, tm, middle, next));
            continue;
        }
        *deviation = deviation.max(worst);
        emitted.push(p1);
    }
    work.allocate(emitted.len().saturating_mul(16))?;
    Ok(emitted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Coords, Kind, LinearUnit, SegmentModel};

    #[test]
    fn reexpress_preserves_empty_members_in_multipoint() -> Result<(), GeometryRefusal> {
        let space = GeometrySpace {
            frame: CoordinateFrame::Cartesian { name: "local".into(), unit: LinearUnit::metre() },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        };
        let multipoint = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![None, Some([1.0, 2.0]), None]),
            space.clone(),
        );
        let mut work = GeometryWork::default();
        let (mapped, deviation) = reexpress(
            &space,
            &space,
            &multipoint,
            &mut |p, _| Ok([p[0] + 10.0, p[1] - 5.0]),
            1.0,
            0.0,
            &mut work,
        )?;
        assert_eq!(deviation, 0.0);
        assert_eq!(
            mapped.coords,
            Coords::MultiPoint(vec![None, Some([11.0, -3.0]), None])
        );
        Ok(())
    }
}
