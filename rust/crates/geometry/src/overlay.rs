//! Intersection, union, difference and symmetric difference use one
//! arrangement of the two operands and one rounding of each new vertex.
//!
//! Every edge of both operands is cut where any edge meets it (on the exact
//! predicates of `arcs`). A sample strictly inside each piece decides,
//! exactly, which sides of the piece lie in each operand's areas and whether
//! the piece lies in each operand's point set. A piece with the result's
//! interior on one side only bounds an area of the result; a piece in the
//! result with the interior on neither side is one of its lines; a cut or a
//! point member in the result that no kept piece reaches is one of its
//! points. Coordinates are the operands' own, except crossings, which are
//! rounded to binary64; the result reports the largest rounding of a vertex
//! it keeps, in metres (0 iff it keeps no new coordinate).
use std::collections::BTreeMap;

use serde_json::{
    json,
    Value,
};

use crate::{
    arcs::{
        self,
        Exact,
        Point,
    },
    topology::{
        self,
        Edge,
        Parts,
        Role,
        Shape,
    },
    CoordinateFrame,
    Geometry,
    GeometryDeclaration,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Gv,
    Pos,
    Rel,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overlay_step;
pub(crate) use overlay_step::Overlay;
use overlay_step::PieceUse;

/// A directed piece of a result's boundary or of one of its lines: for an
/// area, its interior lies on the left. Each end carries its rounding in
/// metres; `origin` names the operand edge it lies on, so consecutive pieces
/// of one edge join without their shared cut.
#[derive(Clone, Debug)]
pub(crate) struct Piece {
    pub start: Pos,
    pub end: Pos,
    pub start_error_m: f64,
    pub end_error_m: f64,
    pub origin: (usize, usize),
}

impl Piece {
    /// Whether rounding moved an end of the piece.
    fn is_rounded(&self) -> bool {
        self.start_error_m > 0.0 || self.end_error_m > 0.0
    }

    /// The piece with the interior on its left.
    pub(crate) fn oriented(self, interior_left: bool) -> Self {
        if interior_left {
            self
        } else {
            self.reversed()
        }
    }

    fn reversed(self) -> Self {
        Self {
            start: self.end,
            end: self.start,
            start_error_m: self.end_error_m,
            end_error_m: self.start_error_m,
            origin: self.origin,
        }
    }
}

/// What a construction created beyond its operands' coordinates: each piece
/// with a new coordinate, in the result's coordinates (a point as a piece
/// from itself to itself), and whether rounding collapsed a part of the
/// exact result. Outside a neighbourhood of these pieces of twice the bound,
/// the exact result and its realization are one set, with one interior,
/// boundary and exterior; `relate` reads a term through them.
#[derive(Debug, Default)]
pub(crate) struct Created {
    pub pieces: Vec<(Pos, Pos)>,
    pub collapsed: bool,
}

impl Created {
    pub(crate) fn extend(&mut self, other: Created) {
        self.pieces.extend(other.pieces);
        self.collapsed |= other.collapsed;
    }
}

fn refused(message: impl std::fmt::Display) -> GeometryRefusal {
    crate::invalid(format!("realize: {message}"))
}

/// The vertex key of a position: equal for positions naming one vertex
/// (±180 are one meridian).
pub(crate) fn key(frame: &CoordinateFrame, p: Pos) -> [u64; 3] {
    arcs::vertex_key(arcs::embed(frame, p))
}

/// Which sides of a directed piece (whose left normal is `normal`) an
/// operand's areas hold at a sample `m` strictly inside it, and whether the
/// operand's point set holds `m`.
struct Probe {
    left: bool,
    right: bool,
    on: bool,
}

fn probe(shape: &Shape, m: &Point, normal: &Exact, work: &mut GeometryWork) -> Result<Probe, GeometryRefusal> {
    let relation = shape.area_relation(m, work)?;
    if relation == Rel::Inside {
        return Ok(Probe { left: true, right: true, on: true });
    }
    let mut probe = Probe { left: false, right: false, on: relation == Rel::Boundary };
    for id in shape.candidates(&shape.point_box(m), work)? {
        match shape.edges[id].role {
            Role::Collapsed => {},
            Role::Point | Role::Line => probe.on |= on_edge(&shape.edges[id], m, work)?,
            Role::Area(_) if relation == Rel::Boundary => probe.see_side(shape, id, m, normal, work)?,
            Role::Area(_) => {},
        }
    }
    Ok(probe)
}

impl Probe {
    /// Adds the side on which edge `id` of an area has its interior, where the edge holds the sample.
    fn see_side(&mut self, shape: &Shape, id: usize, m: &Point, normal: &Exact, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let (c, d) = shape.edges[id].points();
        if arcs::contains(m, &c, &d, work)? {
            let interior = shape.interior_left(id) == Some(topology::aligned(normal, &c, &d, work)?);
            self.left |= interior;
            self.right |= !interior;
        }
        Ok(())
    }
}

/// Whether a point member or a line of an operand holds `p`. An edge of an area is asked as a part of its area.
fn on_edge(edge: &Edge, p: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    let (c, d) = edge.points();
    match edge.role {
        Role::Collapsed | Role::Area(_) => Ok(false),
        Role::Point => arcs::coincide(p, &c, work),
        Role::Line => arcs::contains(p, &c, &d, work),
    }
}

/// Whether an operand's point set holds `p`.
fn member(shape: &Shape, p: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    if shape.area_relation(p, work)? != Rel::Outside {
        return Ok(true);
    }
    for id in shape.candidates(&shape.point_box(p), work)? {
        if on_edge(&shape.edges[id], p, work)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether an edge before `(x, id)` (operand order, then edge order) holds
/// the sample: that edge's piece already stands for this one.
fn duplicate(shapes: &[Shape; 2], x: usize, id: usize, m: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    for (y, shape) in shapes.iter().enumerate().take(x + 1) {
        for other in shape.candidates(&shape.point_box(m), work)? {
            if !overlay_step::comes_before(y, other, x, id) {
                continue;
            }
            let edge = &shape.edges[other];
            if matches!(edge.role, Role::Area(_) | Role::Line) {
                let (c, d) = edge.points();
                if arcs::contains(m, &c, &d, work)? {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// The output coordinates of a cut and their rounding in metres.
fn end(frame: &CoordinateFrame, cut: &(Point, Option<Pos>), work: &mut GeometryWork) -> Result<(Pos, f64), GeometryRefusal> {
    match cut.1 {
        Some(raw) => Ok((raw, 0.0)),
        None => arcs::snap(frame, &cut.0, work),
    }
}

/// The overlay of two admitted values in `space`: its value, a bound in
/// metres on what rounding changed, and what it created. The bound is the
/// largest rounding of a coordinate that it keeps, or the greatest width of a
/// part that rounds to nothing, where that is more. It doesn't say how far
/// such a part lay from those that are kept. Where all that remains rounds to
/// nothing, as of A less a rounded copy of A, it is refused at every limit.
pub(crate) fn overlay(space: &GeometrySpace, a: &Geometry, b: &Geometry, operation: Overlay, work: &mut GeometryWork) -> Result<(Value, f64, Created), GeometryRefusal> {
    work.scoped(|work| {
        let frame = &space.frame;
        let all = Parts { areas: true, lines: true, points: true };
        let shapes = [Shape::new(frame, &[a], all, work)?, Shape::new(frame, &[b], all, work)?];
        let mut found = Found::default();
        for (x, shape) in shapes.iter().enumerate() {
            for id in 0..shape.edges.len() {
                found.take_edge(frame, &shapes, (x, id), operation, work)?;
            }
        }
        found.assembled(space, &shapes, operation, work)
    })
}

/// A cut of an edge, with its own coordinates where an operand has them.
type Cut = (Point, Option<Pos>);

/// What the edges of both operands gave so far.
#[derive(Default)]
struct Found {
    areas: Vec<Piece>,
    lines: Vec<Piece>,
    /// Points the result may hold beyond its pieces: point members, and
    /// for an intersection every cut (where two boundaries touch).
    loose: Vec<Cut>,
    /// Whether an operand's edge lies within the result's area.
    covered: bool,
    deviation: f64,
    created: Created,
}

impl Found {
    /// Takes edge `origin.1` of operand `origin.0`, cut where any edge meets it.
    fn take_edge(&mut self, frame: &CoordinateFrame, shapes: &[Shape; 2], origin: (usize, usize), operation: Overlay, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let edge = &shapes[origin.0].edges[origin.1];
        match edge.role {
            Role::Collapsed => return Ok(()),
            Role::Point => {
                if overlay_step::may_stay(operation, origin.0 == 0) {
                    self.loose.push((Point::vertex(edge.start), Some(edge.raw.0)));
                }
                return Ok(());
            },
            Role::Area(_) | Role::Line => {},
        }
        let others = neighbours(shapes, origin, work)?;
        let cuts = topology::cuts(edge, others.iter().copied(), work)?;
        if overlay_step::may_touch(operation) {
            work.allocate(cuts.len().saturating_mul(64))?;
            self.loose.extend(cuts.iter().cloned());
        }
        let (ea, eb) = edge.points();
        let normal = arcs::left_normal(true, &ea, &eb, work)?;
        for pair in cuts.windows(2) {
            self.take_piece(frame, shapes, origin, (&pair[0], &pair[1]), &normal, operation, work)?;
        }
        Ok(())
    }

    /// Takes the piece of an edge between two of its cuts, by a sample strictly inside it.
    #[allow(clippy::too_many_arguments)]
    fn take_piece(&mut self, frame: &CoordinateFrame, shapes: &[Shape; 2], origin: (usize, usize), ends: (&Cut, &Cut), normal: &Exact, operation: Overlay, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let m = arcs::between(&ends.0.0, &ends.1.0, work)?;
        if duplicate(shapes, origin.0, origin.1, &m, work)? {
            return Ok(());
        }
        let pa = probe(&shapes[0], &m, normal, work)?;
        let pb = probe(&shapes[1], &m, normal, work)?;
        let left = overlay_step::holds(operation, pa.left, pb.left);
        let right = overlay_step::holds(operation, pa.right, pb.right);
        self.covered |= left && right;
        match overlay_step::piece_use(left, right, overlay_step::holds(operation, pa.on, pb.on)) {
            PieceUse::Dropped => {},
            PieceUse::Line => self.lines.extend(self.created.piece(frame, ends, origin, &mut self.deviation, work)?),
            PieceUse::Along => self.areas.extend(self.created.piece(frame, ends, origin, &mut self.deviation, work)?),
            PieceUse::Against => self.areas.extend(self.created.piece(frame, ends, origin, &mut self.deviation, work)?.map(Piece::reversed)),
        }
        Ok(())
    }

    /// The value of all that was taken, its deviation and what it created.
    fn assembled(self, space: &GeometrySpace, shapes: &[Shape; 2], operation: Overlay, work: &mut GeometryWork) -> Result<(Value, f64, Created), GeometryRefusal> {
        let Self { areas, lines, loose, covered, mut deviation, mut created } = self;
        let frame = &space.frame;
        let rings = rings(frame, areas, &mut deviation, &mut created.collapsed, work)?;
        let polygons = polygons(space, rings, &mut created.collapsed, work)?;
        if overlay_step::has_no_bound(frame.is_geographic(), covered, polygons.len()) {
            // An area without a ring: it goes on over every side.
            return Err(refused("the overlay has an area that no polygon writes: the whole earth, or a part narrower than its coordinates' rounding"));
        }
        let lines = chains(frame, lines, &mut deviation, work)?;
        let points = unreached(frame, shapes, operation, loose, (polygons.as_slice(), lines.as_slice()), &mut created, work)?;
        let points = uncovered(space, points, &polygons, &lines, work)?;
        for (_, error) in &points {
            deviation = deviation.max(*error);
        }
        let positions: Vec<Pos> = points.into_iter().map(|(p, _)| p).collect();
        if overlay_step::is_lost(created.collapsed, polygons.len(), lines.len(), positions.len()) {
            // The exact result is not empty, so an empty value is within no bound of it.
            return Err(refused("the whole overlay is narrower than its coordinates' rounding, so no value writes it"));
        }
        Ok((assemble(&polygons, &lines, &positions), deviation, created))
    }
}

impl Created {
    /// The piece between two cuts in the result's coordinates, and nothing where both round to one vertex.
    fn piece(&mut self, frame: &CoordinateFrame, ends: (&Cut, &Cut), origin: (usize, usize), deviation: &mut f64, work: &mut GeometryWork) -> Result<Option<Piece>, GeometryRefusal> {
        let (start, start_error_m) = end(frame, ends.0, work)?;
        let (finish, end_error_m) = end(frame, ends.1, work)?;
        if start_error_m > 0.0 || end_error_m > 0.0 {
            work.allocate(std::mem::size_of::<(Pos, Pos)>())?;
            self.pieces.push((start, finish));
        }
        if key(frame, start) == key(frame, finish) {
            // Distinct exact cuts that round to one vertex.
            self.collapsed = true;
            *deviation = deviation.max(start_error_m + end_error_m);
            return Ok(None);
        }
        work.allocate(std::mem::size_of::<Piece>())?;
        Ok(Some(Piece { start, end: finish, start_error_m, end_error_m, origin }))
    }
}

/// The edges of both operands that may meet edge `origin.1` of operand `origin.0`, without itself.
fn neighbours<'a>(shapes: &'a [Shape; 2], origin: (usize, usize), work: &mut GeometryWork) -> Result<Vec<&'a Edge>, GeometryRefusal> {
    let shape = &shapes[origin.0];
    let (ea, eb) = shape.edges[origin.1].points();
    let bounds = shape.arc_box(&ea, &eb);
    let mut others: Vec<&Edge> = Vec::new();
    for (y, other) in shapes.iter().enumerate() {
        for o in other.candidates(&bounds, work)? {
            if (y, o) != origin && other.edges[o].role != Role::Collapsed {
                others.push(&other.edges[o]);
            }
        }
    }
    Ok(others)
}

/// Loose points held by the result and reached by none of its parts, each with its rounding.
fn unreached(frame: &CoordinateFrame, shapes: &[Shape; 2], operation: Overlay, loose: Vec<Cut>, parts: (&[Vec<Vec<Pos>>], &[Vec<Pos>]), created: &mut Created, work: &mut GeometryWork) -> Result<Vec<(Pos, f64)>, GeometryRefusal> {
    let mut reached: std::collections::BTreeSet<[u64; 3]> = std::collections::BTreeSet::new();
    for ring in parts.0.iter().flatten().chain(parts.1.iter()) {
        work.charge(ring.len())?;
        reached.extend(ring.iter().map(|p| key(frame, *p)));
    }
    let mut points: Vec<(Pos, f64)> = Vec::new();
    for cut in loose {
        let (position, error) = end(frame, &cut, work)?;
        // A point that is told once is reached from then on.
        if !reached.insert(key(frame, position)) || !is_held(shapes, operation, &cut.0, work)? {
            continue;
        }
        if error > 0.0 {
            created.pieces.push((position, position));
        }
        points.push((position, error));
    }
    Ok(points)
}

/// Whether the point set of the result holds `p`.
fn is_held(shapes: &[Shape; 2], operation: Overlay, p: &Point, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    let first = member(&shapes[0], p, work)?;
    Ok(overlay_step::holds(operation, first, member(&shapes[1], p, work)?))
}

/// The points that lie on no polygon and no line of the result.
fn uncovered(space: &GeometrySpace, points: Vec<(Pos, f64)>, polygons: &[Vec<Vec<Pos>>], lines: &[Vec<Pos>], work: &mut GeometryWork) -> Result<Vec<(Pos, f64)>, GeometryRefusal> {
    if !overlay_step::may_be_covered(points.len(), polygons.len(), lines.len()) {
        return Ok(points);
    }
    let parts = construct(space, assemble(polygons, lines, &[]), work)?;
    let mut kept = Vec::new();
    for (position, error) in points {
        let single = Geometry::new(crate::Kind::Point, crate::Coords::Point(position), space.clone());
        if !crate::predicates::covered_by(&single, &parts, work)? {
            kept.push((position, error));
        }
    }
    Ok(kept)
}

/// Admit a constructed value in `space` at the large tier.
pub(crate) fn construct(space: &GeometrySpace, value: Value, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    let declaration = GeometryDeclaration::parse(space.clone(), "large").map_err(crate::unsupported_space)?;
    crate::admit_value_with_work(&Gv::from(&value), &declaration, work)
}

/// One value of the parts of a result: polygons, lines and points, as a
/// single kind when only one is present, else a collection.
pub(crate) fn assemble(polygons: &[Vec<Vec<Pos>>], lines: &[Vec<Pos>], points: &[Pos]) -> Value {
    let mut members: Vec<Value> = [
        of_one_kind("Polygon", "MultiPolygon", polygons),
        of_one_kind("LineString", "MultiLineString", lines),
        of_one_kind("Point", "MultiPoint", points),
    ]
    .into_iter()
    .flatten()
    .collect();
    if members.len() == 1 && let Some(member) = members.pop() {
        member
    } else {
        json!({ "type": "GeometryCollection", "geometries": members })
    }
}

/// The parts of one kind as a value: none, a single one, or a collection of that kind.
fn of_one_kind<T: serde::Serialize>(single: &str, several: &str, parts: &[T]) -> Option<Value> {
    match parts {
        [] => None,
        [one] => Some(json!({ "type": single, "coordinates": one })),
        many => Some(json!({ "type": several, "coordinates": many })),
    }
}

/// The heading, in radians counterclockwise from east (or +x), of the arc
/// leaving `from` towards `to`: on the auxiliary sphere in WGS84, whose map
/// keeps the order of directions around a point.
fn heading(frame: &CoordinateFrame, from: Pos, to: Pos) -> f64 {
    match frame {
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => {
            let unit = |v: [f64; 3]| {
                let n = libm::sqrt(v[0] * v[0] + v[1] * v[1] + v[2] * v[2]);
                v.map(|x| x / n)
            };
            let dot = |a: [f64; 3], b: [f64; 3]| a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
            let cross = |a: [f64; 3], b: [f64; 3]| [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
            let (p, q) = (unit(arcs::direction(from)), unit(arcs::direction(to)));
            let along = dot(p, q);
            let t = [0, 1, 2].map(|i| q[i] - along * p[i]);
            let mut east = cross([0.0, 0.0, 1.0], p);
            if dot(east, east) < 1e-30 {
                east = [1.0, 0.0, 0.0];
            }
            let east = unit(east);
            let north = cross(p, east);
            libm::atan2(dot(t, north), dot(t, east))
        },
        CoordinateFrame::Cartesian { .. } => libm::atan2(to[1] - from[1], to[0] - from[0]),
    }
}

/// Join directed area pieces into closed rings, interior on the left. At a
/// vertex with several ways on, a ring takes the sharpest left turn, so
/// regions meeting at a point stay separate rings. A vertex between two
/// pieces of one operand edge is dropped (with its rounding); `deviation`
/// rises to the largest rounding of a vertex kept and to the width of a piece
/// or ring that rounds to nothing, for which `collapsed` is set.
pub(crate) fn rings(frame: &CoordinateFrame, pieces: Vec<Piece>, deviation: &mut f64, collapsed: &mut bool, work: &mut GeometryWork) -> Result<Vec<Vec<Pos>>, GeometryRefusal> {
    let count = pieces.len();
    let pieces = work.scoped(|work| lasting(frame, pieces, deviation, work))?;
    *collapsed |= pieces.len() < count;
    let next = successors(frame, &pieces, work)?;
    let mut prev = vec![0; pieces.len()];
    for (i, &j) in next.iter().enumerate() {
        prev[j] = i;
    }
    let mut seen = vec![false; pieces.len()];
    let mut out = Vec::new();
    for first in 0..pieces.len() {
        if seen[first] {
            continue;
        }
        let (ring, farthest) = trace(&pieces, &next, edge_start(&pieces, &prev, first), &mut seen, deviation);
        if overlay_step::is_ring(ring.len()) {
            out.push(ring);
        } else {
            // Its two sides round to one, each by at most this.
            *collapsed = true;
            *deviation = deviation.max(2.0 * farthest);
        }
    }
    Ok(out)
}

/// A tip that rounds flat can leave two opposite pieces at a junction.
/// Cancel them before choosing turns, or they compete with a real ring for
/// the same successor. Their width still counts against the single bound.
fn lasting(
    frame: &CoordinateFrame, mut pieces: Vec<Piece>, deviation: &mut f64, work: &mut GeometryWork,
) -> Result<Vec<Piece>, GeometryRefusal> {
    pieces.retain(|p| {
        let kept = key(frame, p.start) != key(frame, p.end);
        if !kept {
            *deviation = deviation.max(p.start_error_m + p.end_error_m);
        }
        kept
    });
    if !pieces.iter().any(Piece::is_rounded) {
        return Ok(pieces);
    }
    let gone = cancelled(frame, &pieces, deviation, work)?;
    Ok(pieces.into_iter().zip(gone).filter_map(|(p, gone)| (!gone).then_some(p)).collect())
}

/// The pieces that an opposite one cancels, of which at least one was rounded.
fn cancelled(
    frame: &CoordinateFrame, pieces: &[Piece], deviation: &mut f64, work: &mut GeometryWork,
) -> Result<Vec<bool>, GeometryRefusal> {
    work.charge(pieces.len())?;
    work.allocate(pieces.len().saturating_mul(160))?;
    let mut pending: BTreeMap<_, Vec<usize>> = BTreeMap::new();
    let mut cancelled = vec![false; pieces.len()];
    for rounded_pass in [true, false] {
        for (i, piece) in pieces.iter().enumerate() {
            if piece.is_rounded() != rounded_pass {
                continue;
            }
            let (a, b) = (key(frame, piece.start), key(frame, piece.end));
            if let Some(j) = pending.get_mut(&(b, a)).and_then(Vec::pop) {
                cancelled[i] = true;
                cancelled[j] = true;
                *deviation = deviation.max(piece.start_error_m + pieces[j].end_error_m)
                    .max(piece.end_error_m + pieces[j].start_error_m);
            } else if rounded_pass {
                pending.entry((a, b)).or_default().push(i);
            }
        }
    }
    Ok(cancelled)
}

/// The pieces that start at each position.
fn leaving(frame: &CoordinateFrame, pieces: &[Piece]) -> BTreeMap<[u64; 3], Vec<usize>> {
    let mut outgoing: BTreeMap<_, Vec<usize>> = BTreeMap::new();
    for (i, piece) in pieces.iter().enumerate() {
        outgoing.entry(key(frame, piece.start)).or_default().push(i);
    }
    outgoing
}

/// The piece that follows each piece on its ring.
fn successors(frame: &CoordinateFrame, pieces: &[Piece], work: &mut GeometryWork) -> Result<Vec<usize>, GeometryRefusal> {
    work.charge(pieces.len().saturating_mul(4))?;
    work.allocate(pieces.len().saturating_mul(64))?;
    let outgoing = leaving(frame, pieces);
    let mut next = Vec::with_capacity(pieces.len());
    let mut taken = vec![false; pieces.len()];
    for piece in pieces {
        let Some(ways) = outgoing.get(&key(frame, piece.end)) else {
            return Err(refused("the overlay's boundary does not close"));
        };
        work.charge(ways.len())?;
        let Some(j) = sharpest_left(frame, pieces, piece, ways) else {
            return Err(refused("the overlay's boundary does not close"));
        };
        if taken[j] {
            return Err(refused("the overlay's boundary does not assemble into rings"));
        }
        taken[j] = true;
        next.push(j);
    }
    if outgoing.values().any(|ways| ways.len() > 1) {
        split_pinches(frame, pieces, &mut next, work)?;
    }
    Ok(next)
}

/// Left turns follow one connected interior, whose walk can visit a pinch
/// twice. Close each repeated vertex's suffix as its own simple cycle and
/// splice it out of the open path before dropping any same-edge cuts.
fn split_pinches(
    frame: &CoordinateFrame, pieces: &[Piece], next: &mut [usize], work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    work.charge(pieces.len().saturating_mul(3))?;
    work.allocate(pieces.len().saturating_mul(96))?;
    let mut seen = vec![false; pieces.len()];
    let mut path = Vec::new();
    let mut starts = BTreeMap::new();
    for first in 0..pieces.len() {
        let mut i = first;
        while !seen[i] {
            seen[i] = true;
            let onward = next[i];
            starts.insert(key(frame, pieces[i].start), path.len());
            path.push(i);
            if let Some(&at) = starts.get(&key(frame, pieces[i].end)) {
                next[i] = path[at];
                for edge in path.drain(at..) {
                    starts.remove(&key(frame, pieces[edge].start));
                }
                if let Some(&previous) = path.last() {
                    next[previous] = onward;
                }
            }
            i = onward;
        }
    }
    Ok(())
}

/// The one of `ways` on from the end of `piece` that turns left the most, and the first of several such.
fn sharpest_left(frame: &CoordinateFrame, pieces: &[Piece], piece: &Piece, ways: &[usize]) -> Option<usize> {
    let tau = 2.0 * core::f64::consts::PI;
    let back = heading(frame, piece.end, piece.start);
    let mut best: Option<(f64, usize)> = None;
    for &j in ways {
        let mut turn = (back - heading(frame, pieces[j].start, pieces[j].end)).rem_euclid(tau);
        if turn == 0.0 {
            turn = tau;
        }
        if best.is_none_or(|(t, _)| turn < t) {
            best = Some((turn, j));
        }
    }
    best.map(|(_, j)| j)
}

/// The piece of the ring through `first` where the operand edge changes, so that no kept vertex is lost.
fn edge_start(pieces: &[Piece], prev: &[usize], first: usize) -> usize {
    let mut start = first;
    for _ in 0..pieces.len() {
        let previous = prev[start];
        if !overlay_step::goes_back(previous == first, pieces[previous].origin == pieces[start].origin) {
            break;
        }
        start = previous;
    }
    start
}

/// The closed ring from `start`, and the largest rounding on it. Each of its pieces is `seen` from then on.
fn trace(pieces: &[Piece], next: &[usize], start: usize, seen: &mut [bool], deviation: &mut f64) -> (Vec<Pos>, f64) {
    let mut ring = vec![pieces[start].start];
    *deviation = deviation.max(pieces[start].start_error_m);
    let mut farthest = 0.0_f64;
    let mut i = start;
    loop {
        seen[i] = true;
        farthest = farthest.max(pieces[i].start_error_m).max(pieces[i].end_error_m);
        let j = next[i];
        if overlay_step::keeps_vertex(j == start, pieces[j].origin == pieces[i].origin) {
            ring.push(pieces[i].end);
            *deviation = deviation.max(pieces[i].end_error_m);
        }
        i = j;
        if i == start {
            break;
        }
    }
    let first_position = ring[0];
    if let Some(last) = ring.last_mut() {
        *last = first_position;
    }
    (ring, farthest)
}

/// Join line pieces, in order, into chains; a vertex between two pieces of
/// one operand edge is dropped (with its rounding).
fn chains(frame: &CoordinateFrame, pieces: Vec<Piece>, deviation: &mut f64, work: &mut GeometryWork) -> Result<Vec<Vec<Pos>>, GeometryRefusal> {
    work.charge(pieces.len())?;
    let mut out: Vec<(Vec<Pos>, Vec<f64>, (usize, usize))> = Vec::new();
    for piece in pieces {
        match out.last_mut() {
            Some((chain, errors, origin)) if chain.last().is_some_and(|p| key(frame, *p) == key(frame, piece.start)) => {
                if *origin == piece.origin {
                    chain.pop();
                    errors.pop();
                }
                chain.push(piece.end);
                errors.push(piece.end_error_m);
                *origin = piece.origin;
            },
            _ => out.push((vec![piece.start, piece.end], vec![piece.start_error_m, piece.end_error_m], piece.origin)),
        }
    }
    *deviation = out.iter().flat_map(|(_, errors, _)| errors).fold(*deviation, |most, e| most.max(*e));
    Ok(out.into_iter().map(|(chain, ..)| chain).collect())
}

/// Twice the signed lon/lat (or x/y) area of a ring and its longitude
/// winding in turns: counterclockwise is positive. Only picks which ring of a
/// geographic polygon is written first; topology never reads it.
fn orientation(frame: &CoordinateFrame, ring: &[Pos]) -> (f64, f64) {
    let geographic = frame.is_geographic();
    let origin = ring[0];
    let mut x = 0.0_f64;
    let mut winding = 0.0_f64;
    let mut points = Vec::with_capacity(ring.len());
    for pair in ring.windows(2) {
        let mut dx = pair[1][0] - pair[0][0];
        if geographic {
            dx = (dx + 180.0).rem_euclid(360.0) - 180.0;
            winding += dx;
        }
        points.push([x, pair[0][1] - origin[1]]);
        x += dx;
    }
    points.push([x, ring[ring.len() - 1][1] - origin[1]]);
    let twice: f64 = points.windows(2).map(|w| w[0][0] * w[1][1] - w[1][0] * w[0][1]).sum();
    (twice, winding / 360.0)
}

/// Whether ring `inner` lies in the open left side of `outer`: a point
/// strictly inside one of `inner`'s edges, located exactly. Rings of one
/// arrangement never cross or share an edge, so the first edge off `outer`
/// decides.
fn inside(inner: &arcs::Ring, outer: &arcs::Ring, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    let vertices = inner.vertices();
    let n = vertices.len();
    for i in 0..n {
        let m = arcs::between(&Point::vertex(vertices[i]), &Point::vertex(vertices[overlay_step::vertex_after(i, n)]), work)?;
        match outer.locate_point(&m, work)? {
            Rel::Inside => return Ok(true),
            Rel::Outside => return Ok(false),
            Rel::Boundary => {},
        }
    }
    Err(refused("two rings of the overlay share every edge"))
}

/// Group rings (interior on the left) into polygons, exactly on the sphere
/// or plane the frame's arcs live on. Rings i and j bound one component when
/// each lies on the other's interior side and every other ring holds both or
/// neither: no ring separates them. This needs no lon/lat orientation, so a
/// ring turning around a pole, or holding one, is grouped like any other.
/// A planar polygon is written shell first, its counterclockwise ring; a
/// geographic one reads the same region whichever ring comes first (a
/// shell's area is its left, a hole removes its right), so the first ring is
/// one that is counterclockwise in lon/lat without winding when there is one.
pub(crate) fn polygons(space: &GeometrySpace, rings: Vec<Vec<Pos>>, collapsed: &mut bool, work: &mut GeometryWork) -> Result<Vec<Vec<Vec<Pos>>>, GeometryRefusal> {
    let geographic = space.frame.is_geographic();
    let mut exact = Vec::with_capacity(rings.len());
    let mut kept = Vec::with_capacity(rings.len());
    for ring in rings {
        work.charge(ring.len())?;
        // A ring of fewer than three directions bounds nothing.
        match arcs::Ring::of_positions(geographic, &ring, work)? {
            Some(admitted) => {
                exact.push(admitted);
                kept.push(ring);
            },
            None => *collapsed = true,
        }
    }
    let mut out = Vec::new();
    for members in components(&sides(&exact, work)?) {
        let shell = members[first_ring(&space.frame, &kept, &exact, &members)?];
        out.push(
            std::iter::once(shell)
                .chain(members.iter().copied().filter(|&r| r != shell))
                .map(|r| kept[r].clone())
                .collect(),
        );
    }
    Ok(out)
}

/// `[i][j]`: ring j lies on ring i's interior side.
fn sides(exact: &[arcs::Ring], work: &mut GeometryWork) -> Result<Vec<Vec<bool>>, GeometryRefusal> {
    let n = exact.len();
    work.charge(n.saturating_mul(n))?;
    let mut holds = vec![vec![false; n]; n];
    for i in 0..n {
        for j in 0..n {
            if i != j {
                holds[i][j] = inside(&exact[j], &exact[i], work)?;
            }
        }
    }
    Ok(holds)
}

/// The rings that bound one component each, in their order.
fn components(holds: &[Vec<bool>]) -> Vec<Vec<usize>> {
    let n = holds.len();
    let mut placed = vec![false; n];
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for i in 0..n {
        if placed[i] {
            continue;
        }
        let mut members = vec![i];
        for j in i + 1..n {
            if !placed[j] && overlay_step::bound_together(holds, i, j) {
                placed[j] = true;
                members.push(j);
            }
        }
        groups.push(members);
    }
    groups
}

/// Which of `members` a polygon is written with first.
fn first_ring(frame: &CoordinateFrame, rings: &[Vec<Pos>], exact: &[arcs::Ring], members: &[usize]) -> Result<usize, GeometryRefusal> {
    if !frame.is_geographic() {
        return members.iter().position(|&r| exact[r].counterclockwise())
            .ok_or_else(|| refused("a planar polygon of the overlay has no outer ring"));
    }
    let unwound = members.iter().position(|&r| {
        let (twice, winding) = orientation(frame, &rings[r]);
        twice > 0.0 && winding.abs() < 0.5
    });
    Ok(unwound.unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lasting_prefers_cancelling_rounded_mates_over_exact_edges() -> Result<(), GeometryRefusal> {
        let frame = CoordinateFrame::Wgs84;
        let exact = Piece { start: [0.0, 0.0], end: [1.0, 0.0], start_error_m: 0.0, end_error_m: 0.0, origin: (0, 0) };
        let rounded_fwd = Piece { start: [0.0, 0.0], end: [1.0, 0.0], start_error_m: 1e-6, end_error_m: 0.0, origin: (1, 0) };
        let rounded_rev = Piece { start: [1.0, 0.0], end: [0.0, 0.0], start_error_m: 0.0, end_error_m: 2e-6, origin: (1, 1) };
        for order in [
            vec![exact.clone(), rounded_rev.clone(), rounded_fwd.clone()],
            vec![rounded_fwd.clone(), exact.clone(), rounded_rev.clone()],
        ] {
            let mut deviation = 0.0;
            let kept = lasting(&frame, order, &mut deviation, &mut GeometryWork::default())?;
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].origin, (0, 0));
            assert_eq!(kept[0].start_error_m, 0.0);
            assert_eq!(kept[0].end_error_m, 0.0);
            assert_eq!(deviation, 3e-6);
        }
        Ok(())
    }
}
