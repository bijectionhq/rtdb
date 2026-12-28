//! Exact topology of great elliptic arcs in WGS84 and of segments in a
//! Cartesian plane, on the predicates of `arcs`. Vertices stay binary64;
//! crossings and samples are exact directions. Boundary pieces round new
//! vertices to binary64 coordinates and report that rounding in metres.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod topology_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exposed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod matrix;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod poles;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod regions;
pub(crate) mod relation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod sectors;

use std::collections::BTreeSet;

use regions::{
    inside_other,
    lying,
    polygon_relation,
    region_relation,
    union_relation,
    Defect,
    Lie,
    PolygonCheck,
    RingCheck,
    RingInfo,
};

use crate::{
    arcs::{
        self,
        ArcIndex,
        Point,
        Ring,
        Vector,
    },
    exact::Rational,
    CoordinateFrame,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Kind,
    Pos,
    Rel,
    TOLERANCE,
};

/// What one edge of a prepared operand bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    /// An edge of ring `ring`.
    Area(usize),
    Line,
    /// A point member, or a line piece between positions naming one direction.
    Point,
    /// A ring edge between positions naming one direction, such as two of a
    /// pole's longitudes: no edge at all.
    Collapsed,
}

pub(crate) struct Edge {
    pub raw: (Pos, Pos),
    pub start: Vector,
    pub end: Vector,
    pub role: Role,
}

impl Edge {
    pub(crate) fn points(&self) -> (Point, Point) {
        (Point::vertex(self.start), Point::vertex(self.end))
    }
}

/// Which members' parts a shape keeps.
#[derive(Clone, Copy)]
pub(crate) struct Parts {
    pub areas: bool,
    pub lines: bool,
    pub points: bool,
}

/// The edges and rings of a set of members, packed for exact queries. Edges
/// keep the metric order: ring edges by polygon, line pieces, then points.
pub(crate) struct Shape {
    pub geographic: bool,
    pub edges: Vec<Edge>,
    rings: Vec<RingInfo>,
    /// Each polygon's rings, its shell first.
    polygons: Vec<std::ops::Range<usize>>,
    index: ArcIndex,
}

/// The region side of a ring: in WGS84 a shell's area is its left and a
/// hole's its right, as counterclockwise shells and clockwise holes put
/// them; in a plane each ring bounds the side that does not reach infinity.
pub(crate) fn region_left(ring: &Ring, geographic: bool, hole: bool) -> bool {
    if geographic {
        !hole
    } else {
        ring.counterclockwise()
    }
}

impl Shape {
    pub(crate) fn new(
        frame: &CoordinateFrame,
        members: &[&Geometry],
        parts: Parts,
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        let geographic = frame.is_geographic();
        let mut edges = Vec::new();
        let mut rings = Vec::new();
        let mut polygons = Vec::new();
        for member in members {
            collect(
                frame,
                member,
                parts,
                &mut edges,
                &mut rings,
                &mut polygons,
                work,
            )?;
        }
        Self::index(geographic, edges, rings, polygons, work)
    }

    /// The shape of polygons under admission given as rings, shell first.
    pub(crate) fn of_rings(
        geographic: bool,
        polygons: &[&[Ring]],
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        let mut edges = Vec::new();
        let mut infos = Vec::new();
        let mut ranges = Vec::new();
        for (polygon, rings) in polygons.iter().enumerate() {
            let first = infos.len();
            for (index, ring) in rings.iter().enumerate() {
                let (vertices, positions) = (ring.vertices(), ring.positions());
                let n = vertices.len();
                work.allocate(n.saturating_mul(std::mem::size_of::<Edge>()))?;
                for i in 0..n {
                    let next = topology_step::next_vertex(i, n);
                    let (start, end) = (vertices[i], vertices[next]);
                    edges.push(Edge {
                        raw: (positions[i], positions[next]),
                        start,
                        end,
                        role: Role::Area(infos.len()),
                    });
                }
                infos.push(RingInfo {
                    polygon,
                    left: [ring.left_contains(0), ring.left_contains(1)],
                    region_left: region_left(ring, geographic, topology_step::is_hole(index)),
                    hole: topology_step::is_hole(index),
                });
            }
            ranges.push(first..infos.len());
        }
        Self::index(geographic, edges, infos, ranges, work)
    }

    fn index(
        geographic: bool,
        edges: Vec<Edge>,
        rings: Vec<RingInfo>,
        polygons: Vec<std::ops::Range<usize>>,
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        work.allocate(edges.len().saturating_mul(32))?;
        let boxes: Vec<_> = edges
            .iter()
            .map(|edge| arcs::arc_box(geographic, edge.start, edge.end))
            .collect();
        let index = ArcIndex::new(geographic, &boxes, work)?;
        Ok(Self {
            geographic,
            edges,
            rings,
            polygons,
            index,
        })
    }

    pub(crate) fn has_areas(&self) -> bool {
        !self.polygons.is_empty()
    }

    /// The polygon an edge bounds, if any.
    pub(crate) fn polygon_of(&self, edge: usize) -> Option<usize> {
        match self.edges[edge].role {
            Role::Area(ring) => Some(self.rings[ring].polygon),
            _ => None,
        }
    }

    pub(crate) fn interior_left(&self, edge: usize) -> Option<bool> {
        match self.edges[edge].role {
            Role::Area(ring) => Some(self.rings[ring].interior_left()),
            _ => None,
        }
    }

    pub(crate) fn candidates(
        &self,
        bounds: &[f64; 4],
        work: &mut GeometryWork,
    ) -> Result<Vec<usize>, GeometryRefusal> {
        self.index.search(bounds, work)
    }

    pub(crate) fn arc_box(&self, a: &Point, b: &Point) -> [f64; 4] {
        arcs::arc_box(self.geographic, a.approx(), b.approx())
    }

    pub(crate) fn point_box(&self, p: &Point) -> [f64; 4] {
        arcs::point_box(self.geographic, p.approx())
    }

    /// The box of the parity arc from p to its reference: p's meridian to
    /// the pole of its hemisphere, or the ray towards +x in a plane.
    fn ray_box(&self, p: &Point) -> [f64; 4] {
        let v = p.approx();
        if !self.geographic {
            let q = arcs::coordinates(false, v);
            let pad = |x: f64| TOLERANCE + 1e-12 * x.abs();
            return [
                q[0] - pad(q[0]),
                q[1] - pad(q[1]),
                f64::INFINITY,
                q[1] + pad(q[1]),
            ];
        }
        let q = arcs::position(v);
        let (south, north) = if v[2] >= 0.0 {
            (q[1] - TOLERANCE, 90.0 + TOLERANCE)
        } else {
            (-90.0 - TOLERANCE, q[1] + TOLERANCE)
        };
        if q[1].abs() > 89.99 {
            return [-180.0 - TOLERANCE, south, 180.0 + TOLERANCE, north];
        }
        [q[0] - TOLERANCE, south, q[0] + TOLERANCE, north]
    }

    fn on_boundary(&self, p: &Point, work: &mut GeometryWork) -> Result<Vec<bool>, GeometryRefusal> {
        let mut on = vec![false; self.polygons.len()];
        for id in self.candidates(&self.point_box(p), work)? {
            let edge = &self.edges[id];
            if let Role::Area(ring) = edge.role {
                let polygon = self.rings[ring].polygon;
                if !on[polygon] {
                    let (a, b) = edge.points();
                    on[polygon] = arcs::contains(p, &a, &b, work)?;
                }
            }
        }
        Ok(on)
    }

    /// Each polygon's relation to p.
    pub(crate) fn polygon_relations(
        &self,
        p: &Point,
        work: &mut GeometryWork,
    ) -> Result<Vec<Rel>, GeometryRefusal> {
        work.allocate(
            self.polygons
                .len()
                .saturating_add(self.rings.len())
                .saturating_mul(2),
        )?;
        let on = self.on_boundary(p, work)?;
        let (reference, k) = Ring::reference(self.geographic, p);
        let mut flips = vec![false; self.rings.len()];
        if !arcs::coincide(p, &reference, work)? {
            for id in self.candidates(&self.ray_box(p), work)? {
                let edge = &self.edges[id];
                if let Role::Area(ring) = edge.role
                    && !on[self.rings[ring].polygon] {
                        let (a, b) = edge.points();
                        flips[ring] ^= arcs::parity(&reference, p, &a, &b, work)?;
                    }
            }
        }
        Ok(self
            .polygons
            .iter()
            .zip(on)
            .map(|(rings, on)| polygon_relation(&self.rings, rings.start, rings.end, k, &flips, on))
            .collect())
    }

    /// The union of the polygons' relation to p: inside one off its
    /// boundary, on some boundary, or outside them all.
    pub(crate) fn area_relation(
        &self,
        p: &Point,
        work: &mut GeometryWork,
    ) -> Result<Rel, GeometryRefusal> {
        if self.polygons.is_empty() {
            return Ok(Rel::Outside);
        }
        Ok(union_relation(&self.polygon_relations(p, work)?))
    }
}

/// The points where two edges meet, each with the coordinates it has when
/// it is one of their vertices.
pub(crate) fn meet(
    edge: &Edge,
    other: &Edge,
    work: &mut GeometryWork,
) -> Result<Vec<(Point, Option<Pos>)>, GeometryRefusal> {
    let (a, b) = edge.points();
    let (c, d) = other.points();
    let raw = |v: Vector| {
        [
            (edge.start, edge.raw.0),
            (edge.end, edge.raw.1),
            (other.start, other.raw.0),
            (other.end, other.raw.1),
        ]
        .into_iter()
        .find(|(w, _)| *w == v)
        .map(|(_, p)| p)
    };
    Ok(arcs::meet(&a, &b, &c, &d, work)?
        .into_iter()
        .map(|p| {
            let raw = p.as_vertex().and_then(raw);
            (p, raw)
        })
        .collect())
}

/// The vertices of `edge` and every point where it meets `others`, in
/// order from its start.
pub(crate) fn cuts<'a>(
    edge: &Edge,
    others: impl IntoIterator<Item = &'a Edge>,
    work: &mut GeometryWork,
) -> Result<Vec<(Point, Option<Pos>)>, GeometryRefusal> {
    let (a, b) = edge.points();
    let mut found = Vec::new();
    for other in others {
        if other.role != Role::Collapsed {
            // The edge's own vertices are its ends already.
            found.extend(
                meet(edge, other, work)?
                    .into_iter()
                    .filter(|(p, _)| p.as_vertex().is_none_or(|v| topology_step::interior_cut(v == edge.start, v == edge.end))),
            );
        }
    }
    if found.is_empty() {
        return Ok(vec![(a, Some(edge.raw.0)), (b, Some(edge.raw.1))]);
    }
    found.push((b.clone(), Some(edge.raw.1)));
    let mut ordered = arcs::order_along(&a, &b, found, work)?;
    ordered.insert(0, (a, Some(edge.raw.0)));
    Ok(ordered)
}

fn collect_vertices(frame: &CoordinateFrame, ring: &[Pos], edges: &mut Vec<Edge>, ring_id: usize) -> Vec<Vector> {
    let mut vertices: Vec<Vector> = Vec::with_capacity(ring.len());
    for pair in ring.windows(2) {
        let (start, end) = (arcs::embed(frame, pair[0]), arcs::embed(frame, pair[1]));
        let role = if start == end {
            Role::Collapsed
        } else {
            Role::Area(ring_id)
        };
        edges.push(Edge {
            raw: (pair[0], pair[1]),
            start,
            end,
            role,
        });
        if vertices.last() != Some(&start) {
            vertices.push(start);
        }
    }
    while topology_step::trim_closing_vertex(vertices.len(), vertices.first() == vertices.last()) {
        vertices.pop();
    }
    vertices
}

fn collect_ring(
    frame: &CoordinateFrame, ring: &[Pos], id: usize, index: usize,
    edges: &mut Vec<Edge>, rings: &mut Vec<RingInfo>, work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    let geographic = frame.is_geographic();
    // A cut along the antimeridian is interior: no edge.
    let ring = arcs::without_seam_cuts(geographic, ring);
    let vertices = collect_vertices(frame, &ring, edges, rings.len());
    let (left, region) = if topology_step::bounds_region(vertices.len()) {
        let ring = Ring::trusted(geographic, vertices, work)?;
        (
            [ring.left_contains(0), ring.left_contains(1)],
            region_left(&ring, geographic, topology_step::is_hole(index)),
        )
    } else {
        // A ring of fewer than three directions bounds nothing.
        for edge in edges.iter_mut().rev().take(ring.len().saturating_sub(1)) {
            edge.role = Role::Collapsed;
        }
        ([false; 2], true)
    };
    rings.push(RingInfo {
        polygon: id,
        left,
        region_left: region,
        hole: topology_step::is_hole(index),
    });
    Ok(())
}

fn collect_areas(
    frame: &CoordinateFrame, value: &Geometry, edges: &mut Vec<Edge>, rings: &mut Vec<RingInfo>,
    polygons: &mut Vec<std::ops::Range<usize>>, work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    for polygon in value.polygons() {
        let first = rings.len();
        let id = polygons.len();
        for (index, ring) in polygon.iter().enumerate() {
            collect_ring(frame, ring, id, index, edges, rings, work)?;
        }
        polygons.push(first..rings.len());
    }
    Ok(())
}

fn collect_lines(frame: &CoordinateFrame, value: &Geometry, edges: &mut Vec<Edge>) {
    for line in value.lines() {
        for pair in line.windows(2) {
            let (start, end) = (arcs::embed(frame, pair[0]), arcs::embed(frame, pair[1]));
            edges.push(Edge {
                raw: (pair[0], pair[1]),
                start,
                end,
                role: if start == end { Role::Point } else { Role::Line },
            });
        }
    }
}

fn collect_point_edges(frame: &CoordinateFrame, value: &Geometry, edges: &mut Vec<Edge>) {
    let mut points = Vec::with_capacity(value.position_count());
    value.for_each(|p| points.push(*p));
    for p in points {
        let v = arcs::embed(frame, p);
        edges.push(Edge {
            raw: (p, p),
            start: v,
            end: v,
            role: Role::Point,
        });
    }
}

fn collect(
    frame: &CoordinateFrame,
    value: &Geometry,
    parts: Parts,
    edges: &mut Vec<Edge>,
    rings: &mut Vec<RingInfo>,
    polygons: &mut Vec<std::ops::Range<usize>>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    work.charge(1)?;
    if let Coords::Collection(members) = &value.coords {
        for member in members {
            collect(frame, member, parts, edges, rings, polygons, work)?;
        }
        return Ok(());
    }
    work.allocate(
        value
            .position_count()
            .saturating_mul(std::mem::size_of::<Edge>() + 2 * std::mem::size_of::<Vector>()),
    )?;
    if parts.areas {
        collect_areas(frame, value, edges, rings, polygons, work)?;
    }
    if parts.lines {
        collect_lines(frame, value, edges);
    }
    if topology_step::collect_points(parts.points, matches!(value.kind, Kind::Point | Kind::MultiPoint)) {
        collect_point_edges(frame, value, edges);
    }
    Ok(())
}

/// Whether two edges meet: closed arcs in WGS84, closed segments in a
/// plane; an edge between equal positions is a point.
pub(crate) fn contact(
    frame: &CoordinateFrame,
    a: (Pos, Pos),
    b: (Pos, Pos),
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    work.charge(4)?;
    let p = |q: Pos| Point::vertex(arcs::embed(frame, q));
    Ok(!arcs::meet(&p(a.0), &p(a.1), &p(b.0), &p(b.1), work)?.is_empty())
}

/// Whether an edge of a line joins antipodal vertices, which fix no arc.
pub(crate) fn antipodal_edge(
    frame: &CoordinateFrame,
    a: Pos,
    b: Pos,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    if !frame.is_geographic() {
        return Ok(false);
    }
    arcs::antipodal_vertices(arcs::embed(frame, a), arcs::embed(frame, b), work)
}

/// A contact joins the rings incident there. A second path between two
/// rings separates the polygon interior. Group by vertex first so even
/// three or more rings at a single point make just one junction.
fn disconnected(
    count: usize, contacts: BTreeSet<([u64; 3], usize)>, work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    if contacts.is_empty() {
        return Ok(false);
    }
    work.allocate(count.saturating_mul(std::mem::size_of::<usize>()))?;
    let mut parent: Vec<_> = (0..count).collect();
    let mut previous = None;
    for (point, ring) in contacts {
        work.charge(1)?;
        let mut root = ring;
        while parent[root] != root {
            work.charge(1)?;
            parent[root] = parent[parent[root]];
            root = parent[root];
        }
        if let Some((last, group)) = previous
            && last == point
        {
            if group == root {
                return Ok(true);
            }
            parent[root] = group;
        } else {
            previous = Some((point, root));
        }
    }
    Ok(false)
}

/// The edges of all rings, each as its two vertices and the ring that it is on.
fn ring_edges(
    rings: &[Ring], work: &mut GeometryWork,
) -> Result<Vec<(arcs::Vector, arcs::Vector, usize)>, GeometryRefusal> {
    let mut edges = Vec::new();
    for (r, ring) in rings.iter().enumerate() {
        let vertices = ring.vertices();
        let n = vertices.len();
        work.allocate(n.saturating_mul(80))?;
        edges.extend((0..n).map(|i| (vertices[i], vertices[topology_step::next_vertex(i, n)], r)));
    }
    Ok(edges)
}

/// Where rings meet: the pairs that share more than a vertex, and the rings at each shared vertex.
#[derive(Default)]
struct Incidence {
    conflicts: BTreeSet<(usize, usize)>,
    contacts: BTreeSet<([u64; 3], usize)>,
}

impl Incidence {
    fn is_new(&self, a: usize, b: usize) -> bool {
        topology_step::new_contact(a, b, self.conflicts.contains(&topology_step::ring_pair(a, b)))
    }

    fn record(&mut self, a: usize, b: usize, met: &[Point], work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let vertex = match met {
            [] => return Ok(()),
            [point] => point.as_vertex(),
            _ => None,
        };
        let Some(vertex) = vertex else {
            work.allocate(64)?;
            self.conflicts.insert(topology_step::ring_pair(a, b));
            return Ok(());
        };
        for ring in [a, b] {
            if self.contacts.insert((arcs::vertex_key(vertex), ring)) {
                work.allocate(64)?;
            }
        }
        Ok(())
    }
}

/// Collect every incidence, including a vertex on the interior of an edge.
/// A proper crossing is a constructed point, a shared arc has two ends.
/// Neither can be an isolated tangency.
fn meeting_rings(
    geographic: bool,
    rings: &[Ring],
    work: &mut GeometryWork,
) -> Result<Option<BTreeSet<(usize, usize)>>, GeometryRefusal> {
    let edges = ring_edges(rings, work)?;
    let boxes: Vec<_> = edges.iter().map(|(a, b, _)| arcs::arc_box(geographic, *a, *b)).collect();
    let index = ArcIndex::new(geographic, &boxes, work)?;
    let mut incidence = Incidence::default();
    index.pairs(
        &mut |i, j, work| {
            let ((a0, a1, a), (b0, b1, b)) = (edges[i], edges[j]);
            if incidence.is_new(a, b) {
                let p = Point::vertex;
                let met = arcs::meet(&p(a0), &p(a1), &p(b0), &p(b1), work)?;
                incidence.record(a, b, &met, work)?;
            }
            Ok(false)
        },
        work,
    )?;
    let Incidence { conflicts, contacts } = incidence;
    if conflicts.is_empty() && disconnected(rings.len(), contacts, work)? {
        return Ok(None);
    }
    Ok(Some(conflicts))
}

/// The rings of one polygon under admission, its shell first.
struct Lying<'a> {
    rings: &'a [Ring],
    /// On which side of each ring its region lies.
    sides: Vec<bool>,
    /// The boxes at which each region is tried: a ring at one side of the
    /// antimeridian can touch one at the other side.
    boxes: Vec<Vec<[f64; 4]>>,
    /// Pairs that cross or overlap, the lower one first.
    conflicts: BTreeSet<(usize, usize)>,
    work: &'a mut GeometryWork,
}

impl Lying<'_> {
    /// After excluding crossings and contact cycles, two simple rings
    /// share at most one point. Removing it leaves each rim connected,
    /// so the first vertex off the other rim decides its entire open side.
    fn start(&mut self, of: usize, other: usize) -> Result<Rel, GeometryRefusal> {
        for &vertex in self.rings[of].vertices().iter().take(2) {
            let side = self.rings[other].locate_direction(vertex, self.work)?;
            if side != Rel::Boundary {
                return Ok(region_relation(side, self.sides[other]));
            }
        }
        Ok(Rel::Boundary)
    }

    /// Whether ring `i` lies `inside` the region of ring `j`, or else off it, and ring `j` off that of ring `i`.
    fn lie(&mut self, i: usize, j: usize, inside: bool) -> Result<bool, GeometryRefusal> {
        let conflict = self.conflicts.contains(&topology_step::ring_pair(i, j));
        let (mut first, mut other) = (None, None);
        loop {
            match lying(conflict, first, other, inside) {
                Lie::Told(so) => return Ok(so),
                Lie::AskFirst => first = Some(self.start(i, j)?),
                Lie::AskOther => other = Some(self.start(j, i)?),
            }
        }
    }
}

/// Why a polygon's admitted rings do not form a polygon: a hole must lie
/// inside its shell and holes have disjoint interiors. Isolated tangencies
/// are allowed only while the polygon interior stays connected.
pub(crate) fn polygon_defect(
    geographic: bool,
    rings: &[Ring],
    work: &mut GeometryWork,
) -> Result<Option<&'static str>, GeometryRefusal> {
    if !topology_step::check_holes(rings.len()) {
        return Ok(None);
    }
    let Some(conflicts) = meeting_rings(geographic, rings, work)? else {
        return Ok(Some("disconnected polygon interior"));
    };
    let sides: Vec<bool> = rings
        .iter()
        .enumerate()
        .map(|(index, ring)| region_left(ring, geographic, topology_step::is_hole(index)))
        .collect();
    let boxes = rings
        .iter()
        .zip(&sides)
        .map(|(ring, left)| arcs::turns(geographic, ring.bounds(*left)))
        .collect();
    let mut lying = Lying { rings, sides, boxes, conflicts, work };
    check_rings(&mut lying)
}

fn check_rings(lying: &mut Lying<'_>) -> Result<Option<&'static str>, GeometryRefusal> {
    let mut check = PolygonCheck::new(lying.rings.len());
    loop {
        let answer = match check.next() {
            RingCheck::InShell(hole) => {
                lying.work.charge(lying.rings[0].vertices().len())?;
                lying.lie(hole, 0, true)?
            }
            RingCheck::Near(i, j) => {
                lying.work.charge(1)?;
                lying.conflicts.contains(&topology_step::ring_pair(i, j))
                    || crate::boxes::some_boxes_meet(&lying.boxes[i], &lying.boxes[j])
            }
            RingCheck::Apart(i, j) => {
                lying.work.charge(lying.rings[i].vertices().len() + lying.rings[j].vertices().len())?;
                lying.lie(i, j, false)?
            }
            RingCheck::Done(found) => {
                return Ok(found.map(|defect| match defect {
                    Defect::Shell => "hole outside or crossing shell",
                    Defect::Holes => "overlapping holes",
                }));
            }
        };
        check.advance(answer);
    }
}

/// Whether any two of a multipart value's admitted polygons share an edge
/// or interior points. Isolated contacts are allowed, and so is a shared
/// edge along the antimeridian written at +180 in one part and -180 in the
/// other: a value that crosses it, split there. All parts share one
/// packed index: edges of different parts are compared once, each ring is
/// located in the others by one vertex, and only edges near another part are
/// refined.
pub(crate) fn parts_overlap(
    geographic: bool,
    parts: &[&[Ring]],
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    work.scoped(|work| {
        let shape = Shape::of_rings(geographic, parts, work)?;
        let (contact, overlap) = part_contacts(&shape, geographic, work)?;
        if overlap {
            return Ok(true);
        }
        for (own, rings) in parts.iter().enumerate() {
            for ring in rings.iter() {
                let relations =
                    shape.polygon_relations(&Point::vertex(ring.vertices()[0]), work)?;
                if inside_other(&relations, own) {
                    return Ok(true);
                }
            }
        }
        if !contact {
            return Ok(false);
        }
        interior_pieces(&shape, work)
    })
}

fn part_contacts(shape: &Shape, geographic: bool, work: &mut GeometryWork) -> Result<(bool, bool), GeometryRefusal> {
    let ends = arcs::seam::Ends::new();
    let mut contact = false;
    let mut overlap = false;
    shape.index.pairs(
        &mut |i, j, work| {
            if shape.polygon_of(i) == shape.polygon_of(j) {
                return Ok(false);
            }
            let met = meet(&shape.edges[i], &shape.edges[j], work)?;
            if topology_step::shares_edge(met.len()) {
                // The meridian that the two sides of a cut share is inside their union.
                if geographic && ends.two_sides(shape.edges[i].raw, shape.edges[j].raw) {
                    contact = true;
                    return Ok(false);
                }
                overlap = true;
                return Ok(true);
            }
            contact |= !met.is_empty();
            Ok(false)
        },
        work,
    )?;
    Ok((contact, overlap))
}

fn interior_pieces(shape: &Shape, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    for id in 0..shape.edges.len() {
        let own = shape
            .polygon_of(id)
            .ok_or_else(|| crate::invalid("An edge bounds no polygon"))?;
        let edge = &shape.edges[id];
        let (start, end) = edge.points();
        let found = work.scoped(|work| {
            let others: Vec<_> = shape
                .candidates(&shape.arc_box(&start, &end), work)?
                .into_iter()
                .filter(|other| shape.polygon_of(*other) != Some(own))
                .collect();
            if others.is_empty() {
                return Ok(false);
            }
            let cuts = cuts(edge, others.iter().map(|other| &shape.edges[*other]), work)?;
            for pair in cuts.windows(2) {
                let middle = arcs::between(&pair[0].0, &pair[1].0, work)?;
                if inside_other(&shape.polygon_relations(&middle, work)?, own) {
                    return Ok(true);
                }
            }
            Ok::<_, GeometryRefusal>(false)
        })?;
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Exact Cartesian area accumulation shares the operation's work account,
/// releasing the previous accumulator's byte reservation so peak bytes stay
/// bounded per ring.
pub(crate) fn add_area(
    sum: &mut Rational,
    term: &Rational,
    positive: bool,
    held: &mut usize,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    let next = crate::exact::arithmetic(work, &[sum, term], || {
        if positive {
            &*sum + term
        } else {
            &*sum - term
        }
    })?;
    let next_bytes = crate::exact::bytes(&next);
    work.allocate(next_bytes)?;
    work.release(*held);
    *held = next_bytes;
    *sum = next;
    Ok(())
}

pub(crate) fn area(sum: &Rational, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    use num_traits::ToPrimitive;
    crate::exact::arithmetic(work, &[sum], || {
        (sum / Rational::from_integer(2.into()))
            .to_f64()
            .ok_or_else(|| crate::invalid("Area exceeds finite binary64"))
    })?
}

/// Twice a Cartesian ring's signed area, exactly: the shoelace sum of its
/// admitted binary64 vertices.
pub(crate) fn twice_ring_area(
    ring: &[Pos],
    work: &mut GeometryWork,
) -> Result<Rational, GeometryRefusal> {
    let mut signed = Rational::from_integer(0.into());
    let Some(&first) = ring.first() else {
        return Ok(signed);
    };
    work.scoped(|work| {
        let mut previous = crate::exact::binary64(first, work)?;
        let mut held = 0usize;
        for &raw in &ring[1..] {
            let (next, term) = work.scoped(|work| {
                let next = crate::exact::binary64(raw, work)?;
                let term = crate::exact::arithmetic(
                    work,
                    &[&previous[0], &previous[1], &next[0], &next[1]],
                    || &previous[0] * &next[1] - &previous[1] * &next[0],
                )?;
                Ok((next, term))
            })?;
            add_area(&mut signed, &term, true, &mut held, work)?;
            previous = next;
        }
        Ok(())
    })?;
    Ok(signed)
}

/// Admitted Cartesian polygon parts are disjoint. Their exact signed-ring
/// reduction never cancels large world offsets.
pub(crate) fn polygon_area(
    geometry: &Geometry,
    work: &mut GeometryWork,
) -> Result<Rational, GeometryRefusal> {
    use num_traits::Signed;
    let mut sum = Rational::from_integer(0.into());
    let mut held = 0usize;
    for polygon in geometry.polygons() {
        for (index, ring) in polygon.iter().enumerate() {
            let signed = twice_ring_area(ring, work)?;
            add_area(&mut sum, &signed.abs(), index == 0, &mut held, work)?;
        }
    }
    Ok(sum)
}

#[derive(Clone, Copy)]
pub(crate) enum BoundaryDomain {
    Union,
    Areas,
    Lines,
}

pub(crate) struct BoundaryPiece<'a> {
    /// The original plane and direction survive rounding either cut to a pole.
    pub edge: &'a Edge,
    pub start: Pos,
    pub end: Pos,
    pub interior_left: bool,
    pub rounding_error_m: f64,
    pub twice_area: Rational,
}

pub(crate) enum ArcTurn {
    East,
    West,
    Meridian,
    Pole(f64),
}

/// A polar endpoint has zero horizontal projection and gives a meridian.
/// Between nonpolar directions, even a turn that rounds to 180 degrees
/// has an east or west side unless the plane contains the axis.
pub(crate) fn arc_turn(a: Vector, b: Vector, work: &mut GeometryWork) -> Result<ArcTurn, GeometryRefusal> {
    let (p, q) = ([a[0], a[1]], [b[0], b[1]]);
    if p == q || p == [0.0; 2] || q == [0.0; 2] {
        return Ok(ArcTurn::Meridian);
    }
    let eastward = arcs::exact_sign(a, b, [0.0, 0.0, 1.0], work)?;
    if eastward > 0 {
        return Ok(ArcTurn::East);
    }
    if eastward < 0 {
        return Ok(ArcTurn::West);
    }
    // With exactly collinear horizontal directions, a negative dot product
    // alone distinguishes opposite meridians from the same meridian.
    if a[0] * b[0] + a[1] * b[1] < 0.0 {
        let north = arcs::descent(a, b, a, work)? < 0;
        return Ok(ArcTurn::Pole(if north { 90.0 } else { -90.0 }));
    }
    Ok(ArcTurn::Meridian)
}

/// The pole an edge runs over or ends at, if any.
fn pole_of(edge: &Edge, work: &mut GeometryWork) -> Result<Option<f64>, GeometryRefusal> {
    if let Some(pole) = poles::pole_of(edge.raw.0, edge.raw.1) {
        return Ok(Some(pole));
    }
    Ok(match arc_turn(edge.start, edge.end, work)? {
        ArcTurn::Pole(pole) => Some(pole),
        ArcTurn::Meridian | ArcTurn::East | ArcTurn::West => None,
    })
}

/// How far, in degrees, the sectors cover a turn: each runs east from its
/// first longitude by its width. Longitudes may be written in any turn, and
/// what two sectors share counts once.
fn degrees_covered(sectors: &[(f64, f64)]) -> f64 {
    let mut runs: Vec<(f64, f64)> = Vec::with_capacity(sectors.len().saturating_mul(2));
    for &(west, width) in sectors {
        if width >= 360.0 {
            return 360.0;
        }
        let west = west.rem_euclid(360.0);
        let east = west + width;
        if east > 360.0 {
            runs.extend([(west, 360.0), (0.0, east - 360.0)]);
        } else {
            runs.push((west, east));
        }
    }
    runs.sort_by(|a, b| a.0.total_cmp(&b.0));
    poles::counted_once(&runs).iter().fold(0.0, |covered, (west, east)| covered + (east - west))
}

fn add_pole_sides(sides: &mut [Vec<f64>; 2], (p, q): (Pos, Pos), pole: f64, left: bool) {
    let mut on_its_side = |reaches: bool, longitude: f64| {
        let [east, west] = &mut *sides;
        if poles::has_the_area_east(pole > 0.0, reaches, left) { east.push(longitude) } else { west.push(longitude) }
    };
    if p[1] != pole {
        on_its_side(true, p[0]);
    }
    if q[1] != pole {
        on_its_side(false, q[0]);
    }
}

fn pole_sides(shape: &Shape, pole: f64, work: &mut GeometryWork) -> Result<Vec<[Vec<f64>; 2]>, GeometryRefusal> {
    // The longitudes at which each polygon's edges leave or reach the
    // pole: those with its inside to the east, then those with it to the west.
    let mut sides: Vec<[Vec<f64>; 2]> = vec![[Vec::new(), Vec::new()]; shape.polygons.len()];
    for (id, edge) in shape.edges.iter().enumerate() {
        let (Some(polygon), Some(left)) = (shape.polygon_of(id), shape.interior_left(id)) else { continue };
        if pole_of(edge, work)? != Some(pole) {
            continue;
        }
        work.allocate(2 * std::mem::size_of::<f64>())?;
        add_pole_sides(&mut sides[polygon], edge.raw, pole, left);
    }
    Ok(sides)
}

/// The angles, in degrees, that the union of a geometry's areas takes at the
/// two poles, added up. The lon/lat area integral along the union's boundary
/// lacks them: a whole turn where a pole lies inside, the angle between the
/// two edges of an area that has it on its boundary.
pub(crate) fn degrees_at_the_poles(geometry: &Geometry, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    work.scoped(|work| {
        let parts = Parts { areas: true, lines: false, points: false };
        let frame = &geometry.space.frame;
        let shape = Shape::new(frame, &[geometry], parts, work)?;
        work.charge(shape.edges.len().saturating_mul(2))?;
        work.allocate(shape.polygons.len().saturating_mul(2 * std::mem::size_of::<[Vec<f64>; 2]>()))?;
        let mut total = 0.0;
        for pole in [90.0, -90.0] {
            let sides = pole_sides(&shape, pole, work)?;
            let relations = shape.polygon_relations(&Point::vertex(arcs::embed(frame, [0.0, pole])), work)?;
            let mut sectors = Vec::with_capacity(relations.len());
            for ([east, west], relation) in sides.iter().zip(relations) {
                if topology_step::no_pole_edges(east.len(), west.len()) {
                    if relation == Rel::Inside {
                        sectors.push((0.0, 360.0));
                    }
                    continue;
                }
                for &from in east {
                    work.charge(west.len())?;
                    let width = west.iter().map(|to| (to - from).rem_euclid(360.0)).fold(360.0, f64::min);
                    sectors.push((from, width));
                }
            }
            total += degrees_covered(&sectors);
        }
        Ok(total)
    })
}

/// The exposed boundary of the members' union, piece by piece: each edge is
/// cut where any other edge meets it, and a piece covered by another
/// member's interior, by area on both sides, or by an earlier duplicate is
/// dropped. New vertices are rounded to binary64 coordinates; a piece
/// reports the larger rounding of its ends in metres.
pub(crate) fn visit_boundary(
    geometry: &Geometry,
    members: &[&Geometry],
    domain: BoundaryDomain,
    work: &mut GeometryWork,
    visit: &mut impl FnMut(BoundaryPiece<'_>, &mut GeometryWork) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    visit_boundary_at(geometry, members, domain, &|_| true, work, visit)
}

/// The pieces of [`visit_boundary`] that lie on the edges that are asked for,
/// by their two positions as written. All edges are read once and may cover a
/// piece, but no other edge is cut or judged.
pub(crate) fn visit_boundary_at(
    geometry: &Geometry,
    members: &[&Geometry],
    domain: BoundaryDomain,
    asked: &dyn Fn((Pos, Pos)) -> bool,
    work: &mut GeometryWork,
    visit: &mut impl FnMut(BoundaryPiece<'_>, &mut GeometryWork) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    work.scoped(|work| {
        let frame = &geometry.space.frame;
        let parts = boundary_parts(domain);
        let shape = Shape::new(frame, members, parts, work)?;
        let planar_area =
            topology_step::planar_area(matches!(domain, BoundaryDomain::Areas), shape.geographic);
        for id in 0..shape.edges.len() {
            let edge = &shape.edges[id];
            if edge.role == Role::Collapsed || !asked(edge.raw) {
                continue;
            }
            let stop = work.scoped(|work| visit_edge(&shape, id, frame, planar_area, work, visit))?;
            if stop {
                return Ok(true);
            }
        }
        Ok(false)
    })
}

fn boundary_parts(domain: BoundaryDomain) -> Parts {
    Parts {
        areas: !matches!(domain, BoundaryDomain::Lines),
        lines: !matches!(domain, BoundaryDomain::Areas),
        points: matches!(domain, BoundaryDomain::Union),
    }
}

fn visit_edge(
    shape: &Shape, id: usize, frame: &CoordinateFrame, planar_area: bool,
    work: &mut GeometryWork,
    visit: &mut impl FnMut(BoundaryPiece<'_>, &mut GeometryWork) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    let edge = &shape.edges[id];
    let (a, b) = edge.points();
    let is_area = matches!(edge.role, Role::Area(_));
    let candidates: Vec<usize> = shape
        .candidates(&shape.arc_box(&a, &b), work)?
        .into_iter()
        .filter(|other| topology_step::candidate(*other, id, shape.edges[*other].role == Role::Collapsed))
        .collect();
    let cuts = edge_cuts(shape, edge, &a, &b, &candidates, work)?;
    let normal = arcs::left_normal(true, &a, &b, work)?;
    let overlapping = coplanar_edges(shape, edge, &a, &b, &candidates, work)?;
    for pair in cuts.windows(2) {
        let middle = piece_middle(edge, &a, pair, !overlapping.is_empty(), shape.has_areas(), work)?;
        let Some(sides) = visible_sides(shape, id, is_area, middle.as_ref(), &overlapping, &normal, work)? else {
            continue;
        };
        let piece = boundary_piece(frame, pair, sides, planar_area, edge, work)?;
        if visit(piece, work)? { return Ok(true); }
    }
    Ok(false)
}

fn edge_cuts(
    shape: &Shape, edge: &Edge, a: &Point, b: &Point, candidates: &[usize], work: &mut GeometryWork,
) -> Result<Vec<(Point, Option<Pos>)>, GeometryRefusal> {
    if edge.role == Role::Point {
        Ok(vec![(a.clone(), Some(edge.raw.0)), (b.clone(), Some(edge.raw.1))])
    } else {
        cuts(edge, candidates.iter().map(|other| &shape.edges[*other]), work)
    }
}

fn coplanar_edges(
    shape: &Shape, edge: &Edge, a: &Point, b: &Point, candidates: &[usize], work: &mut GeometryWork,
) -> Result<Vec<usize>, GeometryRefusal> {
    // Only edges on this edge's great circle can share a piece.
    let mut overlapping = Vec::new();
    for &other in candidates {
        let candidate = &shape.edges[other];
        let (c, d) = candidate.points();
        if edge.role == Role::Point
            || candidate.role != Role::Point
                && arcs::coplanar(a, b, &c, work)?
                && arcs::coplanar(a, b, &d, work)?
        {
            overlapping.push(other);
        }
    }
    Ok(overlapping)
}

fn piece_middle(
    edge: &Edge, a: &Point, pair: &[(Point, Option<Pos>)], overlaps: bool, areas: bool, work: &mut GeometryWork,
) -> Result<Option<Point>, GeometryRefusal> {
    if edge.role == Role::Point {
        Ok(Some(a.clone()))
    } else if topology_step::needs_middle(overlaps, areas) {
        Ok(Some(arcs::between(&pair[0].0, &pair[1].0, work)?))
    } else {
        Ok(None)
    }
}

fn visible_sides(
    shape: &Shape, id: usize, is_area: bool, middle: Option<&Point>, overlapping: &[usize],
    normal: &arcs::Exact, work: &mut GeometryWork,
) -> Result<Option<exposed::Sides>, GeometryRefusal> {
    let mut sides = exposed::Sides::new(shape.interior_left(id));
    if let Some(middle) = middle {
        for &other in overlapping {
            sides = beside(shape, id, is_area, middle, other, normal, work, sides)?;
        }
    }
    if !sides.may_show() { return Ok(None); }
    if let Some(middle) = middle && shape.has_areas() {
        let relation = shape.area_relation(middle, work)?;
        if exposed::is_hidden(relation, is_area) { return Ok(None); }
    }
    Ok(Some(sides))
}

fn beside(
    shape: &Shape, id: usize, is_area: bool, middle: &Point, other: usize,
    normal: &arcs::Exact, work: &mut GeometryWork, sides: exposed::Sides,
) -> Result<exposed::Sides, GeometryRefusal> {
    let edge = &shape.edges[other];
    let (c, d) = edge.points();
    let other_area = matches!(edge.role, Role::Area(_));
    let on = if edge.role == Role::Point {
        arcs::coincide(middle, &c, work)?
    } else {
        arcs::contains(middle, &c, &d, work)?
    };
    if !on {
        return Ok(sides);
    }
    let inside_left = if topology_step::oriented_neighbor(other_area, shape.edges[id].role == Role::Point) {
        // What is left of an edge that runs the other way is right of the piece.
        Some(shape.interior_left(other) == Some(aligned(normal, &c, &d, work)?))
    } else {
        None
    };
    let drawn = topology_step::drawn_before(other_area, is_area, other, id);
    Ok(sides.with(exposed::Beside { drawn, inside_left }))
}

fn boundary_piece<'a>(
    frame: &CoordinateFrame, pair: &[(Point, Option<Pos>)], sides: exposed::Sides, planar_area: bool,
    edge: &'a Edge, work: &mut GeometryWork,
) -> Result<BoundaryPiece<'a>, GeometryRefusal> {
    let end = |point: &(Point, Option<Pos>), work: &mut GeometryWork| match point.1 {
        Some(raw) => Ok::<_, GeometryRefusal>((raw, 0.0)),
        None => arcs::snap(frame, &point.0, work),
    };
    let (start, start_error) = end(&pair[0], work)?;
    let (finish, end_error) = end(&pair[1], work)?;
    let twice_area = if planar_area {
        let (p, q) = (arcs::planar(&pair[0].0, work)?, arcs::planar(&pair[1].0, work)?);
        crate::exact::arithmetic(work, &[&p[0], &p[1], &q[0], &q[1]], || {
            &p[0] * &q[1] - &p[1] * &q[0]
        })?
    } else {
        Rational::from_integer(0.into())
    };
    work.allocate(crate::exact::bytes(&twice_area))?;
    Ok(BoundaryPiece {
        edge,
        start,
        end: finish,
        interior_left: sides.left,
        rounding_error_m: start_error.max(end_error),
        twice_area,
    })
}

/// Whether arc cd runs the same way as the arc whose normal is `normal`,
/// on one great circle.
pub(crate) fn aligned(
    normal: &arcs::Exact,
    c: &Point,
    d: &Point,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    let other = arcs::left_normal(true, c, d, work)?;
    crate::exact::arithmetic(
        work,
        &normal.iter().chain(other.iter()).collect::<Vec<_>>(),
        || {
            use num_traits::Signed;
            (&normal[0] * &other[0] + &normal[1] * &other[1] + &normal[2] * &other[2]).is_positive()
        },
    )
}
