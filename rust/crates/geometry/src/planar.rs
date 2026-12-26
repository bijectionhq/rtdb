//! Boundaries with formats whose WGS84 edges are straight in
//! longitude/latitude: GeoJSON as RFC 7946 reads it, Foundry and most files.
//!
//! Import reads a planar value as the region it bounds in the
//! longitude/latitude plane. Rings are reoriented by their planar winding
//! (shells counterclockwise, holes clockwise), each straight edge is
//! densified until the great elliptic arcs between its vertices stay within
//! the caller's tolerance of it, and parts cut at the antimeridian or closed
//! along a pole's line are joined into one region.
//!
//! Export does the reverse: arcs are densified until planar chords stay
//! within the same tolerance, lines and areas are cut at the antimeridian, and
//! an area's sides along the cut and around a pole are drawn on the ±180 and
//! ±90 lines. Cartesian frames already have planar edges, so both are plain
//! admission there.
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    arcs::{
        self,
        Vector,
    },
    geodesy::SEMI_MAJOR_AXIS_METRES,
    geojson,
    number,
    planar_step::{self, CutSheetMode, PlanarSpaceAction, PoleTransition},
    space::CoordinateFrame,
    Coords,
    Geometry,
    GeometryDeclaration,
    GeometryRefusal,
    GeometryWork,
    Gv,
    Kind,
    Pos,
    Rel,
};

/// The range of `tolerance_m`: how far, in metres, a densified piece may
/// stray from the edge it stands for. A source states it from its own
/// accuracy. It is fixed per call: one relative to each piece's length would
/// shrink with every split and never settle, while a fixed one keeps export
/// then import stable, since each exported chord already fits its arc.
pub const PLANAR_TOLERANCE_RANGE_METRES: std::ops::RangeInclusive<f64> = 0.001..=10_000.0;

fn validate_tolerance(tolerance: f64) -> Result<(), GeometryRefusal> {
    if PLANAR_TOLERANCE_RANGE_METRES.contains(&tolerance) {
        Ok(())
    } else {
        Err(invalid("tolerance_m must be 0.001..10000 metres"))
    }
}
/// Bisection depth after which a piece is short enough to keep as it is.
const MAX_DEPTH: u32 = 48;
/// Pieces longer than this many radians are split before they are compared.
const MAX_PIECE: f64 = std::f64::consts::FRAC_PI_4;

fn lerp(p: Pos, q: Pos, t: f64) -> Pos {
    [p[0] + (q[0] - p[0]) * t, p[1] + (q[1] - p[1]) * t]
}

/// Whether the straight line from `p` to `q` in longitude/latitude (either
/// may lie a turn outside ±180) stays within the tolerance of the great
/// elliptic arc between them. A radian of auxiliary-sphere angle spans at
/// most a metres, so the estimate never understates.
fn fits(p: Pos, q: Pos, tolerance: f64) -> bool {
    let (a, b) = (arcs::direction(p), arcs::direction(q));
    if arcs::angle(a, b) > MAX_PIECE {
        return false;
    }
    [0.25, 0.5, 0.75].into_iter().all(|t| {
        let (angle, _) = arcs::nearest_on_arc(arcs::direction(lerp(p, q, t)), a, b);
        SEMI_MAJOR_AXIS_METRES * angle <= tolerance
    })
}

fn invalid(reason: &str) -> GeometryRefusal {
    crate::invalid(format!("Planar geometry: {reason}"))
}

// ------------------------------------------------------------------ import

/// Admits a value whose WGS84 edges are straight in longitude/latitude as the
/// same region with great elliptic edges.
pub fn from_planar(
    value: &Gv,
    declaration: &GeometryDeclaration,
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    validate_tolerance(tolerance)?;
    match planar_step::planar_space_action(
        declaration.space.frame == CoordinateFrame::Wgs84,
        declaration.space.dimensions == crate::space::Dimensions::Xy,
    ) {
        PlanarSpaceAction::PassThrough => crate::admit_value_with_work(value, declaration, work),
        PlanarSpaceAction::Unsupported => Err(crate::unsupported_space(
            "Planar boundaries take WGS84 ground values",
        )),
        PlanarSpaceAction::Convert => {
            // The conversion's scratch is released before admission accounts for the value it produced.
            let converted = work.scoped(|work| import(value, tolerance, work))?;
            crate::admit_value_with_work(&converted, declaration, work)
        }
    }
}

fn kind(value: &Gv) -> Result<Kind, GeometryRefusal> {
    match value.get("type") {
        Some(Gv::String(name)) => Kind::parse(name).ok_or_else(|| invalid("unknown type")),
        _ => Err(invalid("missing type")),
    }
}

fn items(value: Option<&Gv>) -> Result<&[Gv], GeometryRefusal> {
    match value {
        Some(Gv::Array(items)) => Ok(items),
        _ => Err(invalid("expected an array")),
    }
}

fn position(value: &Gv) -> Result<Pos, GeometryRefusal> {
    let Gv::Array(items) = value else {
        return Err(invalid("expected WGS84 longitude/latitude"));
    };
    if !planar_step::position_arity_ok(items.len()) {
        return Err(invalid("expected WGS84 longitude/latitude"));
    }
    match items.as_slice() {
        [x, y] => match (number(x), number(y)) {
            (Some(x), Some(y)) if crate::boxes::on_earth(x, y) => Ok([x, y]),
            _ => Err(invalid("expected WGS84 longitude/latitude")),
        },
        _ => Err(invalid("expected WGS84 longitude/latitude")),
    }
}

fn positions(value: &Gv, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
    let items = items(Some(value))?;
    work.charge(items.len())?;
    work.allocate(planar_step::positions_alloc_bytes(items.len()))?;
    items.iter().map(position).collect()
}

fn array(points: &[Pos]) -> Gv {
    Gv::Array(
        points
            .iter()
            .map(|p| Gv::Array(vec![Gv::Float(p[0]), Gv::Float(p[1])]))
            .collect(),
    )
}

fn rings_value(rings: &[Vec<Pos>]) -> Gv {
    Gv::Array(rings.iter().map(|ring| array(ring)).collect())
}

fn import(value: &Gv, tolerance: f64, work: &mut GeometryWork) -> Result<Gv, GeometryRefusal> {
    let kind = kind(value)?;
    let coordinates = value.get(kind.contents_key());
    Ok(match kind {
        Kind::Point | Kind::MultiPoint => value.clone(),
        Kind::GeometryCollection => geojson(
            kind,
            Gv::Array(
                items(coordinates)?
                    .iter()
                    .map(|member| import(member, tolerance, work))
                    .collect::<Result<_, _>>()?,
            ),
        ),
        Kind::LineString => {
            let line = positions(coordinates.unwrap_or(&Gv::Null), work)?;
            geojson(kind, array(&densify_line(&line, tolerance, work)?))
        },
        Kind::MultiLineString => geojson(
            kind,
            Gv::Array(
                items(coordinates)?
                    .iter()
                    .map(|line| Ok(array(&densify_line(&positions(line, work)?, tolerance, work)?)))
                    .collect::<Result<_, GeometryRefusal>>()?,
            ),
        ),
        Kind::Polygon | Kind::MultiPolygon => import_polygons(kind, coordinates, tolerance, work)?,
    })
}

fn import_polygons(
    kind: Kind,
    coordinates: Option<&Gv>,
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Gv, GeometryRefusal> {
    let polygons = if kind == Kind::Polygon {
        vec![coordinates.unwrap_or(&Gv::Null)]
    } else {
        items(coordinates)?.iter().collect()
    };
    let (structured, rings) = import_polygon_rings(&polygons, tolerance, work)?;
    let polygons = if rings.iter().flat_map(|(ring, ..)| ring).any(|p| on_seam(*p)) {
        join(rings, work)?
    } else {
        structured
    };
    let mut parts: Vec<_> = polygons.iter().map(|polygon| rings_value(polygon)).collect();
    if planar_step::imported_polygon_is_single(kind == Kind::Polygon, parts.len())
        && let Some(part) = parts.pop()
    {
        Ok(geojson(Kind::Polygon, part))
    } else {
        Ok(geojson(Kind::MultiPolygon, Gv::Array(parts)))
    }
}

fn import_polygon_rings(
    polygons: &[&Gv],
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<(Vec<Vec<Vec<Pos>>>, Vec<(Vec<Pos>, bool, usize)>), GeometryRefusal> {
    let mut structured: Vec<Vec<Vec<Pos>>> = Vec::new();
    let mut rings = Vec::new();
    for (at, polygon) in polygons.iter().enumerate() {
        let mut part = Vec::new();
        for (index, ring) in items(Some(*polygon))?.iter().enumerate() {
            let (ring, hole) = import_one_ring(ring, index, tolerance, work)?;
            part.push(ring.clone());
            rings.push((ring, hole, at));
        }
        structured.push(part);
    }
    Ok((structured, rings))
}

fn import_one_ring(
    raw: &Gv,
    index: usize,
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<(Vec<Pos>, bool), GeometryRefusal> {
    let mut ring = positions(raw, work)?;
    let closed = ring.first() == ring.last();
    if !planar_step::ring_closure_valid(ring.len(), closed) {
        return Err(invalid("unclosed ring"));
    }
    if ring.iter().all(|p| p[0] == ring[0][0]) {
        return Err(invalid("zero area ring"));
    }
    let hole = planar_step::ring_is_hole_index(index);
    if planar_step::ring_needs_reversal(planar_area(&ring) < 0.0, hole) {
        ring.reverse();
    }
    Ok((densify_line(&ring, tolerance, work)?, hole))
}

/// Twice the signed shoelace area of a closed ring in the plane.
fn planar_area(ring: &[Pos]) -> f64 {
    ring.windows(2)
        .map(|pair| pair[0][0] * pair[1][1] - pair[1][0] * pair[0][1])
        .sum()
}

/// The positions of a planar line with each straight edge split until the
/// arcs between consecutive positions stay within the tolerance of it.
fn densify_line(points: &[Pos], tolerance: f64, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
    let mut out = Vec::with_capacity(points.len());
    if let Some(first) = points.first() {
        out.push(*first);
    }
    for pair in points.windows(2) {
        split_planar(pair[0], pair[1], tolerance, 0, &mut out, work)?;
    }
    Ok(out)
}

fn split_planar(
    p: Pos,
    q: Pos,
    tolerance: f64,
    depth: u32,
    out: &mut Vec<Pos>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    work.charge(4)?;
    if planar_step::planar_depth_reached(depth, MAX_DEPTH) || fits(p, q, tolerance) {
        work.allocate(16)?;
        out.push(q);
        return Ok(());
    }
    let middle = lerp(p, q, 0.5);
    split_planar(p, middle, tolerance, depth + 1, out, work)?;
    split_planar(middle, q, tolerance, depth + 1, out, work)
}

/// The key of a direction: ±180 and every longitude of a pole name one point.
fn key(p: Pos) -> [u64; 3] {
    arcs::direction(p).map(f64::to_bits)
}

fn on_seam(p: Pos) -> bool {
    arcs::seam::Ends::new().seam(p)
}

fn cross(a: Vector, b: Vector) -> Vector {
    [
        a[1] * b[2] - a[2] * b[1],
        a[2] * b[0] - a[0] * b[2],
        a[0] * b[1] - a[1] * b[0],
    ]
}

fn dot(a: Vector, b: Vector) -> f64 {
    a[0] * b[0] + a[1] * b[1] + a[2] * b[2]
}

/// The left turn, in radians, from the arc u→v onto the arc v→w at v.
fn turn(u: Pos, v: Pos, w: Pos) -> f64 {
    let (u, v, w) = (
        arcs::unit(arcs::direction(u)),
        arcs::unit(arcs::direction(v)),
        arcs::unit(arcs::direction(w)),
    );
    let incoming = cross(cross(u, v), v);
    let outgoing = cross(cross(v, w), v);
    libm::atan2(dot(cross(incoming, outgoing), v), dot(incoming, outgoing))
}

/// Joins planar parts into regions on the ellipsoid. Edges along a pole's
/// line have no length; edges along the antimeridian are split at each
/// other's vertices and cancel against their reverse, as the two sides of a
/// cut do. The rest are linked into rings, turning most to the left where
/// rings touch, and grouped into polygons. Each ring is given with whether it
/// is a hole and with the number of its part. A part of which no edge is left
/// has no boundary, and is refused.
fn join(
    rings: Vec<(Vec<Pos>, bool, usize)>,
    work: &mut GeometryWork,
) -> Result<Vec<Vec<Vec<Pos>>>, GeometryRefusal> {
    let latitudes = collect_seam_latitudes(&rings);
    let edges = build_join_edges(&rings, &latitudes, work)?;
    work.allocate(planar_step::edge_alloc_bytes(edges.len()))?;
    let mut live = cancel_reverse_edges(&edges, work)?;
    check_all_parts_bounded(&rings, &edges, &live)?;
    let linked = link_join_rings(&edges, &mut live, work)?;
    group(linked, work)
}

fn collect_seam_latitudes(rings: &[(Vec<Pos>, bool, usize)]) -> Vec<f64> {
    let mut latitudes: Vec<f64> = rings
        .iter()
        .flat_map(|(ring, ..)| ring)
        .filter(|p| on_seam(**p))
        .map(|p| p[1])
        .collect();
    latitudes.sort_by(f64::total_cmp);
    latitudes.dedup();
    latitudes
}

fn build_join_edges(
    rings: &[(Vec<Pos>, bool, usize)],
    latitudes: &[f64],
    work: &mut GeometryWork,
) -> Result<Vec<(Pos, Pos, bool, usize)>, GeometryRefusal> {
    let mut edges = Vec::new();
    for (ring, hole, part) in rings {
        for pair in ring.windows(2) {
            let (p, q) = (pair[0], pair[1]);
            work.charge(1)?;
            if key(p) == key(q) {
                continue;
            }
            if planar_step::seam_edge_splits(on_seam(p), on_seam(q)) {
                push_split_seam_edge(p, q, latitudes, *hole, *part, &mut edges);
            } else {
                edges.push((p, q, *hole, *part));
            }
        }
    }
    Ok(edges)
}

fn push_split_seam_edge(
    p: Pos,
    q: Pos,
    latitudes: &[f64],
    hole: bool,
    part: usize,
    edges: &mut Vec<(Pos, Pos, bool, usize)>,
) {
    let side = if p[1].abs() == 90.0 { q[0] } else { p[0] };
    let mut stops: Vec<f64> = latitudes
        .iter()
        .copied()
        .filter(|lat| *lat > p[1].min(q[1]) && *lat < p[1].max(q[1]))
        .collect();
    if q[1] < p[1] {
        stops.reverse();
    }
    let mut from = p;
    for lat in stops {
        let to = [side, lat];
        edges.push((from, to, hole, part));
        from = to;
    }
    edges.push((from, q, hole, part));
}

fn cancel_reverse_edges(
    edges: &[(Pos, Pos, bool, usize)],
    work: &mut GeometryWork,
) -> Result<Vec<bool>, GeometryRefusal> {
    let mut open: BTreeMap<([u64; 3], [u64; 3]), Vec<usize>> = BTreeMap::new();
    let mut live = vec![true; edges.len()];
    for (index, (p, q, ..)) in edges.iter().enumerate() {
        work.charge(1)?;
        if let Some(other) = open.get_mut(&(key(*q), key(*p))).and_then(Vec::pop) {
            live[index] = false;
            live[other] = false;
        } else {
            open.entry((key(*p), key(*q))).or_default().push(index);
        }
    }
    Ok(live)
}

fn check_all_parts_bounded(
    rings: &[(Vec<Pos>, bool, usize)],
    edges: &[(Pos, Pos, bool, usize)],
    live: &[bool],
) -> Result<(), GeometryRefusal> {
    let mut unbounded: BTreeSet<usize> = rings.iter().map(|(.., part)| *part).collect();
    for ((.., part), is_live) in edges.iter().zip(live) {
        if *is_live {
            unbounded.remove(part);
        }
    }
    if !unbounded.is_empty() {
        return Err(invalid(
            "a part has no boundary left on the ellipsoid: it is the whole earth, or other parts share all its sides, and no polygon writes it",
        ));
    }
    Ok(())
}

fn link_join_rings(
    edges: &[(Pos, Pos, bool, usize)],
    live: &mut [bool],
    work: &mut GeometryWork,
) -> Result<Vec<(Vec<Pos>, bool)>, GeometryRefusal> {
    let mut outgoing: BTreeMap<[u64; 3], Vec<usize>> = BTreeMap::new();
    for (index, (p, ..)) in edges.iter().enumerate() {
        if live[index] {
            outgoing.entry(key(*p)).or_default().push(index);
        }
    }
    let mut linked = Vec::new();
    for first in 0..edges.len() {
        if live[first] {
            linked.push(trace_joined_ring(edges, &outgoing, live, first, work)?);
        }
    }
    Ok(linked)
}

fn trace_joined_ring(
    edges: &[(Pos, Pos, bool, usize)],
    outgoing: &BTreeMap<[u64; 3], Vec<usize>>,
    live: &mut [bool],
    first: usize,
    work: &mut GeometryWork,
) -> Result<(Vec<Pos>, bool), GeometryRefusal> {
    let start = key(edges[first].0);
    let mut ring = vec![edges[first].0];
    let mut hole = edges[first].2;
    let mut current = first;
    loop {
        work.charge(1)?;
        live[current] = false;
        let (from, to, edge_hole, _) = edges[current];
        hole &= edge_hole;
        ring.push(to);
        if key(to) == start {
            break;
        }
        current = outgoing
            .get(&key(to))
            .into_iter()
            .flatten()
            .copied()
            .filter(|&index| live[index])
            .max_by(|&a, &b| turn(from, to, edges[a].1).total_cmp(&turn(from, to, edges[b].1)))
            .ok_or_else(|| invalid("rings do not close across the antimeridian"))?;
    }
    let last = ring.len() - 1;
    ring[last] = ring[0];
    Ok((ring, hole))
}

/// Polygons from rings whose region lies on their left. Two rings bound one
/// polygon exactly when each lies in the other's region: a shell and its
/// holes, holes of one shell, or two rings each bounding everything outside
/// the other. A ring that came from a shell is listed first.
fn group(
    rings: Vec<(Vec<Pos>, bool)>,
    work: &mut GeometryWork,
) -> Result<Vec<Vec<Vec<Pos>>>, GeometryRefusal> {
    let mut regions = Vec::with_capacity(rings.len());
    for (ring, _) in &rings {
        regions.push(
            work.scoped(|work| arcs::Ring::of_positions(true, ring, work))?
                .ok_or_else(|| invalid("a ring needs three positions"))?,
        );
    }
    let boxes: Vec<Vec<[f64; 4]>> = regions
        .iter()
        .map(|region| arcs::turns(true, region.bounds(true)))
        .collect();
    let mut parent = union_related_rings(&rings, &regions, &boxes, work)?;
    assemble_ring_groups(rings, &mut parent)
}

fn ring_within(
    rings: &[(Vec<Pos>, bool)],
    regions: &[arcs::Ring],
    a: usize,
    b: usize,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    for p in &rings[a].0 {
        match work.scoped(|work| regions[b].locate(*p, work))? {
            Rel::Inside => return Ok(true),
            Rel::Outside => return Ok(false),
            Rel::Boundary => {},
        }
    }
    Ok(false)
}

fn ring_near(rings: &[(Vec<Pos>, bool)], boxes: &[Vec<[f64; 4]>], a: usize, b: usize) -> bool {
    let p = rings[a].0[0];
    boxes[b]
        .iter()
        .any(|bounds| crate::boxes_meet(&[p[0], p[1], p[0], p[1]], bounds))
}

fn root(parent: &mut [usize], mut k: usize) -> usize {
    while parent[k] != k {
        parent[k] = parent[parent[k]];
        k = parent[k];
    }
    k
}

fn union_related_rings(
    rings: &[(Vec<Pos>, bool)],
    regions: &[arcs::Ring],
    boxes: &[Vec<[f64; 4]>],
    work: &mut GeometryWork,
) -> Result<Vec<usize>, GeometryRefusal> {
    let mut parent: Vec<usize> = (0..rings.len()).collect();
    for a in 0..rings.len() {
        for b in a + 1..rings.len() {
            work.charge(1)?;
            if root(&mut parent, a) != root(&mut parent, b)
                && ring_near(rings, boxes, a, b)
                && ring_near(rings, boxes, b, a)
                && ring_within(rings, regions, a, b, work)?
                && ring_within(rings, regions, b, a, work)?
            {
                let (x, y) = (root(&mut parent, a), root(&mut parent, b));
                parent[y] = x;
            }
        }
    }
    Ok(parent)
}

fn assemble_ring_groups(
    rings: Vec<(Vec<Pos>, bool)>,
    parent: &mut [usize],
) -> Result<Vec<Vec<Vec<Pos>>>, GeometryRefusal> {
    let mut groups: Vec<(usize, Vec<usize>)> = Vec::new();
    for k in 0..rings.len() {
        let r = root(parent, k);
        match groups.iter_mut().find(|(group, _)| *group == r) {
            Some((_, members)) => members.push(k),
            None => groups.push((r, vec![k])),
        }
    }
    let mut rings: Vec<Option<(Vec<Pos>, bool)>> = rings.into_iter().map(Some).collect();
    groups
        .into_iter()
        .map(|(_, mut members)| {
            if let Some(shell) = members.iter().position(|&k| matches!(rings[k], Some((_, false)))) {
                members.swap(0, shell);
            }
            members
                .into_iter()
                .map(|k| rings[k].take().map(|(ring, _)| ring).ok_or_else(|| invalid("two polygons share a ring")))
                .collect::<Result<Vec<_>, _>>()
        })
        .collect()
}

// ------------------------------------------------------------------ export

/// A value with straight longitude/latitude edges describing an admitted
/// geometry within `tolerance` metres, cut at the antimeridian.
pub fn to_planar(
    geometry: &Geometry,
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Gv, GeometryRefusal> {
    validate_tolerance(tolerance)?;
    match planar_step::planar_space_action(
        geometry.space.frame == CoordinateFrame::Wgs84,
        geometry.heights.is_none(),
    ) {
        PlanarSpaceAction::PassThrough => return Ok(Gv::from(geometry)),
        PlanarSpaceAction::Unsupported => {
            return Err(crate::unsupported_space("Planar boundaries take WGS84 ground values"));
        }
        PlanarSpaceAction::Convert => {}
    }
    Ok(match (geometry.kind, &geometry.coords) {
        (_, Coords::Collection(members)) => export_collection(members, tolerance, work)?,
        (Kind::LineString, Coords::Points(line)) => export_line_string(line, tolerance, work)?,
        (Kind::MultiLineString, Coords::Lines(lines)) => export_multi_line(lines, tolerance, work)?,
        (Kind::Polygon, Coords::Lines(rings)) => export_polygon(rings, tolerance, work)?,
        (Kind::MultiPolygon, Coords::Polygons(members)) => export_multi_polygon(members, tolerance, work)?,
        _ => Gv::from(geometry),
    })
}

fn export_collection(members: &[Geometry], tolerance: f64, work: &mut GeometryWork) -> Result<Gv, GeometryRefusal> {
    let items = members.iter().map(|m| to_planar(m, tolerance, work)).collect::<Result<Vec<_>, _>>()?;
    Ok(geojson(Kind::GeometryCollection, Gv::Array(items)))
}

fn export_line_string(line: &[Pos], tolerance: f64, work: &mut GeometryWork) -> Result<Gv, GeometryRefusal> {
    let parts = cut_line(line, tolerance, work)?;
    if planar_step::exported_single_part(parts.len()) {
        Ok(geojson(Kind::LineString, array(&parts[0])))
    } else {
        Ok(geojson(Kind::MultiLineString, rings_value(&parts)))
    }
}

fn export_polygon(rings: &[Vec<Pos>], tolerance: f64, work: &mut GeometryWork) -> Result<Gv, GeometryRefusal> {
    let parts = cut_polygon(rings, tolerance, work)?;
    if planar_step::exported_single_part(parts.len()) {
        Ok(geojson(Kind::Polygon, rings_value(&parts[0])))
    } else {
        Ok(geojson(Kind::MultiPolygon, polygons_value(&parts)))
    }
}

fn polygons_value(parts: &[Vec<Vec<Pos>>]) -> Gv {
    Gv::Array(parts.iter().map(|part| rings_value(part)).collect())
}

fn export_multi_line(
    lines: &[Vec<Pos>],
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Gv, GeometryRefusal> {
    let mut parts = Vec::new();
    for line in lines {
        parts.extend(cut_line(line, tolerance, work)?);
    }
    Ok(geojson(Kind::MultiLineString, rings_value(&parts)))
}

fn export_multi_polygon(
    members: &[Vec<Vec<Pos>>],
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Gv, GeometryRefusal> {
    let mut parts = Vec::new();
    for polygon in members {
        parts.extend(cut_polygon(polygon, tolerance, work)?);
    }
    Ok(geojson(Kind::MultiPolygon, polygons_value(&parts)))
}

/// `lon` shifted by whole turns to lie within half a turn of `near`.
fn unwrap_near(lon: f64, near: f64) -> f64 {
    let shift = ((near - lon) / 360.0).round() * 360.0;
    lon + shift
}

/// A line's vertices with continuous longitudes: each arc densified until
/// planar chords stay within the tolerance, and an arc through a pole drawn up
/// its arriving meridian and down its leaving one along the pole's line.
fn unwrapped(points: &[Pos], tolerance: f64, work: &mut GeometryWork) -> Result<Vec<Pos>, GeometryRefusal> {
    let mut out: Vec<Pos> = Vec::with_capacity(points.len());
    let Some(first) = points.first() else {
        return Ok(out);
    };
    out.push(*first);
    for pair in points.windows(2) {
        let Some(&at) = out.last() else {
            return Err(invalid("a line has no vertex"));
        };
        append_unwrapped_edge(at, pair[0], pair[1], tolerance, &mut out, work)?;
        work.charge(4)?;
        work.allocate(48)?;
    }
    Ok(out)
}

fn pole_crossing_lat(p: Pos, q: Pos) -> Option<f64> {
    let bounds = arcs::arc_bounds(p, q);
    if bounds[3] >= 90.0 {
        Some(90.0)
    } else if bounds[1] <= -90.0 {
        Some(-90.0)
    } else {
        None
    }
}

fn append_unwrapped_edge(
    at: Pos,
    p: Pos,
    q: Pos,
    tolerance: f64,
    out: &mut Vec<Pos>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    let pole = pole_crossing_lat(p, q);
    match planar_step::pole_transition_mode(pole.is_some(), p[1].abs() == 90.0, q[1].abs() == 90.0) {
        PoleTransition::OverPole => {
            let lat = pole.unwrap_or(90.0);
            let leave = unwrap_near(q[0], at[0]);
            out.extend([[at[0], lat], [leave, lat], [leave, q[1]]]);
            Ok(())
        }
        PoleTransition::LeavePole => {
            let leave = unwrap_near(q[0], at[0]);
            if leave != at[0] {
                out.push([leave, p[1]]);
            }
            out.push([leave, q[1]]);
            Ok(())
        }
        PoleTransition::ArrivePole => {
            out.push([at[0], q[1]]);
            Ok(())
        }
        PoleTransition::Standard => {
            let end = [unwrap_near(q[0], at[0]), q[1]];
            split_arc(at, end, tolerance, 0, out, work)
        }
    }
}

fn split_arc(
    p: Pos,
    q: Pos,
    tolerance: f64,
    depth: u32,
    out: &mut Vec<Pos>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    work.charge(4)?;
    if planar_step::planar_depth_reached(depth, MAX_DEPTH) || fits(p, q, tolerance) {
        work.allocate(16)?;
        out.push(q);
        return Ok(());
    }
    let middle = arcs::position(arcs::interpolate(
        arcs::direction(p),
        arcs::direction(q),
        0.5,
    ));
    let middle = [unwrap_near(middle[0], p[0]), middle[1]];
    split_arc(p, middle, tolerance, depth + 1, out, work)?;
    split_arc(middle, q, tolerance, depth + 1, out, work)
}

/// The turn holding a continuous longitude: 0 for [-180, 180].
fn sheet(lon: f64) -> f64 {
    ((lon + 180.0) / 360.0).floor()
}

/// Splits continuous vertices where they cross a line 180 + 360k degrees,
/// at the crossing latitude on the edge's arc; each piece is returned in
/// [-180, 180], its ends on the cut written as ±180. An edge that runs along
/// the cut goes with the side that has the ring's area, on its left, or else
/// with the piece that it continues.
fn pieces(vertices: &[Pos], area: bool) -> Vec<Vec<Pos>> {
    let mut pieces: Vec<Vec<Pos>> = Vec::new();
    let mut current: Vec<Pos> = Vec::new();
    let mut current_sheet = None;
    for pair in vertices.windows(2) {
        let (p, q) = (pair[0], pair[1]);
        if p == q {
            continue;
        }
        for piece in edge_cut_stops(p, q).windows(2) {
            let (a, b) = (piece[0], piece[1]);
            let turn = piece_turn(a, b, area, current_sheet);
            if current_sheet != Some(turn) {
                if planar_step::piece_has_segment(current.len()) {
                    pieces.push(std::mem::take(&mut current));
                }
                current.clear();
                current_sheet = Some(turn);
                push_piece_point(&mut current, a, turn);
            }
            push_piece_point(&mut current, b, turn);
        }
    }
    if planar_step::piece_has_segment(current.len()) {
        pieces.push(current);
    }
    pieces
}

fn push_piece_point(piece: &mut Vec<Pos>, point: Pos, turn: f64) {
    let point = [point[0] - 360.0 * turn, point[1]];
    if piece.last() != Some(&point) {
        piece.push(point);
    }
}

fn edge_cut_stops(p: Pos, q: Pos) -> Vec<Pos> {
    let (low, high) = (p[0].min(q[0]), p[0].max(q[0]));
    let mut stops = vec![p];
    let first = ((low - 180.0) / 360.0).ceil() as i64;
    let last = ((high - 180.0) / 360.0).floor() as i64;
    let mut cuts: Vec<Pos> = (first..=last)
        .map(|k| 180.0 + 360.0 * k as f64)
        .filter(|line| *line > low && *line < high)
        .map(|line| [line, crossing_latitude(p, q, line)])
        .collect();
    if q[0] < p[0] {
        cuts.reverse();
    }
    stops.extend(cuts);
    stops.push(q);
    stops
}

fn piece_turn(a: Pos, b: Pos, area: bool, current_sheet: Option<f64>) -> f64 {
    let along_cut = a[0] == b[0] && (a[0] - 180.0).rem_euclid(360.0) == 0.0;
    match planar_step::cut_sheet_mode(along_cut, area, b[1] > a[1]) {
        CutSheetMode::Midpoint => sheet((a[0] + b[0]) / 2.0),
        CutSheetMode::WestSide => sheet(a[0]) - 1.0,
        CutSheetMode::EastSide => sheet(a[0]),
        CutSheetMode::KeepCurrent => current_sheet.unwrap_or(0.0),
    }
}

/// The latitude where the arc p→q meets the meridian of the continuous
/// longitude `line`. Along a pole's line that is the pole.
fn crossing_latitude(p: Pos, q: Pos, line: f64) -> f64 {
    if p[1] == q[1] && p[1].abs() == 90.0 {
        return p[1];
    }
    let normal = cross(arcs::direction(p), arcs::direction(q));
    let meridian = arcs::direction([line, 0.0]);
    // The meridian's plane holds the z axis and its equatorial direction.
    let plane = cross(meridian, [0.0, 0.0, 1.0]);
    let mut point = cross(normal, plane);
    if dot(point, meridian) < 0.0 {
        point = point.map(|x| -x);
    }
    arcs::position(point)[1]
}

fn cut_line(
    line: &[Pos],
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Vec<Vec<Pos>>, GeometryRefusal> {
    Ok(pieces(&unwrapped(line, tolerance, work)?, false))
}

/// Position along the frame's boundary walked counterclockwise: up the east
/// side, west along the top, down the west side, east along the bottom.
fn frame_parameter(p: Pos) -> f64 {
    if p[0] == 180.0 && p[1] < 90.0 {
        p[1] + 90.0
    } else if p[1] == 90.0 {
        180.0 + (180.0 - p[0])
    } else if p[0] == -180.0 {
        540.0 + (90.0 - p[1])
    } else {
        720.0 + (p[0] + 180.0)
    }
}

/// The frame's corners and their parameters.
const CORNERS: [(f64, Pos); 4] = [
    (180.0, [180.0, 90.0]),
    (540.0, [-180.0, 90.0]),
    (720.0, [-180.0, -90.0]),
    (0.0, [180.0, -90.0]),
];

fn planar_contains(ring: &[Pos], p: Pos) -> bool {
    let mut inside = false;
    for pair in ring.windows(2) {
        let (a, b) = (pair[0], pair[1]);
        if (a[1] > p[1]) != (b[1] > p[1])
            && p[0] < a[0] + (p[1] - a[1]) * (b[0] - a[0]) / (b[1] - a[1])
        {
            inside = !inside;
        }
    }
    inside
}

/// The closed ring, begun at a position that is no pole. A pole has the
/// longitudes of the sides that meet there, so a ring that begins with one
/// would end at another longitude than it starts from.
fn off_the_poles(ring: &[Pos]) -> Vec<Pos> {
    let open = &ring[..ring.len().saturating_sub(1)];
    let start = open.iter().position(|p| p[1].abs() != 90.0).unwrap_or(0);
    let mut turned: Vec<Pos> = open[start..].iter().chain(&open[..start]).copied().collect();
    turned.extend(turned.first().copied());
    turned
}

/// An admitted polygon as planar polygons: rings crossing the antimeridian
/// are cut there and the pieces closed along the frame with the region on
/// their left; holes join the piece holding them.
fn cut_polygon(
    rings: &[Vec<Pos>],
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Vec<Vec<Vec<Pos>>>, GeometryRefusal> {
    let (open, closed) = classify_polygon_rings(rings, tolerance, work)?;
    work.allocate(planar_step::edge_alloc_bytes(open.len()))?;
    let shells = close_open_pieces(&open, work)?;
    Ok(attach_holes_to_shells(shells, closed))
}

fn classify_polygon_rings(
    rings: &[Vec<Pos>],
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<(Vec<Vec<Pos>>, Vec<Vec<Pos>>), GeometryRefusal> {
    let mut open: Vec<Vec<Pos>> = Vec::new();
    let mut closed: Vec<Vec<Pos>> = Vec::new();
    for ring in rings {
        let vertices = unwrapped(&off_the_poles(&arcs::without_seam_cuts(true, ring)), tolerance, work)?;
        let mut parts = pieces(&vertices, true);
        let single_closed = !parts.is_empty()
            && !vertices.is_empty()
            && planar_step::ring_wraps_single_closed(
                parts.len(),
                parts[0].first() == parts[0].last(),
                sheet(vertices[0][0]) == sheet(vertices[vertices.len() - 1][0]),
            );
        if single_closed {
            closed.append(&mut parts);
            continue;
        }
        stitch_split_ring(&mut parts);
        open.extend(parts);
    }
    Ok((open, closed))
}

fn stitch_split_ring(parts: &mut Vec<Vec<Pos>>) {
    let len = parts.len();
    if len < 2 {
        return;
    }
    let endpoints_match = parts[len - 1].last() == parts[0].first();
    let away_from_seam = parts[0].first().is_some_and(|p| p[0].abs() != 180.0);
    if planar_step::piece_stitch_needed(len, endpoints_match, away_from_seam)
        && let Some(mut joined) = parts.pop()
    {
        joined.extend_from_slice(&parts[0][1..]);
        parts[0] = joined;
    }
}

fn close_open_pieces(
    open: &[Vec<Pos>],
    work: &mut GeometryWork,
) -> Result<Vec<Vec<Pos>>, GeometryRefusal> {
    let mut shells: Vec<Vec<Pos>> = Vec::new();
    let mut used = vec![false; open.len()];
    for first in 0..open.len() {
        if !used[first] {
            shells.push(trace_closed_frame_ring(open, first, &mut used, work)?);
        }
    }
    Ok(shells)
}

fn trace_closed_frame_ring(
    open: &[Vec<Pos>],
    first: usize,
    used: &mut [bool],
    work: &mut GeometryWork,
) -> Result<Vec<Pos>, GeometryRefusal> {
    let mut ring: Vec<Pos> = Vec::new();
    let mut current = first;
    loop {
        work.charge(1)?;
        used[current] = true;
        append_dedup_points(&mut ring, &open[current]);
        let end = frame_parameter(*open[current].last().ok_or_else(|| invalid("a piece has no end"))?);
        let next = next_frame_piece(open, used, first, end)?;
        let gap = (frame_parameter(open[next][0]) - end).rem_euclid(1080.0);
        append_frame_corners(&mut ring, end, gap);
        if next == first {
            let first_pt = ring[0];
            append_dedup_points(&mut ring, &[first_pt]);
            break;
        }
        current = next;
    }
    Ok(ring)
}

fn append_dedup_points(ring: &mut Vec<Pos>, points: &[Pos]) {
    for p in points {
        if ring.last() != Some(p) {
            ring.push(*p);
        }
    }
}

fn next_frame_piece(
    open: &[Vec<Pos>],
    used: &[bool],
    first: usize,
    end: f64,
) -> Result<usize, GeometryRefusal> {
    (0..open.len())
        .filter(|&index| !used[index] || index == first)
        .min_by(|&a, &b| {
            let gap = |index: usize| (frame_parameter(open[index][0]) - end).rem_euclid(1080.0);
            gap(a).total_cmp(&gap(b))
        })
        .ok_or_else(|| invalid("pieces do not close along the antimeridian"))
}

fn append_frame_corners(ring: &mut Vec<Pos>, end: f64, gap: f64) {
    let mut corners: Vec<(f64, Pos)> = CORNERS
        .iter()
        .map(|(at, point)| ((at - end).rem_euclid(1080.0), *point))
        .filter(|(along, _)| *along > 0.0 && *along < gap)
        .collect();
    corners.sort_by(|a, b| a.0.total_cmp(&b.0));
    for (_, point) in corners {
        append_dedup_points(ring, &[point]);
    }
}

fn attach_holes_to_shells(mut shells: Vec<Vec<Pos>>, closed: Vec<Vec<Pos>>) -> Vec<Vec<Vec<Pos>>> {
    let mut holes = Vec::new();
    for ring in closed {
        if planar_area(&ring) >= 0.0 {
            shells.push(ring);
        } else {
            holes.push(ring);
        }
    }
    let mut polygons: Vec<Vec<Vec<Pos>>> = shells.into_iter().map(|shell| vec![shell]).collect();
    for hole in holes {
        let probe = lerp(hole[0], hole[1], 0.5);
        match polygons.iter_mut().find(|polygon| planar_contains(&polygon[0], probe)) {
            Some(polygon) => polygon.push(hole),
            None => polygons.push(vec![
                vec![[-180.0, -90.0], [180.0, -90.0], [180.0, 90.0], [-180.0, 90.0], [-180.0, -90.0]],
                hole,
            ]),
        }
    }
    polygons
}

#[cfg(test)]
#[path = "planar_tests.rs"]
mod tests;
