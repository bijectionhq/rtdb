use super::spatial_step;

use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;

use rtdb_geometry::{
    Coords, Geometry, GeometryBound, GeometryRefusal, GeometryRefusalCode, GeometrySpace,
    GeometryWork, Kind, LARGE, Pos, TierBound, arcs, construction, extent,
    measure::{Measurement, measure}, operations::{self, Overlay},
    predicates::{self, TopologyPredicate}, wkb, wkt,
};
use rtdb_geometry::spatial_read::{Location, Predicate, WORK_BYTES, WORK_STEPS, geometry_error, invalid};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    numeric::{integer, number},
    spatial_geometry::SpatialValue,
    value::Value,
}};

use crate::aggregate::{SpatialAggregate, spatial::{Band, Reduction, UnionState, band_step}};
use crate::catalog::ScalarId;
use crate::context::EvalContext;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn bound(value: Option<&Value>) -> Result<Option<f64>> {
    value
        .filter(|value| !is_null(value))
        .map(|value| {
            number(value)
                .filter(|bound| spatial_step::valid_bound(bound.is_finite(), *bound >= 0.0))
                .ok_or_else(|| invalid("A spatial bound must be finite and nonnegative"))
        })
        .transpose()
}

fn eval_spatial_dispatch(is_distance: bool, args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let ([value, region, operation], bounds) = args.split_first_chunk::<3>().ok_or_else(|| invalid("A spatial expression requires a value, region and operation"))?;
    let within_first = matches!(region, Value::Utf8(name) if name == "within_distance");
    let (region, operation) = spatial_step::region_and_operation(is_distance, within_first, region, operation);
    if !spatial_step::valid_bounds(is_distance, bounds.len()) {
        return Err(Anomaly::from_code(crate::errors::INVALID_FUNCTION_ARITY, "Only SPATIAL_DISTANCE takes a lower bound after the radius"));
    }
    if spatial_step::spatial_null(is_null(value), is_null(region), is_null(operation)) {
        return Ok(Value::Null);
    }
    let (Value::Binary(value), Value::Binary(region), Value::Utf8(operation)) = (value, region, operation) else {
        return Err(invalid("Spatial expressions require binary geometry and a text operation name"));
    };
    let (radius, after) = (bound(bounds.first())?, bound(bounds.get(1))?);
    if !spatial_step::ordered(after.zip(radius).map(|(after, radius)| after > radius)) {
        return Err(invalid("The exclusive lower bound exceeds the radius"));
    }
    let predicate = spatial_predicate(is_distance, operation, radius)?;
    evaluate_region(predicate, value, region, after, ctx)
}

fn spatial_predicate(distance: bool, operation: &str, radius: Option<f64>) -> Result<Predicate> {
    if distance {
        let center = spatial_step::reported_center(operation == "wgs84_geometry_m", operation == "wgs84_reported_center_m")
            .ok_or_else(|| invalid("Unknown WGS84 distance metric"))?;
        return Predicate::parse("nearest", radius, center);
    }
    if operation == "nearest" {
        return Err(invalid("Use SPATIAL_DISTANCE for nearest"));
    }
    Predicate::parse(operation, radius, false)
}

fn decode_region(predicate: Predicate, region: &[u8], work: &mut GeometryWork) -> Result<Option<Location>> {
    match spatial_step::region_mode(matches!(predicate, Predicate::All), region.len()) {
        spatial_step::Region::Invalid => Err(invalid("An unrestricted spatial read takes no region")),
        spatial_step::Region::Absent => Ok(None),
        spatial_step::Region::Decode => {
            let region = Location::decode(region, work)?;
            predicate.validate_region(&region)?;
            Ok(Some(region))
        }
    }
}

fn evaluate_region(
    predicate: Predicate, value: &[u8], region: &[u8], after: Option<f64>, ctx: &EvalContext<'_>,
) -> Result<Value> {
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let region = decode_region(predicate, region, &mut work)?;
    let value = Location::decode(value, &mut work)?;
    let Some(region) = region else { return Ok(Value::Bool(true)); };
    let outcome = predicate.evaluate(&value, &region.geometry, None, &mut work)?;
    Ok(match predicate {
        Predicate::Nearest { .. } => outcome
            .flatten()
            .filter(|distance| spatial_step::past_lower_bound(after.map(|bound| *distance > bound)))
            .map_or(Value::Null, Value::F64),
        _ => Value::Bool(outcome.is_some()),
    })
}

pub(super) fn eval_spatial_match(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_spatial_dispatch(false, args, ctx)
}

pub(super) fn eval_spatial_distance(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if spatial_step::distance_pair(args.len()) { return eval_st_distance(args, ctx); }
    eval_spatial_dispatch(true, args, ctx)
}

pub(super) fn eval_st_topology(args: &[Value], ctx: &EvalContext<'_>, pred: TopologyPredicate) -> Result<Value> {
    let [a, b] = args else { return Err(invalid("Spatial predicate expects 2 arguments")); };
    if spatial_step::pair_null(is_null(a), is_null(b)) { return Ok(Value::Null); }
    let (Value::Binary(ab), Value::Binary(bb)) = (a, b) else {
        return Err(invalid("Spatial predicate requires binary geometry"));
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let la = Location::decode(ab, &mut work)?;
    let lb = Location::decode(bb, &mut work)?;
    let res = predicates::topology(&la.geometry, &lb.geometry, pred, &mut work).map_err(geometry_error)?;
    Ok(Value::Bool(res))
}

pub(super) fn eval_st_contains(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_topology(args, ctx, TopologyPredicate::Contains)
}

pub(super) fn eval_st_intersects(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_topology(args, ctx, TopologyPredicate::Intersects)
}

pub(super) fn eval_st_within(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_topology(args, ctx, TopologyPredicate::Within)
}

pub(super) fn eval_st_distance(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(invalid("ST_DISTANCE expects 2 arguments")); };
    if spatial_step::pair_null(is_null(a), is_null(b)) { return Ok(Value::Null); }
    let (Value::Binary(ab), Value::Binary(bb)) = (a, b) else {
        return Err(invalid("ST_DISTANCE requires binary geometry"));
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let la = Location::decode(ab, &mut work)?;
    let lb = Location::decode(bb, &mut work)?;
    if la.geometry.is_empty() || lb.geometry.is_empty() { return Ok(Value::Null); }
    let d = predicates::distance(&la.geometry, &lb.geometry, &mut work).map_err(geometry_error)?;
    Ok(Value::F64(d))
}

pub(super) fn eval_st_dwithin(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b, radius] = args else { return Err(invalid("ST_DWITHIN expects 3 arguments")); };
    if spatial_step::spatial_null(is_null(a), is_null(b), is_null(radius)) { return Ok(Value::Null); }
    let (Value::Binary(value), Value::Binary(region)) = (a, b) else {
        return Err(invalid("ST_DWITHIN requires binary geometry"));
    };
    let predicate = Predicate::parse("within_distance", bound(Some(radius))?, false)?;
    evaluate_region(predicate, value, region, None, ctx)
}

pub(super) fn tagged(geometry: &Geometry) -> Result<Value> {
    Ok(Value::Binary(SpatialValue::Geometry(&geometry.wkb()).encode()?))
}

/// Decoder scratch dies here. Only the admitted coordinates remain live.
fn decode_geometry(bytes: &[u8], work: &mut GeometryWork) -> Result<Geometry> {
    let location = work.scoped(|work| Location::decode(bytes, work))?;
    work.allocate(location.geometry.retained_bytes()).map_err(geometry_error)?;
    Ok(location.geometry)
}

fn tagged_result(result: Geometry, work: &mut GeometryWork) -> Result<Value> {
    work.allocate(result.retained_bytes() + 2 * result.wkb_len() + 1).map_err(geometry_error)?;
    tagged(&result)
}

pub(super) fn eval_st_buffer(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [value, distance] = args else { return Err(invalid("ST_Buffer expects a geometry and metres")); };
    if spatial_step::pair_null(is_null(value), is_null(distance)) { return Ok(Value::Null); }
    let metres = number(distance).filter(|m| spatial_step::valid_bound(m.is_finite(), *m >= 0.0))
        .ok_or_else(|| invalid("ST_Buffer requires finite nonnegative metres"))?;
    eval_st_unary(std::slice::from_ref(value), ctx, |geometry, work| {
        let deviation = geometry.space.numerics.distance_absolute_m.get().max(metres * 0.001);
        let result = work.scoped(|work| rtdb_geometry::operations::buffer(geometry, metres, deviation, work))
            .map_err(geometry_error)?;
        tagged_result(result, work)
    })
}

pub(super) fn eval_st_boundary(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_unary(args, ctx, |geometry, work| {
        let result = operations::boundary(geometry, work).map_err(geometry_error)?;
        tagged_result(result, work)
    })
}

pub(super) fn eval_st_relate(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(invalid("ST_Relate expects 2 arguments")); };
    if spatial_step::pair_null(is_null(a), is_null(b)) { return Ok(Value::Null); }
    let (Value::Binary(ab), Value::Binary(bb)) = (a, b) else {
        return Err(invalid("ST_Relate requires binary geometry"));
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let la = Location::decode(ab, &mut work)?;
    let lb = Location::decode(bb, &mut work)?;
    let matrix = predicates::relate(&la.geometry, &lb.geometry, &mut work).map_err(geometry_error)?;
    Ok(Value::Utf8(matrix))
}

pub(super) fn eval_st_relate_pattern(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b, pattern] = args else { return Err(invalid("ST_Relate expects 3 arguments")); };
    if spatial_step::spatial_null(is_null(a), is_null(b), is_null(pattern)) { return Ok(Value::Null); }
    let (Value::Binary(ab), Value::Binary(bb), Value::Utf8(pattern)) = (a, b, pattern) else {
        return Err(invalid("ST_Relate requires binary geometries and a text pattern"));
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let la = Location::decode(ab, &mut work)?;
    let lb = Location::decode(bb, &mut work)?;
    let matched = predicates::relate_pattern(&la.geometry, &lb.geometry, pattern, &mut work).map_err(geometry_error)?;
    Ok(Value::Bool(matched))
}

pub(super) fn eval_st_azimuth(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(invalid("ST_Azimuth expects 2 arguments")); };
    if spatial_step::pair_null(is_null(a), is_null(b)) { return Ok(Value::Null); }
    let (Value::Binary(ab), Value::Binary(bb)) = (a, b) else {
        return Err(invalid("ST_Azimuth requires binary geometry"));
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let la = Location::decode(ab, &mut work)?;
    let lb = Location::decode(bb, &mut work)?;
    if la.geometry.kind != Kind::Point || lb.geometry.kind != Kind::Point {
        return Err(invalid("ST_Azimuth requires Point operands"));
    }
    match (&la.geometry.coords, &lb.geometry.coords) {
        (Coords::Point(from), Coords::Point(to)) => Ok(Value::F64(construction::initial_bearing(*from, *to))),
        (Coords::Empty, _) | (_, Coords::Empty) => Ok(Value::Null),
        _ => Err(invalid("ST_Azimuth requires Point operands")),
    }
}

pub(super) fn eval_st_project(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [point, distance, azimuth] = args else {
        return Err(invalid("ST_Project expects a point, distance in metres and azimuth in degrees"));
    };
    if spatial_step::spatial_null(is_null(point), is_null(distance), is_null(azimuth)) {
        return Ok(Value::Null);
    }
    let Value::Binary(bytes) = point else {
        return Err(invalid("ST_Project requires binary geometry"));
    };
    let distance_m = number(distance).ok_or_else(|| invalid("ST_Project requires a numeric distance"))?;
    let azimuth_deg = number(azimuth).ok_or_else(|| invalid("ST_Project requires a numeric azimuth"))?;
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let geometry = decode_geometry(bytes, &mut work)?;
    let result = construction::destination(geometry, azimuth_deg, distance_m, &mut work).map_err(geometry_error)?;
    tagged_result(result, &mut work)
}

pub(super) fn eval_st_point_on_surface(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_unary(args, ctx, |geometry, work| {
        let result = operations::point_on_surface(geometry, work).map_err(geometry_error)?;
        tagged_result(result, work)
    })
}

pub(super) fn eval_st_convex_hull(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_unary(args, ctx, |geometry, work| {
        let result = operations::convex_hull(geometry, work).map_err(geometry_error)?;
        tagged_result(result, work)
    })
}

pub(super) fn eval_st_line_interpolate_point(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [line, fraction] = args else {
        return Err(invalid("ST_LineInterpolatePoint expects a LineString and a fraction"));
    };
    if spatial_step::pair_null(is_null(line), is_null(fraction)) { return Ok(Value::Null); }
    let fraction = number(fraction).ok_or_else(|| invalid("ST_LineInterpolatePoint requires a numeric fraction"))?;
    eval_st_unary(std::slice::from_ref(line), ctx, |geometry, work| {
        let result = operations::line_interpolate_point(geometry, fraction, work).map_err(geometry_error)?;
        tagged_result(result, work)
    })
}

pub(super) fn eval_st_line_locate_point(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [line, point] = args else {
        return Err(invalid("ST_LineLocatePoint expects a LineString and a Point"));
    };
    if spatial_step::pair_null(is_null(line), is_null(point)) { return Ok(Value::Null); }
    let (Value::Binary(lb), Value::Binary(pb)) = (line, point) else {
        return Err(invalid("ST_LineLocatePoint requires binary geometry"));
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let line = decode_geometry(lb, &mut work)?;
    let point = decode_geometry(pb, &mut work)?;
    let located = operations::line_locate_point(&line, &point, &mut work).map_err(geometry_error)?;
    Ok(located.map_or(Value::Null, Value::F64))
}

fn append_makeline_points(points: &mut Vec<Pos>, geometry: &Geometry, work: &mut GeometryWork) -> Result<()> {
    if !matches!(geometry.kind, Kind::Point | Kind::MultiPoint | Kind::LineString) {
        return Err(invalid("ST_MakeLine requires Point, MultiPoint, or LineString inputs"));
    }
    work.charge(geometry.position_count().saturating_add(1)).map_err(geometry_error)?;
    if geometry.is_empty() { return Ok(()); }
    match &geometry.coords {
        Coords::Empty => Ok(()),
        Coords::Point(p) => push_vertex(points, *p, work),
        Coords::MultiPoint(ps) => ps.iter().flatten().try_for_each(|p| push_vertex(points, *p, work)),
        Coords::Points(ps) => ps.iter().try_for_each(|p| push_vertex(points, *p, work)),
        _ => Err(invalid("ST_MakeLine requires Point, MultiPoint, or LineString inputs")),
    }
}

/// Appends a vertex unless the line already ends there.
fn push_vertex(points: &mut Vec<Pos>, point: Pos, work: &mut GeometryWork) -> Result<()> {
    if points.last().is_some_and(|last| predicates::same_place(*last, point)) { return Ok(()); }
    if points.len() >= LARGE.ring_coordinates {
        return Err(geometry_error(GeometryRefusal {
            code: GeometryRefusalCode::SpatialWorkLimit,
            message: "Invalid geometry: ST_MakeLine exceeds maximum LineString positions".into(),
            bound: Some(GeometryBound { kind: TierBound::Array, limit: LARGE.ring_coordinates as u64 }),
        }));
    }
    if let Some(more) = spatial_step::member_step(points.len(), points.capacity()) {
        work.allocate(more * size_of::<Pos>()).map_err(geometry_error)?;
        points.reserve_exact(more);
    }
    points.push(point);
    Ok(())
}

fn finish_collect(members: Vec<Geometry>, space: GeometrySpace, work: &mut GeometryWork) -> Result<Geometry> {
    let collection = Geometry::new(Kind::GeometryCollection, Coords::Collection(members), space);
    work.allocate(collection.wkb_len()).map_err(geometry_error)?;
    wkb::decode_with_work(&collection.wkb(), &collection.space, &LARGE, work).map_err(geometry_error)
}

/// A single point or polygon is its own union. Any other single value dissolves against nothing.
fn finish_union(union: UnionState<Geometry>, space: GeometrySpace, work: &mut GeometryWork) -> Result<Geometry> {
    match union {
        UnionState::Empty => Ok(Geometry::new(Kind::GeometryCollection, Coords::Empty, space)),
        UnionState::Single(geometry) if !matches!(geometry.kind, Kind::Point | Kind::Polygon) => {
            let empty = Geometry::new(Kind::GeometryCollection, Coords::Empty, space);
            work.scoped(|work| {
                operations::overlay(&geometry, &empty, Overlay::Union, work).map_err(geometry_error)
            })
        }
        UnionState::Single(geometry) | UnionState::Dissolved(geometry) => Ok(geometry),
    }
}

fn finish_makeline(points: Vec<Pos>, space: GeometrySpace, work: &mut GeometryWork) -> Result<Geometry> {
    if points.len() < 2 {
        return Ok(Geometry::new(Kind::LineString, Coords::Empty, space));
    }
    let line = Geometry::new(Kind::LineString, Coords::Points(points), space);
    work.allocate(line.wkb_len()).map_err(geometry_error)?;
    wkb::decode_with_work(&line.wkb(), &line.space, &LARGE, work).map_err(geometry_error)
}

pub(super) fn eval_st_makeline(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(invalid("ST_MakeLine expects 2 arguments")); };
    if spatial_step::pair_null(is_null(a), is_null(b)) { return Ok(Value::Null); }
    let (Value::Binary(ab), Value::Binary(bb)) = (a, b) else {
        return Err(invalid("ST_MakeLine requires binary geometry"));
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let result = work.scoped(|work| {
        let a = decode_geometry(ab, work)?;
        let b = decode_geometry(bb, work)?;
        let mut points = Vec::new();
        append_makeline_points(&mut points, &a, work)?;
        append_makeline_points(&mut points, &b, work)?;
        finish_makeline(points, GeometrySpace::wgs84_xy(), work)
    })?;
    tagged_result(result, &mut work)
}

pub(super) fn eval_st_overlay(args: &[Value], ctx: &EvalContext<'_>, operation: Overlay) -> Result<Value> {
    let [a, b] = args else { return Err(invalid("Spatial overlay expects two geometries")); };
    if spatial_step::pair_null(is_null(a), is_null(b)) { return Ok(Value::Null); }
    let (Value::Binary(a), Value::Binary(b)) = (a, b) else { return Err(invalid("Spatial overlay requires binary geometry")); };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let result = work.scoped(|work| {
        let a = decode_geometry(a, work)?;
        let b = decode_geometry(b, work)?;
        rtdb_geometry::operations::overlay(&a, &b, operation, work).map_err(geometry_error)
    })?;
    tagged_result(result, &mut work)
}

/// Wrap interpolated vertices and give the seam a single representative.
fn longitude(x: f64) -> f64 {
    if x >= 180.0 { x - 360.0 } else { x }
}

fn eastward_span(west: f64, east: f64) -> f64 {
    if east < west { (180.0 - west) + (east + 180.0) } else { east - west }
}

const LATITUDE_PADDING: f64 = 1e-12;

/// At the midpoint of a great elliptic edge, tan(latitude) is multiplied by
/// sec(half the longitude span). Move inward-bowing sides toward the equator
/// enough that even the summit stays outside the box.
fn envelope_side(west: f64, east: f64, latitude: f64, south: bool) -> Vec<Pos> {
    if latitude.abs() == 90.0 { return vec![[west, latitude]]; }
    let span = eastward_span(west, east);
    let inward = if south { latitude > 0.0 } else { latitude < 0.0 };
    let subdivisions = |limit: f64| (span / limit).ceil().max(1.0) as usize;
    let y = if inward {
        let step = span / subdivisions(5.0) as f64;
        let angle = latitude.to_radians();
        let tangent = libm::atan2(libm::sin(angle) * libm::cos((step / 2.0).to_radians()), libm::cos(angle));
        (tangent.to_degrees().abs() - LATITUDE_PADDING).max(0.0).copysign(latitude)
    } else { latitude };
    let (steps, y) = if y == 0.0 { (subdivisions(90.0), 0.0) } else { (subdivisions(5.0), y) };
    let step = span / steps as f64;
    let mut side = Vec::with_capacity(steps + 1);
    side.push([west, y]);
    side.extend((1..steps).map(|k| [longitude(west + k as f64 * step), y]));
    side.push([east, y]);
    if !south { side.reverse(); }
    side
}

fn full_band(south: f64, north: f64) -> (Kind, Coords) {
    // A band has no meridian seam. Its boundary consists of two closed
    // parallels, one for a cap, or two complementary hemispheres for Earth.
    let boundary = |latitude, lower| {
        let mut ring = envelope_side(-180., 180., latitude, lower);
        // WKB requires coordinate equality at closure, even at the seam.
        for point in &mut ring { point[0] = longitude(point[0]); }
        ring
    };
    if south == -90.0 && north == 90.0 {
        let hemispheres = [true, false].map(|lower| Geometry::new(
            Kind::Polygon, Coords::Lines(vec![boundary(0., lower)]), GeometrySpace::wgs84_xy(),
        ));
        return (Kind::GeometryCollection, Coords::Collection(hemispheres.into()));
    }
    let mut rings = Vec::new();
    if south > -90.0 { rings.push(boundary(south, true)); }
    if north < 90.0 { rings.push(boundary(north, false)); }
    (Kind::Polygon, Coords::Lines(rings))
}

fn envelope_area([west, south, east, north]: [f64; 4]) -> (Kind, Coords) {
    if west == -180.0 && east == 180.0 {
        return full_band(south, north);
    }
    let mut ring = envelope_side(west, east, south, true);
    let both_poles = south == -90.0 && north == 90.0;
    if both_poles { ring.push([east, 0.0]); }
    ring.extend(envelope_side(west, east, north, false));
    if both_poles { ring.push([west, 0.0]); }
    if let Some(&first) = ring.first() { ring.push(first); }
    (Kind::Polygon, Coords::Lines(vec![ring]))
}

fn polygon_poles(rings: &[Vec<Pos>], work: &mut GeometryWork) -> Result<(bool, bool)> {
    if rings.is_empty() { return Ok((false, false)); }
    // Geographic rings put polygon material on their left. A pole must
    // be inside the shell and on the material side of every hole.
    let (mut n, mut s) = (true, true);
    for positions in rings.iter() {
        (n, s) = work.scoped(|work| {
            let ring = arcs::Ring::new(positions, work)?;
            Ok::<_, rtdb_geometry::GeometryRefusal>((
                n && ring.locate([0., 90.], work)? == rtdb_geometry::Rel::Inside,
                s && ring.locate([0., -90.], work)? == rtdb_geometry::Rel::Inside,
            ))
        }).map_err(geometry_error)?;
        if !n && !s { break; }
    }
    Ok((n, s))
}

fn include_poles(
    polygons: &[&Vec<Vec<Pos>>], south: &mut f64, north: &mut f64, work: &mut GeometryWork,
) -> Result<bool> {
    let mut full_turn = false;
    for rings in polygons {
        let (n, s) = polygon_poles(rings, work)?;
        if n {
            *north = 90.0;
            full_turn = true;
        }
        if s {
            *south = -90.0;
            full_turn = true;
        }
    }
    Ok(full_turn)
}

fn extend_arcs(
    path: &[Pos], spans: &mut Vec<(f64, f64)>, south: &mut f64, north: &mut f64,
    full_turn: bool, work: &mut GeometryWork,
) -> Result<()> {
    work.charge(path.len()).map_err(geometry_error)?;
    for [a, b] in path.array_windows::<2>() {
        if spatial_step::bounded_arc(a[1].abs() < 90.0, b[1].abs() < 90.0) {
            let [lo, bottom, hi, top] = arcs::covering_arc_bounds(*a, *b);
            *south = (*south).min(bottom);
            *north = (*north).max(top);
            if full_turn { continue; }
            if spatial_step::polar_arc_step(bottom == -90.0, top == 90.0) {
                spans.push((lo, hi));
            } else {
                // covering_arc_bounds unwraps its eastern endpoint. Recover the original
                // ordinate from the edge before splitting it at the seam.
                let west = longitude(lo);
                let east = longitude(if lo == a[0] { b[0] } else { a[0] });
                let (first, second) = spatial_step::arc_spans(east < west, west, east, -180.0, 180.0);
                spans.push(first);
                spans.extend(second);
            }
        }
    }
    Ok(())
}

/// Take the complement of the widest gap. Only widths use arithmetic:
/// both ends of the result come directly from the ordered spans.
fn longitude_cover(mut spans: Vec<(f64, f64)>, full_turn: bool, pole_x: f64) -> (f64, f64) {
    if full_turn { return (-180., 180.); }
    spans.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    let Some((&(first, mut end), rest)) = spans.split_first() else { return (pole_x, pole_x); };
    let mut widest = 0.0;
    let mut cover = (-180., 180.);
    for &(start, stop) in rest {
        if start - end > widest {
            widest = start - end;
            cover = (start, end);
        }
        end = end.max(stop);
    }
    if (180.0 - end) + (first + 180.0) > widest { (first, end) } else { cover }
}

/// A group needs the union of the occupied longitude intervals until the
/// widest gap is known. A level, non-equatorial line also needs its vertices.
struct ExtentState {
    south: f64,
    north: f64,
    pole_x: f64,
    seam: f64,
    full_turn: bool,
    collect_samples: bool,
    samples_overflowed: bool,
    samples_compact_at: usize,
    spans: Vec<(f64, f64)>,
    spans_bytes: usize,
    samples: Vec<f64>,
    samples_bytes: usize,
}

/// Compact at capacity and leave room for another batch. In particular,
/// repeated or overlapping inputs do not grow the retained allocation.
fn reserve_batch<T>(
    values: &mut Vec<T>, charged_bytes: &mut usize, count: usize, work: &mut GeometryWork,
    compact: impl FnOnce(&mut Vec<T>),
) -> Result<()> {
    use spatial_step::Batch;
    let capacity = values.capacity();
    if spatial_step::batch_fits(values.len(), count, capacity) {
        return Ok(());
    }
    work.charge(values.len()).map_err(geometry_error)?;
    compact(values);
    let target = match spatial_step::compacted_batch(values.len(), count, capacity) {
        Batch::Overflow => return Err(invalid("Spatial extent batch size overflow")),
        Batch::Reuse => return Ok(()),
        Batch::Reserve(target) => target,
    };
    let (target_bytes, delta) = spatial_step::batch_charge(target, size_of::<T>(), *charged_bytes)
        .ok_or_else(|| invalid("Spatial extent allocation overflow"))?;
    if delta > 0 {
        work.allocate(delta).map_err(geometry_error)?;
        *charged_bytes = target_bytes;
    }
    values.reserve_exact(target.saturating_sub(values.len()));
    Ok(())
}

fn merge_spans(spans: &mut Vec<(f64, f64)>) {
    spans.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    spans.dedup_by(|next, prior| {
        if next.0 > prior.1 { return false; }
        prior.1 = prior.1.max(next.1);
        true
    });
}

impl ExtentState {
    fn new(collect_samples: bool) -> Self {
        Self {
            south: 90., north: -90., pole_x: 0., seam: 180., full_turn: false, collect_samples,
            samples_overflowed: false, samples_compact_at: LARGE.coordinates + 1,
            spans: Vec::new(), spans_bytes: 0, samples: Vec::new(), samples_bytes: 0,
        }
    }

    fn record_vertex(&mut self, [x, y]: Pos) {
        use spatial_step::Vertex;
        self.south = self.south.min(y);
        self.north = self.north.max(y);
        match spatial_step::vertex_step(y.abs() == 90.0, self.full_turn, x == -180.0) {
            Vertex::Pole => self.pole_x = longitude(x),
            Vertex::Covered => {}
            Vertex::Span(seam) => {
                if seam { self.seam = x; }
                let x = longitude(x);
                self.spans.push((x, x));
            }
        }
    }

    fn extend(&mut self, geometry: &Geometry, work: &mut GeometryWork) -> Result<()> {
        let count = geometry.position_count();
        if count == 0 { return Ok(()); }
        work.charge(count).map_err(geometry_error)?;
        let polygons = geometry.polygons();
        self.full_turn |= include_poles(&polygons, &mut self.south, &mut self.north, work)?;
        let paths = geometry.lines().into_iter().chain(polygons.into_iter().flatten());
        let edges: usize = paths.clone().map(|path| path.len().saturating_sub(1)).sum();
        if !self.full_turn {
            let batch = spatial_step::span_batch(count, edges);
            reserve_batch(&mut self.spans, &mut self.spans_bytes, batch, work, merge_spans)?;
        }
        geometry.for_each(|&point| self.record_vertex(point));
        for path in paths {
            extend_arcs(path, &mut self.spans, &mut self.south, &mut self.north, self.full_turn, work)?;
        }
        if self.full_turn {
            work.release(std::mem::take(&mut self.spans_bytes));
            self.spans = Vec::new();
        }
        if self.collect_samples {
            self.update_samples(geometry, count, work)?;
        }
        Ok(())
    }

    fn update_samples(&mut self, geometry: &Geometry, count: usize, work: &mut GeometryWork) -> Result<()> {
        if self.samples_overflowed {
            return Ok(());
        }
        let level = arcs::direction([0., self.south]);
        if spatial_step::keep_samples(level == arcs::direction([0., self.north]), level == arcs::direction([0., 0.])) {
            reserve_batch(&mut self.samples, &mut self.samples_bytes, count, work, |xs| {
                xs.sort_unstable_by(f64::total_cmp);
                xs.dedup();
            })?;
            geometry.for_each(|&[x, _]| self.samples.push(x));
            if self.samples.len() >= self.samples_compact_at {
                work.charge(self.samples.len()).map_err(geometry_error)?;
                self.samples.sort_unstable_by(f64::total_cmp);
                self.samples.dedup();
                if self.samples.len() > LARGE.coordinates {
                    work.release(std::mem::take(&mut self.samples_bytes));
                    self.samples = Vec::new();
                    self.samples_overflowed = true;
                } else {
                    self.samples_compact_at = LARGE.coordinates.saturating_add(4096);
                }
            }
        } else {
            work.release(std::mem::take(&mut self.samples_bytes));
            self.samples = Vec::new();
        }
        Ok(())
    }

    fn bounds(&mut self, work: &mut GeometryWork) -> Option<[f64; 4]> {
        if self.south > self.north { return None; }
        let spans = std::mem::take(&mut self.spans);
        let bytes = std::mem::take(&mut self.spans_bytes);
        let (west, east) = longitude_cover(spans, self.full_turn, self.pole_x);
        work.release(bytes);
        // Keep a lone +180 sample as written. When both spellings occur
        // prefer -180, except for the two distinct ends of a full turn.
        let original = |x| spatial_step::seam_endpoint(x == -180.0, east == 180.0, x, self.seam);
        Some([original(west), self.south, original(east), self.north])
    }
}

fn envelope_bounds(geometry: &Geometry, work: &mut GeometryWork) -> Result<Option<[f64; 4]>> {
    let mut state = ExtentState::new(false);
    state.extend(geometry, work)?;
    Ok(state.bounds(work))
}

fn band_parallel(ring: &[Pos], eastward: bool) -> Option<f64> {
    let &[_, y] = ring.first()?;
    if y.abs() >= 90.0 { return None; }
    let steps = spatial_step::band_length_step(y == 0.0, ring.len())?;
    ring.iter().enumerate().all(|(i, p)| {
        let k = if eastward { i } else { steps - i };
        *p == [longitude(-180.0 + 360.0 * k as f64 / steps as f64), y]
    }).then_some(y)
}

/// The sides of a completed band or polar cap already include the outward bow
/// of each edge. Rebuilding them from arc extrema would add that bow on every call.
fn is_envelope_band(geometry: &Geometry) -> bool {
    if geometry.kind != Kind::Polygon { return false; }
    let Coords::Lines(rings) = &geometry.coords else { return false; };
    match rings.as_slice() {
        [ring] => band_parallel(ring, true).is_some() || band_parallel(ring, false).is_some(),
        [lower, upper] => matches!((band_parallel(lower, true), band_parallel(upper, false)), (Some(south), Some(north)) if south < north),
        _ => false,
    }
}

fn parallel_samples(
    samples: &[f64], west: f64, east: f64, latitude: f64, work: &mut GeometryWork,
) -> Result<Vec<Pos>> {
    // A non-equatorial arc misses intermediate samples on the parallel.
    let count = samples.len() + 2;
    work.allocate(count * (size_of::<f64>() + 2 * size_of::<Pos>())).map_err(geometry_error)?;
    let mut xs = Vec::with_capacity(count);
    xs.extend([west, east]);
    xs.extend_from_slice(samples);
    if spatial_step::merge_seam_step(xs.contains(&-180.0), xs.contains(&180.0), (west, east) == (-180., 180.)) {
        xs.retain(|&x| x != 180.0);
    }
    xs.sort_unstable_by(|a, b| (*a < west).cmp(&(*b < west)).then_with(|| a.total_cmp(b)));
    xs.dedup();
    let mut line = Vec::with_capacity(xs.len() + 2);
    for &[a, b] in xs.array_windows::<2>() {
        line.push([a, latitude]);
        let span = eastward_span(a, b);
        if span >= 180.0 { line.push([longitude(a + span / 2.0), latitude]); }
    }
    line.push([east, latitude]);
    Ok(line)
}

fn envelope_parallel(
    samples: &[f64], samples_overflowed: bool, west: f64, east: f64, latitude: f64, work: &mut GeometryWork,
) -> Result<(Kind, Coords)> {
    if arcs::direction([west, latitude]) == arcs::direction([west, 0.0]) {
        return Ok((Kind::LineString, Coords::Points(envelope_side(west, east, 0.0, true))));
    }
    if samples_overflowed {
        let south = (latitude - LATITUDE_PADDING).max(-90.0);
        let north = (latitude + LATITUDE_PADDING).min(90.0);
        return Ok(envelope_area([west, south, east, north]));
    }
    let line = parallel_samples(samples, west, east, latitude, work)?;
    if line.len() <= LARGE.ring_coordinates {
        return Ok((Kind::LineString, Coords::Points(line)));
    }
    // Split by edges so the last point of each part starts the next.
    let stride = LARGE.ring_coordinates - 1;
    let parts = (line.len() - 1).div_ceil(stride);
    if !spatial_step::split_fits_step(line.len(), parts, LARGE.coordinates) {
        // A connected line would exceed the aggregate position bound.
        // Use the same outward allowance as the bowed sides of an area.
        let south = (latitude - LATITUDE_PADDING).max(-90.0);
        let north = (latitude + LATITUDE_PADDING).min(90.0);
        return Ok(envelope_area([west, south, east, north]));
    }
    let parts = (0..line.len() - 1).step_by(stride)
        .map(|start| line.iter().skip(start).take(LARGE.ring_coordinates).copied().collect())
        .collect();
    Ok((Kind::MultiLineString, Coords::Lines(parts)))
}

pub(super) fn envelope(geometry: &Geometry, work: &mut GeometryWork) -> Result<Geometry> {
    if is_envelope_band(geometry) { return Ok(geometry.clone()); }
    let mut state = ExtentState::new(true);
    state.extend(geometry, work)?;
    finish_extent(state, geometry.space.clone(), work)
}

fn finish_extent_bounds(
    bounds: Option<[f64; 4]>, samples: &[f64], samples_overflowed: bool, work: &mut GeometryWork,
) -> Result<(Kind, Coords)> {
    Ok(match bounds {
        None => (Kind::Polygon, Coords::Empty),
        Some([west, south, east, north]) => {
            let lo = [west, south];
            let hi = [west, north];
            // Compare longitudes away from the poles, and keep a complete
            // turn distinct from the single meridian at its seam.
            use super::spatial_step::Envelope;
            let aligned = arcs::direction([west, 0.0]) == arcs::direction([longitude(east), 0.0]);
            let level = arcs::direction(lo) == arcs::direction(hi);
            match spatial_step::envelope_step(eastward_span(west, east) < 180.0, aligned, level) {
                Envelope::Point => (Kind::Point, Coords::Point(lo)),
                Envelope::Meridian => {
                    let line = if north - south >= 180.0 { vec![lo, [west, 0.0], hi] } else { vec![lo, hi] };
                    (Kind::LineString, Coords::Points(line))
                }
                Envelope::Parallel => work.scoped(|work| envelope_parallel(samples, samples_overflowed, west, east, south, work))?,
                Envelope::Area => envelope_area([west, south, east, north]),
            }
        }
    })
}

fn finish_extent(mut state: ExtentState, space: GeometrySpace, work: &mut GeometryWork) -> Result<Geometry> {
    let bounds = state.bounds(work);
    let (kind, coords) = finish_extent_bounds(bounds, &state.samples, state.samples_overflowed, work)?;
    work.release(std::mem::take(&mut state.samples_bytes));
    drop(state);
    let result = Geometry::new(kind, coords, space);
    work.allocate(result.retained_bytes()).map_err(geometry_error)?;
    wkb::decode_with_work(&result.wkb(), &result.space, &LARGE, work).map_err(geometry_error)
}

/// Streaming SQL `ST_Extent` state backed by `rtdb_geometry::extent::State`
/// for geographic span accumulation, ring-pole detection, band preservation
/// and periodic compaction, alongside parallel sample tracking for SQL envelope parity.
struct StreamingExtent {
    inner: Option<extent::State>,
    south: f64,
    north: f64,
    samples_overflowed: bool,
    samples_compact_at: usize,
    samples: Vec<f64>,
    samples_bytes: usize,
}

impl StreamingExtent {
    fn new() -> Self {
        Self {
            inner: None,
            south: 90.0,
            north: -90.0,
            samples_overflowed: false,
            samples_compact_at: LARGE.coordinates + 1,
            samples: Vec::new(),
            samples_bytes: 0,
        }
    }

    fn add_extent(&mut self, band: &mut Option<Geometry>, geometry: Geometry, work: &mut GeometryWork) -> Result<()> {
        let duplicate = band.as_ref().map(|first| first == &geometry);
        let pristine = self.inner.as_ref().is_none_or(extent::State::is_empty);
        match band_step(duplicate, pristine, || is_envelope_band(&geometry)) {
            Band::Hold => *band = Some(geometry),
            Band::Repeat => work.release(geometry.retained_bytes()),
            Band::Fold => {
                if let Some(first) = band.take() {
                    self.extend(&first, work)?;
                    work.release(first.retained_bytes());
                }
                self.extend(&geometry, work)?;
                work.release(geometry.retained_bytes());
            }
        }
        Ok(())
    }

    fn extend(&mut self, geometry: &Geometry, work: &mut GeometryWork) -> Result<()> {
        let count = geometry.position_count();
        if count == 0 { return Ok(()); }
        let state = match &mut self.inner {
            Some(state) => state,
            None => self.inner.insert(extent::State::new(GeometrySpace::wgs84_xy()).map_err(geometry_error)?),
        };
        state.add(geometry, work).map_err(geometry_error)?;
        geometry.for_each(|&[_, y]| {
            self.south = self.south.min(y);
            self.north = self.north.max(y);
        });
        self.update_samples(geometry, count, work)
    }

    fn update_samples(&mut self, geometry: &Geometry, count: usize, work: &mut GeometryWork) -> Result<()> {
        if self.samples_overflowed { return Ok(()); }
        let level = arcs::direction([0., self.south]);
        if spatial_step::keep_samples(level == arcs::direction([0., self.north]), level == arcs::direction([0., 0.])) {
            reserve_batch(&mut self.samples, &mut self.samples_bytes, count, work, |xs| {
                xs.sort_unstable_by(f64::total_cmp);
                xs.dedup();
            })?;
            geometry.for_each(|&[x, _]| self.samples.push(x));
            if self.samples.len() >= self.samples_compact_at {
                work.charge(self.samples.len()).map_err(geometry_error)?;
                self.samples.sort_unstable_by(f64::total_cmp);
                self.samples.dedup();
                if self.samples.len() > LARGE.coordinates {
                    work.release(std::mem::take(&mut self.samples_bytes));
                    self.samples = Vec::new();
                    self.samples_overflowed = true;
                } else {
                    self.samples_compact_at = LARGE.coordinates.saturating_add(4096);
                }
            }
        } else {
            work.release(std::mem::take(&mut self.samples_bytes));
            self.samples = Vec::new();
        }
        Ok(())
    }

    fn finish_streaming(mut self, space: GeometrySpace, work: &mut GeometryWork) -> Result<Geometry> {
        let bounds = self.inner.as_ref()
            .map(|state| state.bounds(work).map_err(geometry_error))
            .transpose()?
            .flatten()
            .map(|[west, south, east, north]| [west, south, extent::wrapped_east(east), north]);
        let (kind, coords) = finish_extent_bounds(bounds, &self.samples, self.samples_overflowed, work)?;
        work.release(std::mem::take(&mut self.samples_bytes));
        drop(self);
        let result = Geometry::new(kind, coords, space);
        work.allocate(result.retained_bytes()).map_err(geometry_error)?;
        wkb::decode_with_work(&result.wkb(), &result.space, &LARGE, work).map_err(geometry_error)
    }
}

impl Reduction<StreamingExtent, Geometry, Pos> {
    fn add_member(&mut self, geometry: Geometry, work: &mut GeometryWork) -> Result<()> {
        match self {
            Self::Extent { state, band } => state.add_extent(band, geometry, work)?,
            Self::Collect(members) => {
                if let Some(more) = spatial_step::member_step(members.len(), members.capacity()) {
                    work.allocate(more * size_of::<Geometry>()).map_err(geometry_error)?;
                    members.reserve_exact(more);
                }
                members.push(geometry);
            }
            Self::Union(acc) => {
                *acc = match std::mem::replace(acc, UnionState::Empty) {
                    UnionState::Empty => UnionState::Single(geometry),
                    UnionState::Single(current) | UnionState::Dissolved(current) => {
                        let merged = work.scoped(|work| {
                            operations::overlay(&current, &geometry, Overlay::Union, work)
                                .map_err(geometry_error)
                        })?;
                        let current_bytes = current.retained_bytes();
                        let bytes = geometry.retained_bytes();
                        drop(current);
                        drop(geometry);
                        work.release(current_bytes);
                        work.release(bytes);
                        work.allocate(merged.retained_bytes()).map_err(geometry_error)?;
                        UnionState::Dissolved(merged)
                    }
                };
            }
            Self::MakeLine(points) => {
                append_makeline_points(points, &geometry, work)?;
                let bytes = geometry.retained_bytes();
                drop(geometry);
                work.release(bytes);
            }
        }
        Ok(())
    }

    fn finish(self, work: &mut GeometryWork) -> Result<Geometry> {
        let space = GeometrySpace::wgs84_xy();
        match self {
            Self::Extent { band: Some(band), .. } => Ok(band),
            Self::Extent { state, band: None } => state.finish_streaming(space, work),
            Self::Collect(members) => finish_collect(members, space, work),
            Self::Union(union) => finish_union(union, space, work),
            Self::MakeLine(points) => finish_makeline(points, space, work),
        }
    }
}

impl SpatialAggregate {
    /// Reduce one group's selected inputs under one scratch lease. The caller
    /// retains the input pages and funds the result after this call.
    pub fn reduce<T: AsRef<Value>>(
        self, rows: impl ExactSizeIterator<Item = Result<T>>, budget: &Arc<MemoryBudget>,
    ) -> Result<Value> {
        if rows.len() == 0 { return Ok(Value::Null); }
        let _lease = budget.reserve(WORK_BYTES)?;
        let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
        let result = work.scoped(|work| -> Result<Option<Geometry>> {
            let mut group: Option<Reduction<StreamingExtent, Geometry, Pos>> = None;
            for row in rows {
                let row = row?;
                if is_null(row.as_ref()) { continue; }
                let Value::Binary(bytes) = row.as_ref() else { return Err(invalid("Expected binary geometry")); };
                let geometry = decode_geometry(bytes, work)?;
                let reduction = group.get_or_insert_with(|| self.reduction(StreamingExtent::new));
                if self.release_empty(|| geometry.is_empty()) {
                    work.release(geometry.retained_bytes());
                    continue;
                }
                reduction.add_member(geometry, work)?;
            }
            group.map(|reduction| reduction.finish(work)).transpose()
        })?;
        result.map_or(Ok(Value::Null), |geometry| tagged_result(geometry, &mut work))
    }
}

pub(super) fn eval_st_unary(
    args: &[Value], ctx: &EvalContext<'_>, apply: impl FnOnce(&Geometry, &mut GeometryWork) -> Result<Value>,
) -> Result<Value> {
    let [value] = args else { return Err(invalid("Expected one geometry")); };
    if is_null(value) { return Ok(Value::Null); }
    let Value::Binary(bytes) = value else { return Err(invalid("Expected binary geometry")); };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let geometry = decode_geometry(bytes, &mut work)?;
    apply(&geometry, &mut work)
}

pub(super) fn eval_st_measure(args: &[Value], ctx: &EvalContext<'_>, measurement: Measurement) -> Result<Value> {
    eval_st_unary(args, ctx, |geometry, work| {
        if geometry.is_empty() { return Ok(Value::Null); }
        measure(geometry, measurement, work).map(Value::F64).map_err(geometry_error)
    })
}

pub(super) fn eval_st_geomfromwkb(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [value] = args else { return Err(invalid("ST_GEOMFROMWKB expects one argument")); };
    if is_null(value) { return Ok(Value::Null); }
    let Value::Binary(bytes) = value else { return Err(invalid("Expected ISO WKB")); };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let geometry = wkb::decode_with_work(bytes, &GeometrySpace::wgs84_xy(), &LARGE, &mut work).map_err(geometry_error)?;
    tagged(&geometry)
}

/// Row-local constructors shared by scalar execution and fixed index probes.
pub enum GeometryInput<'a> {
    Wkt(&'a str),
    GeoJson(&'a str),
    Point(Pos),
    Envelope([f64; 4]),
}

impl GeometryInput<'_> {
    pub fn encode(self, work: &mut GeometryWork) -> Result<Vec<u8>> {
        let space = GeometrySpace::wgs84_xy();
        work.charge(1).map_err(geometry_error)?;
        let geometry = match self {
            Self::Wkt(text) => wkt::decode_with_work(text, &space, &LARGE, work).map_err(geometry_error)?,
            Self::GeoJson(text) => Geometry::from_geojson_with_work(text, &space, &LARGE, work).map_err(geometry_error)?,
            Self::Point([x, y]) => {
                check_position(x, y)?;
                let point = [x, y].map(|v| if v == 0.0 { 0.0 } else { v });
                Geometry::new(Kind::Point, Coords::Point(point), space)
            }
            Self::Envelope(bounds @ [west, south, east, north]) => {
                check_position(west, south)?;
                check_position(east, north)?;
                if south >= north || eastward_span(west, east) == 0.0 {
                    return Err(invalid("ST_MakeEnvelope requires positive width and height"));
                }
                let (kind, coords) = envelope_area(bounds);
                let candidate = Geometry::new(kind, coords, space);
                work.allocate(candidate.retained_bytes()).map_err(geometry_error)?;
                wkb::decode_with_work(&candidate.wkb(), &candidate.space, &LARGE, work).map_err(geometry_error)?
            }
        };
        work.allocate(2 * geometry.wkb_len() + 1).map_err(geometry_error)?;
        SpatialValue::Geometry(&geometry.wkb()).encode()
    }
}

fn check_position(x: f64, y: f64) -> Result<()> {
    if !(-180.0..=180.0).contains(&x) || !(-90.0..=90.0).contains(&y) {
        return Err(invalid("Expected WGS84 longitude and latitude"));
    }
    Ok(())
}

pub(super) fn eval_constructor(id: ScalarId, args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) { return Ok(Value::Null); }
    let ordinate = |value: &Value| number(value).ok_or_else(|| invalid("Expected a numeric ordinate"));
    let input = match (id, args) {
        (ScalarId::StGeomFromText, [Value::Utf8(text)]) => GeometryInput::Wkt(text),
        (ScalarId::StGeomFromGeoJson, [Value::Utf8(text)]) => GeometryInput::GeoJson(text),
        (ScalarId::StMakePoint, [x, y]) => GeometryInput::Point([ordinate(x)?, ordinate(y)?]),
        (ScalarId::StMakeEnvelope, [w, s, e, n]) => GeometryInput::Envelope([
            ordinate(w)?, ordinate(s)?, ordinate(e)?, ordinate(n)?,
        ]),
        _ => return Err(invalid("Invalid geometry constructor arguments")),
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    input.encode(&mut GeometryWork::with_limits(WORK_STEPS, WORK_BYTES)).map(Value::Binary)
}

pub(super) fn eval_ordinate(args: &[Value], ctx: &EvalContext<'_>, axis: spatial_step::Axis) -> Result<Value> {
    eval_st_unary(args, ctx, |g, _| {
        let point = match &g.coords {
            Coords::Point([x, y]) => Some((*x, *y)),
            _ => None,
        };
        Ok(spatial_step::ordinate(axis, point).map_or(Value::Null, Value::F64))
    })
}

pub(super) fn eval_bound(args: &[Value], ctx: &EvalContext<'_>, bound: spatial_step::Bound) -> Result<Value> {
    eval_st_unary(args, ctx, |g, work| {
        let bounds = envelope_bounds(g, work)?;
        Ok(spatial_step::bound_ordinate(bound, bounds).map_or(Value::Null, Value::F64))
    })
}

fn num_geometries(geometry: &Geometry) -> usize {
    match (&geometry.coords, geometry.kind) {
        (Coords::Empty, _) => 0,
        (Coords::Point(_), _) => 1,
        (Coords::Points(points), _) => spatial_step::simple_count(points.len()),
        (Coords::Lines(rings), Kind::Polygon) => spatial_step::simple_count(rings.len()),
        (Coords::Lines(lines), _) => lines.len(),
        (Coords::MultiPoint(points), _) => points.len(),
        (Coords::Polygons(polygons), _) => polygons.len(),
        (Coords::Collection(members), _) => members.len(),
    }
}

pub(super) fn eval_num_geometries(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_unary(args, ctx, |g, _| Ok(Value::I64(num_geometries(g) as i64)))
}

fn geometry_part(geometry: &Geometry, ordinal: i128) -> Option<Geometry> {
    let index = spatial_step::part_index(ordinal, num_geometries(geometry))?;
    let space = geometry.space.clone();
    match (&geometry.coords, geometry.kind) {
        (Coords::Empty, _) => None,
        (Coords::Point(_) | Coords::Points(_), _) | (Coords::Lines(_), Kind::Polygon) => Some(geometry.clone()),
        (Coords::MultiPoint(points), _) => {
            let point = *points.get(index)?;
            Some(Geometry::new(Kind::Point, point.map_or(Coords::Empty, Coords::Point), space))
        }
        (Coords::Lines(lines), _) => {
            let line = lines.get(index)?.clone();
            let coords = spatial_step::part_coords(line.len(), Coords::Points(line), Coords::Empty);
            Some(Geometry::new(Kind::LineString, coords, space))
        }
        (Coords::Polygons(polygons), _) => {
            let rings = polygons.get(index)?.clone();
            let coords = spatial_step::part_coords(rings.len(), Coords::Lines(rings), Coords::Empty);
            Some(Geometry::new(Kind::Polygon, coords, space))
        }
        (Coords::Collection(members), _) => members.get(index).cloned(),
    }
}

pub(super) fn eval_geometry_n(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [value, index] = args else { return Err(invalid("ST_GeometryN expects a geometry and a 1-based index")); };
    if spatial_step::pair_null(is_null(value), is_null(index)) { return Ok(Value::Null); }
    let Some(n) = integer(index) else { return Err(invalid("ST_GeometryN requires an integer index")); };
    eval_st_unary(std::slice::from_ref(value), ctx, |geometry, work| {
        let Some(part) = geometry_part(geometry, n) else { return Ok(Value::Null); };
        tagged_result(part, work)
    })
}

pub(super) fn eval_npoints(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_unary(args, ctx, |g, _| Ok(Value::I64(g.position_count() as i64)))
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{ComputeDispatch, EmptyCatalogNames, FunctionCatalog, NeverCancelled, Resolved, Selected, StatementInstant};
    use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};

    pub(in crate::functions::spatial) fn call(name: &str, args: &[Value]) -> Result<Value> {
        let catalog = FunctionCatalog::shared_builtins();
        let Some(Resolved::Scalar(id)) = catalog.resolve(name) else { panic!("missing {name}") };
        assert_eq!(id.canonical_name(), name);
        let types: Vec<_> = args.iter().map(Value::logical_type).collect();
        let Selected::Compute { dispatch: ComputeDispatch::Single(handle), result_type } = catalog.select_scalar(id, &types)?
        else { panic!("expected a scalar kernel") };
        let budget = MemoryBudget::new(32 << 20);
        let allocation = AllocationScope::new(&budget)?;
        let ctx = EvalContext {
            budget: &budget, allocation: &allocation, cancellation: &NeverCancelled,
            statement_instant: StatementInstant::pinned(rtdb_storage_encoding::instant_text::Instant::new(0, 0).unwrap()),
            timezone: rtdb_storage_encoding::zone::ZoneId::utc(), entropy: None, names: &EmptyCatalogNames,
            text_scores: None, snapshot_token: None, principal: None, database: "rtdb", search_path: &[], server_version: "test",
        };
        let value = catalog.compute_overload(handle)?.kernel.eval_row(args, &result_type, &ctx)?;
        assert_eq!(result_type.join(&value.logical_type()), result_type);
        Ok(value)
    }

    fn shape(kind: Kind, coords: Coords) -> Value {
        tagged(&Geometry::new(kind, coords, GeometrySpace::wgs84_xy())).unwrap()
    }

    fn point(x: f64, y: f64) -> Value { shape(Kind::Point, Coords::Point([x, y])) }

    fn square() -> Value {
        shape(Kind::Polygon, Coords::Lines(vec![vec![[0., 0.], [1., 0.], [1., 1.], [0., 1.], [0., 0.]]]))
    }

    #[test]
    fn distances_and_measures_are_nullable_even_for_present_empty_binary_values() {
        let p = point(0., 0.);
        for empty in [Value::Null, shape(Kind::Point, Coords::Empty), shape(Kind::Polygon, Coords::Empty)] {
            for name in ["st_distance", "spatial_distance"] {
                assert_eq!(call(name, &[empty.clone(), p.clone()]).unwrap(), Value::Null);
                assert_eq!(call(name, &[p.clone(), empty.clone()]).unwrap(), Value::Null);
            }
            for name in ["st_area", "st_length", "st_perimeter"] {
                assert_eq!(call(name, std::slice::from_ref(&empty)).unwrap(), Value::Null);
                assert_eq!(call(name, std::slice::from_ref(&p)).unwrap(), Value::F64(0.));
            }
        }
        let line = shape(Kind::LineString, Coords::Points(vec![[0., 0.], [1., 0.]]));
        assert_eq!(call("st_area", std::slice::from_ref(&line)).unwrap(), Value::F64(0.));
        assert_eq!(call("st_length", &[square()]).unwrap(), Value::F64(0.));
        let Value::F64(length) = call("st_length", &[line]).unwrap() else { panic!() };
        assert!((length - 111_319.490_793).abs() < 0.001);
        let Value::F64(perimeter) = call("st_perimeter", &[square()]).unwrap() else { panic!() };
        assert!((443_000.0..444_000.0).contains(&perimeter));
        let Value::F64(area) = call("st_area", &[square()]).unwrap() else { panic!() };
        assert!((12.30e9..12.32e9).contains(&area));
    }

    #[test]
    fn topology_keeps_the_shared_boundary_empty_and_null_rules() {
        let edge = point(0., 0.5);
        let inside = point(0.5, 0.5);
        let empty = shape(Kind::Point, Coords::Empty);
        let line = |a, b| shape(Kind::LineString, Coords::Points(vec![a, b]));
        for (name, a, b) in [
            ("st_contains", square(), inside.clone()),
            ("st_within", inside, square()),
            ("st_covers", square(), edge.clone()),
            ("st_coveredby", edge.clone(), square()),
            ("st_intersects", square(), edge.clone()),
            ("st_touches", edge.clone(), square()),
            ("st_crosses", line([0., 0.], [2., 0.]), line([1., -1.], [1., 1.])),
            ("st_overlaps", line([0., 0.], [2., 0.]), line([1., 0.], [3., 0.])),
            ("st_equals", empty.clone(), empty.clone()),
        ] {
            assert_eq!(call(name, &[a, b.clone()]).unwrap(), Value::Bool(true), "{name}");
            assert_eq!(call(name, &[Value::Null, b]).unwrap(), Value::Null);
            assert_eq!(call(name, &[empty.clone(), edge.clone()]).unwrap(), Value::Bool(false));
        }
        assert_eq!(call("st_disjoint", &[square(), point(2., 2.)]).unwrap(), Value::Bool(true));
        assert_eq!(call("st_disjoint", &[square(), edge.clone()]).unwrap(), Value::Bool(false));
        assert_eq!(call("st_disjoint", &[empty, edge.clone()]).unwrap(), Value::Bool(true));
        assert_eq!(call("st_disjoint", &[Value::Null, square()]).unwrap(), Value::Null);
        assert_eq!(call("st_within", &[edge, square()]).unwrap(), Value::Bool(false));
    }

    #[test]
    fn dwithin_is_closed_in_metres_and_checks_the_bound() {
        let a = point(0., 0.);
        let b = point(1., 0.);
        let Value::F64(m) = call("st_distance", &[a.clone(), b.clone()]).unwrap() else { panic!() };
        assert!((m - 111_319.490_793).abs() < 0.001);
        let within = |d| call("st_dwithin", &[a.clone(), b.clone(), d]);
        assert_eq!(within(Value::F64(m)).unwrap(), Value::Bool(true));
        assert_eq!(within(Value::F64(m - 0.0001)).unwrap(), Value::Bool(false));
        assert_eq!(within(Value::Null).unwrap(), Value::Null);
        for bad in [-1., f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(within(Value::F64(bad)).unwrap_err().code, invalid("Invalid radius").code);
        }
        assert_eq!(call("st_dwithin", &[a, shape(Kind::Polygon, Coords::Empty), Value::I64(0)]).unwrap(), Value::Bool(false));
    }

    fn envelope_of(input: Value) -> Geometry {
        let value = call("st_envelope", &[input]).unwrap();
        let Value::Binary(bytes) = value else { panic!("expected tagged geometry") };
        Location::decode(&bytes, &mut GeometryWork::default()).unwrap().geometry
    }

    fn multipoint(points: &[Pos]) -> Value {
        shape(Kind::MultiPoint, Coords::MultiPoint(points.iter().copied().map(Some).collect()))
    }

    fn covers(envelope: &Geometry, [x, y]: Pos) -> bool {
        call("st_covers", &[tagged(envelope).unwrap(), point(x, y)]).unwrap() == Value::Bool(true)
    }

    #[test]
    fn envelope_preserves_empty_and_collapses_only_degenerate_spans() {
        let empty = envelope_of(shape(Kind::Point, Coords::Empty));
        assert_eq!(empty.kind, Kind::Polygon);
        assert!(empty.is_empty());
        assert_eq!(envelope_of(multipoint(&[[180., 2.], [-180., 2.]])).coords, Coords::Point([-180., 2.]));
        let seam = envelope_of(multipoint(&[[-180., -4.], [180., 5.]]));
        assert_eq!(seam.coords, Coords::Points(vec![[-180., -4.], [-180., 5.]]));
        let meridian = envelope_of(multipoint(&[[8., -90.], [8., 90.]]));
        assert_eq!(meridian.coords, Coords::Points(vec![[8., -90.], [8., 0.], [8., 90.]]));
        let parallel = envelope_of(multipoint(&[[-90., 0.], [90., 0.]]));
        let Coords::Points(vertices) = parallel.coords else { panic!() };
        assert_eq!(vertices.len(), 3);
        let samples = [[170., 30.], [180., 30.], [-170., 30.]];
        let line = envelope_of(multipoint(&samples));
        assert_eq!(line.kind, Kind::LineString);
        assert_eq!(line.coords, Coords::Points(samples.to_vec()));
        for p in samples { assert!(covers(&line, p)); }
        let edge = shape(Kind::LineString, Coords::Points(vec![[-180., 10.], [180., 20.]]));
        assert_eq!(envelope_of(edge).coords, Coords::Points(vec![[-180., 10.], [-180., 20.]]));
    }

    #[test]
    fn crossing_envelopes_keep_exact_endpoints_and_intermediate_samples() {
        for y in [30., 40.] {
            let input = multipoint(&[[170., 30.], [-170., 30.], [-0.1, y]]);
            let result = envelope_of(input.clone());
            assert_eq!(call("st_covers", &[tagged(&result).unwrap(), input]).unwrap(), Value::Bool(true));
            let mut east = false;
            result.for_each(|p| east |= p[0].to_bits() == (-0.1_f64).to_bits());
            assert!(east);
        }
        let line = envelope_of(multipoint(&[[170., 30.], [-170., 30.], [-0.2, 30.], [-0.1, 30.]]));
        assert_eq!(line.coords, Coords::Points(vec![[170., 30.], [-170., 30.], [-0.2, 30.], [-0.1, 30.]]));
        let path = shape(Kind::LineString, Coords::Points(vec![[179.95, 10.], [-0.1, 20.]]));
        assert!(covers(&envelope_of(path), [-0.1, 20.]));
    }

    #[test]
    fn equator_clamped_caps_and_bands_are_fixed_points() {
        for sign in [1., -1.] {
            for y in [1e-14, 1e-12] {
                let parallel = |height| [-180., -90., 0., 90., -180.].map(|x| [x * sign, height * sign]).to_vec();
                let cap = shape(Kind::Polygon, Coords::Lines(vec![parallel(y)]));
                let band = shape(Kind::LineString, Coords::Points(parallel(y)));
                for input in [cap, band] {
                    let result = envelope_of(input);
                    let Coords::Lines(rings) = &result.coords else { panic!() };
                    assert!(rings.iter().any(|r| r.len() == 5 && r.iter().all(|p| p[1].to_bits() == 0)));
                    let again = envelope_of(tagged(&result).unwrap());
                    assert_eq!(result, again);
                    assert_eq!(call("st_equals", &[tagged(&result).unwrap(), tagged(&again).unwrap()]).unwrap(), Value::Bool(true));
                }
            }
        }
    }

    #[test]
    fn maximal_parallels_cover_every_sample_within_the_aggregate_limit() {
        for count in LARGE.coordinates - 3..=LARGE.coordinates {
            let latitude = if count % 2 == 0 { 30. } else { -30. };
            let samples: Vec<_> = (0..count).map(|i| [i as f64 / 256., latitude]).collect();
            let members = samples.chunks(LARGE.ring_coordinates).map(|chunk| Geometry::new(
                Kind::MultiPoint, Coords::MultiPoint(chunk.iter().copied().map(Some).collect()), GeometrySpace::wgs84_xy(),
            )).collect();
            let result = envelope_of(shape(Kind::GeometryCollection, Coords::Collection(members)));
            assert_eq!(result.kind, Kind::Polygon);
            assert!(result.position_count() < LARGE.ring_coordinates);
            let area = tagged(&result).unwrap();
            for batch in samples.chunks(512) {
                assert_eq!(call("st_covers", &[area.clone(), multipoint(batch)]).unwrap(), Value::Bool(true));
            }
        }
    }

    #[test]
    fn large_parallels_bound_each_wkb_array_and_share_chunk_endpoints() {
        let n = LARGE.ring_coordinates;
        for latitude in [0., 30.] {
            let samples: Vec<_> = (0..3 * n).map(|i| [i as f64 / 256., latitude]).collect();
            let members = samples.chunks(n).map(|chunk| Geometry::new(
                Kind::MultiPoint, Coords::MultiPoint(chunk.iter().copied().map(Some).collect()), GeometrySpace::wgs84_xy(),
            )).collect();
            let line = envelope_of(shape(Kind::GeometryCollection, Coords::Collection(members)));
            if latitude == 0. {
                assert_eq!(line.kind, Kind::LineString);
                let Coords::Points(vertices) = line.coords else { panic!() };
                assert_eq!(vertices.len(), 3);
                assert_eq!(vertices.first(), samples.first());
                assert_eq!(vertices.last(), samples.last());
            } else {
                assert_eq!(line.kind, Kind::MultiLineString);
                let Coords::Lines(parts) = line.coords else { panic!() };
                assert!(parts.iter().all(|part| (2..=n).contains(&part.len())));
                assert!(parts.array_windows::<2>().all(|[a, b]| a.last() == b.first()));
                assert!(parts.iter().flat_map(|part| part.windows(2)).eq(samples.windows(2)));
            }
        }
    }

    #[test]
    fn envelopes_collapse_spans_in_the_same_directions_as_ring_admission() {
        let tiny = f64::from_bits(1);
        for (end, expected) in [
            ([1., tiny], Coords::Points(vec![[0., 0.], [1., 0.]])),
            ([tiny, 1.], Coords::Points(vec![[0., 0.], [0., 1.]])),
            ([tiny, tiny], Coords::Point([0., 0.])),
        ] {
            assert_eq!(envelope_of(multipoint(&[[0., 0.], end])).coords, expected);
        }
        let turn = shape(Kind::LineString, Coords::Points(vec![
            [-180., 0.], [-90., tiny], [0., 0.], [90., tiny], [180., 0.],
        ]));
        let equator = envelope_of(turn);
        assert_eq!(equator.kind, Kind::LineString);
        assert_eq!(equator.coords, Coords::Points(envelope_side(-180., 180., 0., true)));
    }

    #[test]
    fn polar_holes_exclude_their_caps_in_either_orientation() {
        for sign in [1., -1.] {
            let ring = |y| [-180., -90., 0., 90., -180.].map(|x| [x * sign, y * sign]).to_vec();
            let mut hole = ring(5.);
            hole.reverse();
            let band = envelope_of(shape(Kind::Polygon, Coords::Lines(vec![ring(-5.), hole])));
            assert!(covers(&band, [0., 0.]));
            for pole in [-90., 90.] { assert!(!covers(&band, [0., pole])); }
            assert_eq!(envelope_of(tagged(&band).unwrap()), band);
            // A one-ring polar cap whose boundary lies in the opposite hemisphere is idempotent.
            let wide_cap = envelope_of(shape(Kind::Polygon, Coords::Lines(vec![ring(-30.)])));
            assert!(covers(&wide_cap, [0., 90. * sign]));
            assert!(!covers(&wide_cap, [0., -90. * sign]));
            assert_eq!(envelope_of(tagged(&wide_cap).unwrap()), wide_cap);
        }
    }

    #[test]
    fn envelopes_cover_the_short_seam_interval_wide_spans_and_closed_edge_extrema() {
        let seam = shape(Kind::Polygon, Coords::Lines(vec![vec![
            [170., 10.], [-170., 10.], [-170., 20.], [170., 20.], [170., 10.],
        ]]));
        let rect = envelope_of(seam);
        assert_eq!(rect.kind, Kind::Polygon);
        assert!(covers(&rect, [180., 10.]));
        assert!(covers(&rect, [-180., 20.]));
        assert!(!covers(&rect, [0., 15.]));
        let Value::F64(area) = call("st_area", &[tagged(&rect).unwrap()]).unwrap() else { panic!() };
        assert!((2e12..3e12).contains(&area));
        let wide = envelope_of(multipoint(&[[-100., 10.], [0., 15.], [100., 20.]]));
        for x in [-100., -50., 0., 50., 100.] { assert!(covers(&wide, [x, 10.])); }
        assert!(!covers(&wide, [180., 15.]));
        let half = envelope_of(multipoint(&[[-90., 0.], [0., 10.], [90., 0.]]));
        assert!(covers(&half, [0., 0.]));
        assert!(!covers(&half, [180., 5.]));
        for y in [45., -45.] {
            let path = vec![[-60., y], [60., y]];
            let line = Geometry::new(Kind::LineString, Coords::Points(path), GeometrySpace::wgs84_xy());
            let collection = shape(Kind::GeometryCollection, Coords::Collection(vec![line]));
            let rect = envelope_of(collection);
            assert!(covers(&rect, [0., 63.0_f64.copysign(y)]));
            assert!(covers(&rect, [0., y]));
        }
    }

    #[test]
    fn envelopes_admit_caps_bands_pole_to_pole_sectors_and_the_globe() {
        let sector = envelope_of(multipoint(&[[-15., 0.], [15., 0.], [0., 90.], [0., -90.]]));
        assert!(covers(&sector, [0., 80.]));
        assert!(!covers(&sector, [90., 0.]));
        for pole in [-90., 90.] {
            let wedge = envelope_of(multipoint(&[[-10., 0.], [10., 0.], [150., pole]]));
            assert!(covers(&wedge, [20., pole]));
            assert!(!covers(&wedge, [90., pole / 2.]));
        }
        let cap = envelope_of(shape(Kind::Polygon, Coords::Lines(vec![vec![
            [-180., 80.], [-90., 80.], [0., 80.], [90., 80.], [-180., 80.],
        ]])));
        assert!(covers(&cap, [0., 90.]));
        assert!(!covers(&cap, [0., 0.]));
        let band = envelope_of(shape(Kind::LineString, Coords::Points(vec![
            [-180., -5.], [-90., 5.], [0., -5.], [90., 5.], [180., -5.],
        ])));
        for x in [-180., -60., 0., 60., 180.] { assert!(covers(&band, [x, 0.])); }
        assert!(!covers(&band, [0., 90.]));
        assert!(!covers(&band, [0., -90.]));
        assert_eq!(envelope_of(tagged(&band).unwrap()), band);
        let globe = envelope_of(shape(Kind::Polygon, Coords::Lines(vec![vec![
            [0., 0.], [0., 1.], [1., 1.], [1., 0.], [0., 0.],
        ]])));
        for p in [[0., -90.], [0., 90.], [180., 0.]] { assert!(covers(&globe, p)); }
    }

    #[test]
    fn text_bridges_and_point_accessors_share_binary_admission() {
        let p = call("st_makepoint", &[Value::F64(-0.1), Value::I64(40)]).unwrap();
        assert_eq!(p, point(-0.1, 40.));
        assert_eq!(call("st_x", &[p.clone()]).unwrap(), Value::F64(-0.1));
        assert_eq!(call("st_y", &[p.clone()]).unwrap(), Value::F64(40.));
        assert_eq!(call("st_isempty", &[p.clone()]).unwrap(), Value::Bool(false));
        for (export, import, text) in [
            ("st_astext", "st_geomfromtext", "POINT(-0.1 40)"),
            ("st_asgeojson", "st_geomfromgeojson", r#"{"type":"Point","coordinates":[-0.1,40]}"#),
        ] {
            let value = Value::Utf8(text.into());
            assert_eq!(call(export, &[p.clone()]).unwrap(), value);
            assert_eq!(call(import, &[value]).unwrap(), p);
            assert!(call(import, &[Value::Utf8("bad".into())]).is_err());
        }
        for kind in Kind::ALL {
            let empty = shape(kind, Coords::Empty);
            assert_eq!(call("st_geometrytype", &[empty.clone()]).unwrap(), Value::Utf8(format!("ST_{}", kind.name())));
            assert_eq!(call("st_isempty", &[empty.clone()]).unwrap(), Value::Bool(true));
            for name in ["st_x", "st_y"] {
                assert_eq!(call(name, &[empty.clone()]).unwrap(), Value::Null);
                assert_eq!(call(name, &[square()]).unwrap(), Value::Null);
            }
        }
        for name in ["st_x", "st_y", "st_isempty", "st_geometrytype", "st_geomfromtext", "st_astext",
            "st_geomfromgeojson", "st_asgeojson"] {
            assert_eq!(call(name, &[Value::Null]).unwrap(), Value::Null);
        }
        for (name, count) in [("st_makepoint", 2), ("st_makeenvelope", 4)] {
            for i in 0..count {
                let mut args = vec![Value::I64(0); count];
                args[i] = Value::Null;
                assert_eq!(call(name, &args).unwrap(), Value::Null);
            }
        }
        for [x, y] in [[181., 0.], [0., -91.], [f64::NAN, f64::NAN], [0., f64::INFINITY]] {
            assert!(call("st_makepoint", &[Value::F64(x), Value::F64(y)]).is_err());
        }
    }

    #[test]
    fn make_envelope_preserves_directed_spans_poles_and_full_turns() {
        let make = |bounds: [f64; 4]| call("st_makeenvelope", &bounds.map(Value::F64));
        for (bounds, inside, outside) in [
            ([170., -5., -170., 5.], [180., 0.], [0., 0.]),
            ([-170., -5., 170., 5.], [0., 0.], [180., 0.]),
            ([170., 30., -0.1, 40.], [-0.1, 40.], [0., 40.]),
            ([-180., 80., 180., 90.], [0., 90.], [0., 70.]),
            ([-10., -90., 10., 90.], [0., -90.], [90., 0.]),
        ] {
            let area = make(bounds).unwrap();
            assert_eq!(call("st_geometrytype", &[area.clone()]).unwrap(), Value::Utf8("ST_Polygon".into()));
            for ([x, y], covered) in [(inside, true), (outside, false)] {
                assert_eq!(call("st_covers", &[area.clone(), point(x, y)]).unwrap(), Value::Bool(covered));
            }
        }
        let earth = make([-180., -90., 180., 90.]).unwrap();
        assert_eq!(call("st_geometrytype", &[earth]).unwrap(), Value::Utf8("ST_GeometryCollection".into()));
        for bounds in [[0., 0., 0., 1.], [180., 0., -180., 1.], [0., 1., 1., 0.], [0., 0., 1., 0.],
            [-181., 0., 1., 1.], [0., -91., 1., 1.], [0., 0., f64::NAN, 1.], [0., 0., 1., 91.]] {
            assert!(make(bounds).is_err());
        }
    }

    #[test]
    fn accessors_return_tagged_geometry_and_the_wkb_bridge_validates_and_canonicalizes() {
        let p = point(1., 2.);
        let raw = Geometry::new(Kind::Point, Coords::Point([1., 2.]), GeometrySpace::wgs84_xy()).wkb();
        for accuracy in [None, Some(12.)] {
            let position = Value::Binary(SpatialValue::Position { point: &raw, accuracy }.encode().unwrap());
            assert_eq!(call("st_aswkb", &[position.clone()]).unwrap(), Value::Binary(raw.clone()));
            assert_eq!(call("st_centroid", &[position]).unwrap(), p);
        }
        let mut big = vec![0, 0, 0, 0, 1];
        big.extend_from_slice(&1f64.to_be_bytes());
        big.extend_from_slice(&2f64.to_be_bytes());
        assert_eq!(call("st_geomfromwkb", &[Value::Binary(big)]).unwrap(), p);
        for value in [p.clone(), square(), shape(Kind::Point, Coords::Empty)] {
            let bytes = call("st_aswkb", std::slice::from_ref(&value)).unwrap();
            assert_eq!(call("st_geomfromwkb", &[bytes]).unwrap(), value);
        }
        assert!(call("st_geomfromwkb", &[Value::Binary(vec![1, 0])]).is_err());
        assert!(call("st_aswkb", &[Value::Binary(raw)]).is_err());
        for name in ["st_centroid", "st_envelope", "st_aswkb", "st_geomfromwkb"] {
            assert_eq!(call(name, &[Value::Null]).unwrap(), Value::Null);
        }
        assert_eq!(call("st_envelope", &[p.clone()]).unwrap(), p);
        let line = shape(Kind::LineString, Coords::Points(vec![[0., 0.], [0., 1.]]));
        assert_eq!(call("st_envelope", &[line.clone()]).unwrap(), line);
        let diagonal = shape(Kind::LineString, Coords::Points(vec![[1., 0.], [0., 1.]]));
        let rect = call("st_envelope", &[diagonal]).unwrap();
        assert_eq!(call("st_equals", &[rect, square()]).unwrap(), Value::Bool(true));
    }

    #[test]
    fn extent_state_drops_overflowed_parallel_samples_and_keeps_duplicate_parallels() {
        let space = GeometrySpace::wgs84_xy();
        let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
        let mut state = ExtentState::new(true);
        let count = LARGE.coordinates + 1;
        let west = -50.0_f64;
        let step = 0.002_f64;
        let east = west + ((count - 1) as f64) * step;
        for i in 0..count {
            let pt = Geometry::new(Kind::Point, Coords::Point([west + (i as f64) * step, 30.0]), space.clone());
            state.extend(&pt, &mut work).unwrap();
        }
        assert!(state.samples_overflowed);
        assert!(state.samples.is_empty());
        assert_eq!(state.samples.capacity(), 0);
        assert_eq!(state.samples_bytes, 0);
        let result = finish_extent(state, space.clone(), &mut work).unwrap();
        let (expected_kind, expected_coords) = envelope_area([west, 30.0 - LATITUDE_PADDING, east, 30.0 + LATITUDE_PADDING]);
        assert_eq!(result.kind, expected_kind);
        assert_eq!(result.coords, expected_coords);

        // Duplicate longitudes at a constant non-equatorial latitude compact without overflowing.
        let mut dup_state = ExtentState::new(true);
        for i in 0..LARGE.coordinates + 10 {
            let x = if i % 2 == 0 { 0.0 } else { 1.0 };
            let pt = Geometry::new(Kind::Point, Coords::Point([x, 30.0]), space.clone());
            dup_state.extend(&pt, &mut work).unwrap();
        }
        assert!(!dup_state.samples_overflowed);
        let dup_line = finish_extent(dup_state, space, &mut work).unwrap();
        assert_eq!(dup_line.kind, Kind::LineString);
        assert_eq!(dup_line.coords, Coords::Points(vec![[0.0, 30.0], [1.0, 30.0]]));
    }
}
