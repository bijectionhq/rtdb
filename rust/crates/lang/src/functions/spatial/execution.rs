use super::spatial_step;

use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;

use rtdb_geometry::{
    Coords, Geometry, GeometrySpace, GeometryWork, Kind, LARGE, Pos, arcs,
    measure::{Measurement, measure}, operations::Overlay, predicates::{self, TopologyPredicate}, wkb, wkt,
};
use rtdb_geometry::spatial_read::{Location, Predicate, WORK_BYTES, WORK_STEPS, geometry_error, invalid};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    numeric::number,
    spatial_geometry::SpatialValue,
    value::Value,
}};

use crate::aggregate::SpatialAggregate;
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
    let (region, operation) = match (is_distance, region, operation) {
        (false, Value::Utf8(name), _) if name == "within_distance" => (operation, region),
        _ => (region, operation),
    };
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
    if args.len() == 2 { return eval_st_distance(args, ctx); }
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

/// The public realization API runs its own meter. Lend it only the remaining
/// allowance and debit its usage before admitting the returned coordinates.
fn realize(term: String, deviation: f64, work: &mut GeometryWork) -> Result<Geometry> {
    use rtdb_geometry::{GeometryBound, GeometryRefusal, GeometryRefusalCode, TierBound};

    let policy = GeometrySpace::wgs84_xy().numerics;
    let absolute = policy.distance_absolute_m.get();
    let relative = policy.distance_relative.get();
    let steps = work.remaining_steps();
    let bytes = WORK_BYTES.saturating_sub(work.usage().peak_allocated_bytes);
    let request = format!(r#"{{
        "operation":"realize","size":"large","side":"nearest","max_deviation_m":{deviation:e},
        "space":{{"frame":{{"kind":"wgs84"}},"dimensions":{{"kind":"xy"}},"segments":"great_elliptic",
                  "numerics":{{"topology":"binary64_exact","distance_absolute_m":{absolute:e},"distance_relative":{relative:e}}}}},
        "limits":{{"steps":{steps},"allocated_bytes":{bytes}}},"term":{term}
    }}"#);
    drop(term);
    let input = request.parse().map_err(|_| invalid("Invalid geometry generator request"))?;
    drop(request);
    let reply = rtdb_geometry::generator::invoke(input);
    let usage = |key: &str| reply.get("usage").and_then(|u| u.get(key))?.as_u64().and_then(|n| usize::try_from(n).ok());
    let spent = usage("steps").ok_or_else(|| invalid("Missing geometry work count"))?;
    let peak = usage("peak_allocated_bytes").ok_or_else(|| invalid("Missing geometry allocation count"))?;
    work.charge(spent).map_err(geometry_error)?;
    work.scoped(|work| work.allocate(peak)).map_err(geometry_error)?;
    if let Some(refusal) = reply.get("refusal") {
        let message = refusal.get("message").and_then(|v| v.as_str()).unwrap_or("Geometry construction refused");
        if let Some(bound) = refusal.get("bound")
            && let Some(kind) = [TierBound::AllocatedBytes, TierBound::WorkSteps].into_iter()
                .find(|kind| bound.get("kind").and_then(|v| v.as_str()) == Some(kind.name()))
        {
            return Err(geometry_error(GeometryRefusal {
                code: GeometryRefusalCode::SpatialWorkLimit, message: message.into(),
                bound: Some(GeometryBound { kind, limit: bound.get("limit").and_then(|v| v.as_u64()).unwrap_or(kind.limit()) }),
            }));
        }
        return Err(invalid(message));
    }
    let value = reply.get("value").and_then(|v| v.get("value")).ok_or_else(|| invalid("Missing constructed geometry"))?;
    let output = rtdb_geometry::json::write(value);
    drop(reply);
    work.allocate(output.capacity()).map_err(geometry_error)?;
    Geometry::from_geojson_with_work(&output, &GeometrySpace::wgs84_xy(), &LARGE, work).map_err(geometry_error)
}

// Four times WKB for GeoJSON, as for ST_AsGeoJSON, for each of the leaf,
// term, enclosing request and parsed operand. Include the fixed request fields.
fn request_bytes(input_bytes: usize) -> usize {
    4096 + 4 * 4 * input_bytes
}

/// Only admitted geometry is interpolated into a value term.
fn leaf(geometry: &Geometry) -> String {
    format!(r#"{{"kind":"value","value":{}}}"#, geometry.js_json())
}

pub(super) fn eval_st_buffer(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [value, distance] = args else { return Err(invalid("ST_Buffer expects a geometry and metres")); };
    if spatial_step::pair_null(is_null(value), is_null(distance)) { return Ok(Value::Null); }
    let metres = number(distance).filter(|m| spatial_step::valid_bound(m.is_finite(), *m >= 0.0))
        .ok_or_else(|| invalid("ST_Buffer requires finite nonnegative metres"))?;
    eval_st_unary(std::slice::from_ref(value), ctx, |geometry, work| {
        if metres == 0.0 || geometry.is_empty() {
            work.allocate(2 * geometry.wkb_len() + 1).map_err(geometry_error)?;
            return tagged(geometry);
        }
        let deviation = geometry.space.numerics.distance_absolute_m.get().max(metres * 0.001);
        let result = work.scoped(|work| {
            work.allocate(request_bytes(geometry.wkb_len())).map_err(geometry_error)?;
            realize(format!(r#"{{"kind":"buffer","of":{},"metres":{metres:e}}}"#, leaf(geometry)), deviation, work)
        })?;
        tagged_result(result, work)
    })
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
        let space = GeometrySpace::wgs84_xy();
        let operands = |copies: usize, work: &mut GeometryWork| {
            work.allocate(request_bytes(copies * (a.wkb_len() + b.wkb_len()))).map_err(geometry_error)?;
            Ok::<_, Anomaly>((leaf(&a), leaf(&b)))
        };
        let difference = |a: &str, b: &str| format!(r#"{{"kind":"difference","left":{a},"right":{b}}}"#);
        let term = match operation {
            Overlay::Union => return rtdb_geometry::union::reduce([a, b], &space, work).map_err(geometry_error),
            Overlay::Intersection => {
                let (left, right) = operands(1, work)?;
                format!(r#"{{"kind":"intersection","left":{left},"right":{right}}}"#)
            }
            Overlay::Difference => {
                let (left, right) = operands(1, work)?;
                difference(&left, &right)
            }
            Overlay::SymmetricDifference => {
                let (left, right) = operands(2, work)?;
                format!(r#"{{"kind":"union","left":{},"right":{}}}"#,
                    difference(&left, &right), difference(&right, &left))
            }
        };
        realize(term, space.numerics.distance_absolute_m.get(), work)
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
    path: &[Pos], spans: &mut Vec<(f64, f64)>, south: &mut f64, north: &mut f64, work: &mut GeometryWork,
) -> Result<()> {
    work.charge(path.len()).map_err(geometry_error)?;
    for [a, b] in path.array_windows::<2>() {
        if a[1].abs() < 90.0 && b[1].abs() < 90.0 {
            let [lo, bottom, hi, top] = arcs::arc_bounds(*a, *b);
            *south = (*south).min(bottom);
            *north = (*north).max(top);
            if bottom == -90.0 || top == 90.0 {
                spans.push((lo, hi));
            } else {
                // arc_bounds unwraps its eastern endpoint. Recover the original
                // ordinate from the edge before splitting it at the seam.
                let west = longitude(lo);
                let east = longitude(if lo == a[0] { b[0] } else { a[0] });
                if east < west {
                    spans.extend([(west, 180.0), (-180.0, east)]);
                } else {
                    spans.push((west, east));
                }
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

/// A pole has no preferred longitude. A path ending there occupies only
/// the meridian of its other endpoint, even though its index box spans a turn.
fn envelope_bounds(geometry: &Geometry, work: &mut GeometryWork) -> Result<Option<[f64; 4]>> {
    let count = geometry.position_count();
    if count == 0 { return Ok(None); }
    work.charge(count).map_err(geometry_error)?;
    let mut south = 90.0_f64;
    let mut north = -90.0_f64;
    let mut pole_x = 0.0;
    let mut seam = 180.0;
    work.allocate(3 * count * size_of::<(f64, f64)>()).map_err(geometry_error)?;
    let mut spans = Vec::with_capacity(3 * count);
    geometry.for_each(|&[x, y]| {
        south = south.min(y);
        north = north.max(y);
        if y.abs() < 90.0 {
            if x == -180.0 { seam = x; }
            spans.push((longitude(x), longitude(x)));
        } else {
            pole_x = longitude(x);
        }
    });
    let polygons = geometry.polygons();
    let full_turn = include_poles(&polygons, &mut south, &mut north, work)?;
    for path in geometry.lines().into_iter().chain(polygons.into_iter().flatten()) {
        extend_arcs(path, &mut spans, &mut south, &mut north, work)?;
    }
    let (west, east) = longitude_cover(spans, full_turn, pole_x);
    // Keep a lone +180 sample as written. When both spellings occur
    // prefer -180, except for the two distinct ends of a full turn.
    let original = |x| if x == -180.0 && east != 180.0 { seam } else { x };
    Ok(Some([original(west), south, original(east), north]))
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

fn envelope_parallel(
    geometry: &Geometry, west: f64, east: f64, latitude: f64, work: &mut GeometryWork,
) -> Result<(Kind, Coords)> {
    if arcs::direction([west, latitude]) == arcs::direction([west, 0.0]) {
        return Ok((Kind::LineString, Coords::Points(envelope_side(west, east, 0.0, true))));
    }
    // A non-equatorial arc misses intermediate samples on the parallel.
    let count = geometry.position_count() + 2;
    work.allocate(count * (size_of::<f64>() + 2 * size_of::<Pos>())).map_err(geometry_error)?;
    let mut xs = Vec::with_capacity(count);
    xs.extend([west, east]);
    geometry.for_each(|&[x, _]| xs.push(x));
    if xs.contains(&-180.0) && xs.contains(&180.0) && (west, east) != (-180., 180.) {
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
    if line.len() <= LARGE.ring_coordinates {
        return Ok((Kind::LineString, Coords::Points(line)));
    }
    // Split by edges so the last point of each part starts the next.
    let stride = LARGE.ring_coordinates - 1;
    let parts = (line.len() - 1).div_ceil(stride);
    if line.len() + parts - 1 > LARGE.coordinates {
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
    let bounds = work.scoped(|work| envelope_bounds(geometry, work))?;
    let (kind, coords) = match bounds {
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
                Envelope::Parallel => work.scoped(|work| envelope_parallel(geometry, west, east, south, work))?,
                Envelope::Area => envelope_area([west, south, east, north]),
            }
        }
    };
    let result = Geometry::new(kind, coords, geometry.space.clone());
    work.allocate(result.retained_bytes()).map_err(geometry_error)?;
    wkb::decode_with_work(&result.wkb(), &geometry.space, &LARGE, work).map_err(geometry_error)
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
        let result = work.scoped(|work| {
            let mut members = Vec::new();
            let mut present = false;
            for row in rows {
                let row = row?;
                if is_null(row.as_ref()) { continue; }
                let Value::Binary(bytes) = row.as_ref() else { return Err(invalid("Expected binary geometry")); };
                let geometry = decode_geometry(bytes, work)?;
                present = true;
                if matches!(self, Self::Extent) && geometry.is_empty() {
                    work.release(geometry.retained_bytes());
                } else {
                    if members.len() == members.capacity() {
                        let more = members.len().max(1);
                        work.allocate(more * size_of::<Geometry>()).map_err(geometry_error)?;
                        members.reserve_exact(more);
                    }
                    members.push(geometry);
                }
            }
            if !present { return Ok(None); }
            let space = GeometrySpace::wgs84_xy();
            let result = match self {
                // A scratch collection lets the envelope visit every original arc
                // and sample before choosing the widest gap, once for the group.
                Self::Extent => match members.as_slice() {
                    [only] => envelope(only, work)?,
                    _ => envelope(&Geometry::new(Kind::GeometryCollection, Coords::Collection(members), space), work)?,
                },
                Self::Collect => {
                    let collection = Geometry::new(Kind::GeometryCollection, Coords::Collection(members), space);
                    work.allocate(collection.wkb_len()).map_err(geometry_error)?;
                    wkb::decode_with_work(&collection.wkb(), &collection.space, &LARGE, work).map_err(geometry_error)?
                }
            };
            Ok(Some(result))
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

pub(super) fn eval_ordinate(args: &[Value], ctx: &EvalContext<'_>, select: fn(Pos) -> f64) -> Result<Value> {
    eval_st_unary(args, ctx, |g, _| Ok(match &g.coords {
        Coords::Point(point) => Value::F64(select(*point)),
        _ => Value::Null,
    }))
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
}
