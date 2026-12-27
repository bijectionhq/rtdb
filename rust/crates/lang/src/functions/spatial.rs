//! Pure spatial scalar callables over `rtdb-geometry` (Pass I §3.2, M11).
//!
//! No external geometry dependency or host bridge exists anywhere in this module.

#[path = "spatial_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_w43_step;

use rtdb_geometry::{
    Coords, Geometry, GeometrySpace, GeometryWork, Kind, LARGE, centroid,
    measure::{Measurement, measure}, predicates::{self, TopologyPredicate}, wkb,
};
use rtdb_geometry::spatial_read::{Location, Predicate, WORK_BYTES, WORK_STEPS, geometry_error, invalid};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    numeric::number,
    spatial_geometry::SpatialValue,
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::{Kernel, RowFn};
use crate::volatility::Volatility;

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

fn eval_spatial_match(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_spatial_dispatch(false, args, ctx)
}

fn eval_spatial_distance(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.len() == 2 { return eval_st_distance(args, ctx); }
    eval_spatial_dispatch(true, args, ctx)
}

fn eval_st_topology(args: &[Value], ctx: &EvalContext<'_>, pred: TopologyPredicate) -> Result<Value> {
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

fn eval_st_contains(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_topology(args, ctx, TopologyPredicate::Contains)
}

fn eval_st_intersects(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_topology(args, ctx, TopologyPredicate::Intersects)
}

fn eval_st_within(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_st_topology(args, ctx, TopologyPredicate::Within)
}

fn eval_st_distance(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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

fn eval_st_dwithin(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b, radius] = args else { return Err(invalid("ST_DWITHIN expects 3 arguments")); };
    if spatial_step::spatial_null(is_null(a), is_null(b), is_null(radius)) { return Ok(Value::Null); }
    let (Value::Binary(value), Value::Binary(region)) = (a, b) else {
        return Err(invalid("ST_DWITHIN requires binary geometry"));
    };
    let predicate = Predicate::parse("within_distance", bound(Some(radius))?, false)?;
    evaluate_region(predicate, value, region, None, ctx)
}

fn tagged(geometry: &Geometry) -> Result<Value> {
    Ok(Value::Binary(SpatialValue::Geometry(&geometry.wkb()).encode()?))
}

/// The coordinate envelope is a point or a line when one or both spans vanish.
fn envelope(geometry: &Geometry, work: &mut GeometryWork) -> Result<Geometry> {
    let count = geometry.position_count();
    work.charge(count).map_err(geometry_error)?;
    let (mut west, mut south, mut east, mut north) = (180.0_f64, 90.0_f64, -180.0_f64, -90.0_f64);
    geometry.for_each(|&[x, y]| {
        west = west.min(x);
        south = south.min(y);
        east = east.max(x);
        north = north.max(y);
    });
    let lo = [west, south];
    let hi = [east, north];
    let (kind, coords) = if count == 0 {
        (Kind::Polygon, Coords::Empty)
    } else if lo == hi {
        (Kind::Point, Coords::Point(lo))
    } else if west == east || south == north {
        (Kind::LineString, Coords::Points(vec![lo, hi]))
    } else {
        (Kind::Polygon, Coords::Lines(vec![vec![lo, [east, south], hi, [west, north], lo]]))
    };
    let result = Geometry::new(kind, coords, geometry.space.clone());
    // WGS84 admission also applies to the constructed edges, including at the seam.
    wkb::decode_with_work(&result.wkb(), &geometry.space, &LARGE, work).map_err(geometry_error)
}

fn eval_st_unary(
    args: &[Value], ctx: &EvalContext<'_>, apply: impl FnOnce(&Geometry, &mut GeometryWork) -> Result<Value>,
) -> Result<Value> {
    let [value] = args else { return Err(invalid("Expected one geometry")); };
    if is_null(value) { return Ok(Value::Null); }
    let Value::Binary(bytes) = value else { return Err(invalid("Expected binary geometry")); };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let location = Location::decode(bytes, &mut work)?;
    apply(&location.geometry, &mut work)
}

fn eval_st_measure(args: &[Value], ctx: &EvalContext<'_>, measurement: Measurement) -> Result<Value> {
    eval_st_unary(args, ctx, |geometry, work| {
        if geometry.is_empty() { return Ok(Value::Null); }
        measure(geometry, measurement, work).map(Value::F64).map_err(geometry_error)
    })
}

fn eval_st_geomfromwkb(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [value] = args else { return Err(invalid("ST_GEOMFROMWKB expects one argument")); };
    if is_null(value) { return Ok(Value::Null); }
    let Value::Binary(bytes) = value else { return Err(invalid("Expected ISO WKB")); };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let geometry = wkb::decode_with_work(bytes, &GeometrySpace::wgs84_xy(), &LARGE, &mut work).map_err(geometry_error)?;
    tagged(&geometry)
}

fn eval_st_unsupported(_args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    Err(Anomaly::from_code(crate::errors::UNSUPPORTED, "Spatial helper not implemented for this representation"))
}

fn definition(id: ScalarId, name: &'static str, params: Params, result: ScalarType, evaluate: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::named(name),
        body: Body::Compute(vec![ComputeOverload {
            params,
            result: if spatial_w43_step::intrinsically_nullable(id) {
                ResultRule::Fixed(LogicalType::Scalar(result).maybe())
            } else {
                ResultRule::FixedNullable(LogicalType::Scalar(result))
            },
            kernel: Kernel::Elementwise(evaluate),
            volatility: Volatility::Immutable,
        }]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    let spatial = |distance| Params::Optional { min: if distance { 2 } else { 3 }, max: spatial_step::max_arguments(distance), pattern: TypePattern::Any };
    let unary = || Params::fixed([TypePattern::Binary]);
    let pair = || Params::fixed([TypePattern::Binary, TypePattern::Binary]);
    let topology = |id: ScalarId, evaluate: RowFn| definition(id, id.canonical_name(), pair(), ScalarType::Bool, evaluate);
    vec![
        definition(ScalarId::SpatialMatch, "spatial_match", spatial(false), ScalarType::Bool, eval_spatial_match),
        definition(ScalarId::SpatialDistance, "spatial_distance", spatial(true), ScalarType::F64, eval_spatial_distance),
        topology(ScalarId::StContains, eval_st_contains),
        topology(ScalarId::StIntersects, eval_st_intersects),
        topology(ScalarId::StWithin, eval_st_within),
        topology(ScalarId::StCoveredBy, |a, c| eval_st_topology(a, c, TopologyPredicate::CoveredBy)),
        topology(ScalarId::StCovers, |a, c| eval_st_topology(a, c, TopologyPredicate::Covers)),
        topology(ScalarId::StTouches, |a, c| eval_st_topology(a, c, TopologyPredicate::Touches)),
        topology(ScalarId::StCrosses, |a, c| eval_st_topology(a, c, TopologyPredicate::Crosses)),
        topology(ScalarId::StOverlaps, |a, c| eval_st_topology(a, c, TopologyPredicate::Overlaps)),
        topology(ScalarId::StEquals, |a, c| eval_st_topology(a, c, TopologyPredicate::Equals)),
        definition(ScalarId::StDWithin, "st_dwithin", Params::fixed([TypePattern::Binary, TypePattern::Binary, TypePattern::Numeric]),
            ScalarType::Bool, eval_st_dwithin),
        definition(ScalarId::StDistance, "st_distance", pair(), ScalarType::F64, eval_st_distance),
        definition(ScalarId::StArea, "st_area", unary(), ScalarType::F64, |a, c| eval_st_measure(a, c, Measurement::Area)),
        definition(ScalarId::StLength, "st_length", unary(), ScalarType::F64, |a, c| eval_st_measure(a, c, Measurement::Length)),
        definition(ScalarId::StCentroid, "st_centroid", unary(), ScalarType::Binary,
            |a, c| eval_st_unary(a, c, |g, w| tagged(&centroid::centroid(g, w).map_err(geometry_error)?))),
        definition(ScalarId::StEnvelope, "st_envelope", unary(), ScalarType::Binary,
            |a, c| eval_st_unary(a, c, |g, w| tagged(&envelope(g, w)?))),
        definition(ScalarId::StGeomFromWkb, "st_geomfromwkb", unary(), ScalarType::Binary, eval_st_geomfromwkb),
        definition(ScalarId::StAsWkb, "st_aswkb", unary(), ScalarType::Binary,
            |a, c| eval_st_unary(a, c, |g, _| Ok(Value::Binary(g.wkb())))),
        definition(ScalarId::StAsText, "st_astext", Params::fixed([TypePattern::Binary]), ScalarType::Utf8, eval_st_unsupported),
        definition(ScalarId::StGeomFromText, "st_geomfromtext", Params::fixed([TypePattern::Text]), ScalarType::Binary, eval_st_unsupported),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ComputeDispatch, EmptyCatalogNames, FunctionCatalog, NeverCancelled, Resolved, Selected, StatementInstant};
    use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};

    fn call(name: &str, args: &[Value]) -> Result<Value> {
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
            statement_instant: StatementInstant::pinned(rtdb_value::instant_text::Instant::new(0, 0).unwrap()),
            timezone: rtdb_value::zone::ZoneId::utc(), entropy: None, names: &EmptyCatalogNames,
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
            for name in ["st_area", "st_length"] {
                assert_eq!(call(name, std::slice::from_ref(&empty)).unwrap(), Value::Null);
                assert_eq!(call(name, std::slice::from_ref(&p)).unwrap(), Value::F64(0.));
            }
        }
        let line = shape(Kind::LineString, Coords::Points(vec![[0., 0.], [1., 0.]]));
        assert_eq!(call("st_area", std::slice::from_ref(&line)).unwrap(), Value::F64(0.));
        assert_eq!(call("st_length", &[square()]).unwrap(), Value::F64(0.));
        let Value::F64(length) = call("st_length", &[line]).unwrap() else { panic!() };
        assert!((length - 111_319.490_793).abs() < 0.001);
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
