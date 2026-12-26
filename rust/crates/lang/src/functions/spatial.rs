//! Pure spatial scalar callables over `rtdb-geometry` (Pass I §3.2, M11).
//!
//! No external geometry dependency or host bridge exists anywhere in this module.

#[path = "spatial_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;

use rtdb_geometry::{GeometryWork, predicates::{self, TopologyPredicate}};
use rtdb_geometry::spatial_read::{Location, Predicate, WORK_BYTES, WORK_STEPS, geometry_error, invalid};
use rtdb_value::{
    error::{Anomaly, Result},
    logical::{LogicalType, ScalarType},
    numeric::number,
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
    let d = predicates::distance(&la.geometry, &lb.geometry, &mut work).map_err(geometry_error)?;
    Ok(Value::F64(d))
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
            result: ResultRule::FixedNullable(LogicalType::Scalar(result)),
            kernel: Kernel::Elementwise(evaluate),
            volatility: Volatility::Immutable,
        }]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    let spatial = |distance| Params::Optional { min: 3, max: spatial_step::max_arguments(distance), pattern: TypePattern::Any };
    let pair = || Params::fixed([TypePattern::Binary, TypePattern::Binary]);
    vec![
        definition(ScalarId::SpatialMatch, "spatial_match", spatial(false), ScalarType::Bool, eval_spatial_match),
        definition(ScalarId::SpatialDistance, "spatial_distance", spatial(true), ScalarType::F64, eval_spatial_distance),
        definition(ScalarId::StContains, "st_contains", pair(), ScalarType::Bool, eval_st_contains),
        definition(ScalarId::StIntersects, "st_intersects", pair(), ScalarType::Bool, eval_st_intersects),
        definition(ScalarId::StWithin, "st_within", pair(), ScalarType::Bool, eval_st_within),
        definition(ScalarId::StDistance, "st_distance", pair(), ScalarType::F64, eval_st_distance),
        definition(ScalarId::StArea, "st_area", Params::fixed([TypePattern::Binary]), ScalarType::F64, eval_st_unsupported),
        definition(ScalarId::StLength, "st_length", Params::fixed([TypePattern::Binary]), ScalarType::F64, eval_st_unsupported),
        definition(ScalarId::StAsText, "st_astext", Params::fixed([TypePattern::Binary]), ScalarType::Utf8, eval_st_unsupported),
        definition(ScalarId::StGeomFromText, "st_geomfromtext", Params::fixed([TypePattern::Text]), ScalarType::Binary, eval_st_unsupported),
    ]
}
