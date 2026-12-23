//! Pure spatial scalar callables over `rtdb-geometry` (Pass I §3.2, M11).
//!
//! No external geometry dependency or host bridge exists anywhere in this module.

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
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn bound(value: Option<&Value>) -> Result<Option<f64>> {
    value
        .filter(|value| !is_null(value))
        .map(|value| {
            number(value)
                .filter(|bound| bound.is_finite() && *bound >= 0.0)
                .ok_or_else(|| invalid("A spatial bound must be finite and nonnegative"))
        })
        .transpose()
}

fn eval_spatial_dispatch(is_distance: bool, args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let ([value, region, operation], bounds) = args.split_first_chunk::<3>().ok_or_else(|| invalid("A spatial expression requires a value, region and operation"))?;
    let (radius, after) = match bounds {
        [] => (None, None),
        [radius] => (Some(radius), None),
        [radius, after] if is_distance => (Some(radius), Some(after)),
        _ => return Err(Anomaly::from_code(crate::errors::INVALID_FUNCTION_ARITY, "Only SPATIAL_DISTANCE takes a lower bound after the radius")),
    };
    if [value, region, operation].into_iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Value::Binary(value), Value::Binary(region), Value::Utf8(operation)) = (value, region, operation) else {
        return Err(invalid("Spatial expressions require binary geometry and a text operation name"));
    };
    let (radius, after) = (bound(radius)?, bound(after)?);
    if after.zip(radius).is_some_and(|(after, radius)| after > radius) {
        return Err(invalid("The exclusive lower bound exceeds the radius"));
    }
    let predicate = match (is_distance, operation.as_str()) {
        (true, "wgs84_geometry_m") => Predicate::parse("nearest", radius, false)?,
        (true, "wgs84_reported_center_m") => Predicate::parse("nearest", radius, true)?,
        (true, _) => return Err(invalid("Unknown WGS84 distance metric")),
        (false, "nearest") => return Err(invalid("Use SPATIAL_DISTANCE for nearest")),
        _ => Predicate::parse(operation, radius, false)?,
    };
    let _lease = ctx.budget.reserve(WORK_BYTES)?;
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let region = if matches!(predicate, Predicate::All) {
        if !region.is_empty() {
            return Err(invalid("An unrestricted spatial read takes no region"));
        }
        None
    } else {
        let region = Location::decode(region, &mut work)?;
        predicate.validate_region(&region)?;
        Some(region)
    };
    let value = Location::decode(value, &mut work)?;
    let Some(region) = region else { return Ok(Value::Bool(true)); };
    let outcome = predicate.evaluate(&value, &region.geometry, None, &mut work)?;
    Ok(match predicate {
        Predicate::Nearest { .. } => outcome
            .flatten()
            .filter(|distance| after.is_none_or(|bound| *distance > bound))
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
    if is_null(a) || is_null(b) { return Ok(Value::Null); }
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
    if is_null(a) || is_null(b) { return Ok(Value::Null); }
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

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::SpatialMatch,
            names: Nameable::named("spatial_match"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 3, max: 4, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
                kernel: Kernel::Elementwise(eval_spatial_match),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SpatialDistance,
            names: Nameable::named("spatial_distance"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Optional { min: 3, max: 5, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64)),
                kernel: Kernel::Elementwise(eval_spatial_distance),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StContains,
            names: Nameable::named("st_contains"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
                kernel: Kernel::Elementwise(eval_st_contains),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StIntersects,
            names: Nameable::named("st_intersects"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
                kernel: Kernel::Elementwise(eval_st_intersects),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StWithin,
            names: Nameable::named("st_within"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
                kernel: Kernel::Elementwise(eval_st_within),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StDistance,
            names: Nameable::named("st_distance"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Binary, TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64)),
                kernel: Kernel::Elementwise(eval_st_distance),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StArea,
            names: Nameable::named("st_area"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64)),
                kernel: Kernel::Elementwise(eval_st_unsupported),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StLength,
            names: Nameable::named("st_length"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64)),
                kernel: Kernel::Elementwise(eval_st_unsupported),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StAsText,
            names: Nameable::named("st_astext"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Binary]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Utf8)),
                kernel: Kernel::Elementwise(eval_st_unsupported),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::StGeomFromText,
            names: Nameable::named("st_geomfromtext"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Text]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Binary)),
                kernel: Kernel::Elementwise(eval_st_unsupported),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}
