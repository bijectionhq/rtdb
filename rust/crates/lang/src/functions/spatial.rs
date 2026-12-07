//! Pure spatial scalar callables over `rtdb-geometry` (Pass I §3.2, M11).
//!
//! No `bijection-geometry` dependency or host bridge exists anywhere in this module.

use rtdb_geometry::predicates::{
    self, CoverPredicate, TopologyPredicate,
    prepared::{Preparation, PreparedGeometry},
};
use rtdb_geometry::spatial_index::{candidate_ranges, empty_key, point_key, shape_keys};
use rtdb_geometry::{
    Coords, Geometry, GeometryDeclaration, GeometrySpace, GeometryWork, KeyRange, Size,
};
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    logical::{LogicalType, ScalarType},
    numeric::number,
    spatial_geometry::SpatialValue,
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

pub const WORK_STEPS: usize = 10_000_000;
pub const WORK_BYTES: usize = 8 << 20;

pub struct Location {
    pub geometry: Geometry,
    position_accuracy: Option<Option<f64>>,
}

pub enum PostingKeys {
    One(i64),
    Cover(Vec<i64>),
}

impl PostingKeys {
    pub fn as_slice(&self) -> &[i64] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Cover(keys) => keys,
        }
    }
}

impl Location {
    pub fn is_point_geometry(&self) -> bool {
        self.position_accuracy.is_none()
            && self.geometry.heights.is_none()
            && matches!(&self.geometry.coords, Coords::Point(_))
    }

    pub fn decode(bytes: &[u8], work: &mut GeometryWork) -> Result<Self> {
        let (position_accuracy, wkb) = match SpatialValue::decode(bytes)? {
            SpatialValue::Geometry(wkb) => (None, wkb),
            SpatialValue::Position { point, accuracy } => (Some(accuracy), point),
        };
        let declaration = GeometryDeclaration {
            space: GeometrySpace::wgs84_xy(),
            size: Size::Large,
        };
        let geometry =
            rtdb_geometry::wkb::decode_with_work(wkb, &declaration.space, &declaration.limits(), work)
                .map_err(geometry_error)?;
        if position_accuracy.is_some() && !matches!(&geometry.coords, Coords::Point(_)) {
            return Err(invalid("An observed position requires a nonempty Point"));
        }
        Ok(Self { geometry, position_accuracy })
    }

    pub fn keys(&self, work: &mut GeometryWork) -> Result<PostingKeys> {
        match &self.geometry.coords {
            Coords::Point(coords) => point_key(coords, self.position_accuracy.unwrap_or(Some(0.0)))
                .map(PostingKeys::One)
                .map_err(|error| invalid(error.to_string())),
            _ if self.geometry.is_empty() => Ok(PostingKeys::One(empty_key())),
            _ => shape_keys(&self.geometry, work).map(PostingKeys::Cover).map_err(geometry_error),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Predicate {
    All,
    Topology(TopologyPredicate),
    WithinDistance(f64),
    Classification(Classification),
    Nearest { radius_m: Option<f64>, reported_center: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Classification {
    Inside,
    Outside,
    Uncertain,
    Unknown,
}

impl Predicate {
    pub fn parse(name: &str, radius_m: Option<f64>, reported_center: bool) -> Result<Self> {
        if radius_m.is_some_and(|radius| !radius.is_finite() || radius < 0.0) {
            return Err(invalid("Radius must be finite and nonnegative"));
        }
        if name != "nearest" && reported_center {
            return Err(invalid("Reported-center ordering requires nearest"));
        }
        if !matches!(name, "nearest" | "within_distance") && radius_m.is_some() {
            return Err(invalid("This predicate does not take a radius"));
        }
        Ok(Self::Topology(match name {
            "all" => return Ok(Self::All),
            "intersects" => TopologyPredicate::Intersects,
            "disjoint" => TopologyPredicate::Disjoint,
            "equals" => TopologyPredicate::Equals,
            "covers" => TopologyPredicate::Covers,
            "covered_by" => TopologyPredicate::CoveredBy,
            "contains" => TopologyPredicate::Contains,
            "within" => TopologyPredicate::Within,
            "touches" => TopologyPredicate::Touches,
            "crosses" => TopologyPredicate::Crosses,
            "overlaps" => TopologyPredicate::Overlaps,
            "within_distance" => {
                return Ok(Self::WithinDistance(
                    radius_m.ok_or_else(|| invalid("Distance requires a radius"))?,
                ));
            }
            "inside" => return Ok(Self::Classification(Classification::Inside)),
            "outside" => return Ok(Self::Classification(Classification::Outside)),
            "uncertain" => return Ok(Self::Classification(Classification::Uncertain)),
            "unknown" => return Ok(Self::Classification(Classification::Unknown)),
            "nearest" => return Ok(Self::Nearest { radius_m, reported_center }),
            _ => return Err(invalid("Unknown spatial predicate")),
        }))
    }

    pub fn cover_predicate(self) -> Option<CoverPredicate> {
        Some(match self {
            Self::All
            | Self::Topology(TopologyPredicate::Disjoint)
            | Self::Classification(Classification::Outside | Classification::Unknown)
            | Self::Nearest { radius_m: None, .. } => return None,
            Self::Topology(_) => CoverPredicate::Touches,
            Self::WithinDistance(distance_m)
            | Self::Nearest { radius_m: Some(distance_m), .. } => CoverPredicate::Within { distance_m },
            Self::Classification(Classification::Inside) => CoverPredicate::ClassifyInside,
            Self::Classification(Classification::Uncertain) => CoverPredicate::Classify,
        })
    }

    pub fn prepare_geometry(
        self,
        region: Geometry,
        work: &mut GeometryWork,
        mut account_references: impl FnMut(usize, usize) -> Result<()>,
    ) -> std::result::Result<PreparedGeometry, (Geometry, Anomaly)> {
        let mut prepared = PreparedGeometry::try_new(region, Preparation::Topology, work)
            .map_err(|(region, error)| (region, geometry_error(error)))?;
        let points = matches!(self, Self::Topology(_) | Self::WithinDistance(_) | Self::Nearest { .. });
        let segments = matches!(self, Self::WithinDistance(_) | Self::Nearest { .. } | Self::Classification(_));
        let mut reference = 0usize;
        if points { reference = prepared.reference_points_bound(); }
        if segments { reference = reference.saturating_add(prepared.reference_segments_bound()); }
        if let Err(error) = account_references(0, reference) {
            return Err((prepared.into_geometry(), error));
        }
        let before = prepared.retained_bytes();
        if points { prepared.prepare_reference_points(); }
        if segments { prepared.prepare_reference_segments(); }
        if let Err(error) = account_references(reference, prepared.retained_bytes() - before) {
            return Err((prepared.into_geometry(), error));
        }
        Ok(prepared)
    }

    pub fn cover(self, region: &PreparedGeometry, work: &mut GeometryWork) -> Result<Option<Vec<KeyRange>>> {
        self.cover_predicate()
            .map(|predicate| candidate_ranges(region, predicate, work).map_err(geometry_error))
            .transpose()
    }

    pub fn evaluate(
        self,
        value: &Location,
        region: &Geometry,
        prepared: Option<&PreparedGeometry>,
        work: &mut GeometryWork,
    ) -> Result<Option<Option<f64>>> {
        let distance = |work: &mut GeometryWork| match prepared {
            Some(prepared) => prepared.exact_distance_from(&value.geometry, work),
            None => predicates::distance(&value.geometry, region, work),
        };
        let exact = match self {
            Self::All => return Ok(Some(None)),
            Self::Topology(predicate) => match prepared {
                Some(prepared) => prepared.topology_from(&value.geometry, predicate, work),
                None => predicates::topology(&value.geometry, region, predicate, work),
            },
            Self::WithinDistance(radius_m) => {
                distance(work).map(|distance| distance.is_finite() && distance <= radius_m)
            }
            Self::Classification(expected) => {
                match (&value.geometry.coords, value.position_accuracy) {
                    (Coords::Point(point), Some(accuracy)) => {
                        match prepared {
                            Some(prepared) => prepared.classify_exact(*point, accuracy, work),
                            None => predicates::classify(*point, accuracy, region, work),
                        }
                        .map(|actual| {
                            actual
                                == match expected {
                                    Classification::Inside => "inside",
                                    Classification::Outside => "outside",
                                    Classification::Uncertain => "uncertain",
                                    Classification::Unknown => "unknown",
                                }
                        })
                    }
                    _ => return Ok(None),
                }
            }
            Self::Nearest { radius_m, reported_center } => {
                if value.position_accuracy.is_some() && !reported_center {
                    return Ok(None);
                }
                let distance = distance(work).map_err(geometry_error)?;
                return Ok(
                    (distance.is_finite() && radius_m.is_none_or(|radius| distance <= radius))
                        .then_some(Some(distance)),
                );
            }
        };
        Ok(exact.map_err(geometry_error)?.then_some(None))
    }

    pub fn validate_region(self, region: &Location) -> Result<()> {
        if matches!(self, Self::Nearest { .. }) && !matches!(region.geometry.coords, Coords::Point(_)) {
            return Err(invalid("Nearest requires a nonempty Point origin"));
        }
        Ok(())
    }
}

pub fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.spatial/invalid", message)
}

pub fn work_limit() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.spatial/work-limit",
        "Spatial read or build exceeds its bounded work allowance",
    )
}

pub fn geometry_error(error: rtdb_geometry::GeometryRefusal) -> Anomaly {
    if error.bound.as_ref().is_some_and(|bound| {
        matches!(
            bound.kind,
            rtdb_geometry::TierBound::WorkSteps | rtdb_geometry::TierBound::AllocatedBytes
        )
    }) {
        return Anomaly::new(
            AnomalyCategory::Unavailable,
            "rtdb.spatial/work-limit",
            error.to_string(),
        );
    }
    invalid(error.to_string())
}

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
    let [value, region, operation, bounds @ ..] = args else {
        return Err(invalid("A spatial expression requires a value, region and operation"));
    };
    if [value, region, operation].into_iter().any(is_null) {
        return Ok(Value::Null);
    }
    let (Value::Binary(value), Value::Binary(region), Value::Utf8(operation)) = (value, region, operation) else {
        return Err(invalid("Spatial expressions require binary geometry and a text operation name"));
    };
    let radius = bound(bounds.first())?;
    let after = bound(bounds.get(1))?;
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
    Err(Anomaly::unsupported("rtdb.spatial/unsupported", "Spatial helper not implemented for this representation"))
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::SpatialMatch,
            names: Nameable::named("spatial_match"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 3, pattern: TypePattern::Any },
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool)),
                kernel: Kernel::Elementwise(eval_spatial_match),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::SpatialDistance,
            names: Nameable::named("spatial_distance"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 3, pattern: TypePattern::Any },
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
