//! Exact predicates and metric evaluation under the caller's spatial work limits.
#[path = "evaluation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evaluation_step;
use evaluation_step as step;

use anyhow::Context;
use serde::{Deserialize, Serialize};

use crate::{GeometrySpace, Kind, predicates};

use super::operation::SpatialOperation;

/// Admitted operands preserve reported accuracy independently of geometry.
/// Storage adapters retain ownership of their prepared geometry and indexes.
pub enum Operand<'a> {
    Absent,
    Geometry(&'a crate::predicates::prepared::PreparedGeometry),
    Position(&'a crate::Position),
    Box(crate::predicates::BoxRegion),
    Circle {
        center: crate::Pos,
        radius_m: f64,
    },
}

pub enum SpatialResult {
    Boolean(bool),
    Distance(Option<f64>),
    Classification(crate::predicates::Classification),
}

impl From<SpatialResult> for serde_json::Value {
    fn from(value: SpatialResult) -> Self {
        match value {
            SpatialResult::Boolean(value) => value.into(),
            SpatialResult::Distance(value) => serde_json::json!(value),
            SpatialResult::Classification(value) => value.name().into(),
        }
    }
}

/// One evaluation contract for native execution and portable language bindings.
/// Admission, caching and execution allowances remain the caller's concerns.
pub fn evaluate(
    operation: SpatialOperation,
    space: &GeometrySpace,
    left: Operand<'_>,
    right: Operand<'_>,
    work: &mut crate::GeometryWork,
) -> Result<SpatialResult, crate::GeometryRefusal> {
    use SpatialOperation::*;
    space.validate_kernel()?;
    check_space(operation, space, [&left, &right])?;
    match operation {
        IsUnknown => unknown(left),
        _ if step::missing(matches!(left, Operand::Absent), matches!(right, Operand::Absent)) =>
            Ok(absent_result(operation.result())),
        CenterDistance => center_distance(space, left, right, work),
        Classify => classify(space, left, right, work),
        Distance | Intersects | Equals | Disjoint | CoveredBy | Covers | Contains | Within
        | Touches | Crosses | Overlaps => geometry_pair(operation, left, right, work),
    }
}

fn check_space(
    operation: SpatialOperation, space: &GeometrySpace, operands: [&Operand<'_>; 2],
) -> Result<(), crate::GeometryRefusal> {
    for operand in operands {
        let equal = match operand {
            Operand::Geometry(value) => Some(value.space == *space),
            Operand::Absent | Operand::Position(_) | Operand::Box(_) | Operand::Circle { .. } => None,
        };
        if !step::space_matches(equal) {
            return Err(crate::unsupported_space("Spatial operands require the declared coordinate space"));
        }
    }
    if !step::allowed_space(operation == SpatialOperation::IsUnknown, operation == SpatialOperation::Distance, space.is_ground()) {
        return Err(crate::unsupported_space("Ground topology and distance require explicit ground projection"));
    }
    Ok(())
}

fn unknown(left: Operand<'_>) -> Result<SpatialResult, crate::GeometryRefusal> {
    let subject = match left {
        Operand::Absent => step::Subject::Absent,
        Operand::Position(position) => step::Subject::Position(position.accuracy_m.is_some()),
        Operand::Geometry(_) => step::Subject::Geometry,
        Operand::Box(_) | Operand::Circle { .. } => step::Subject::Region,
    };
    step::unknown(subject).map(SpatialResult::Boolean)
        .ok_or_else(|| crate::invalid("Unknown requires geometry or position"))
}

fn absent_result(kind: super::operation::SpatialResultKind) -> SpatialResult {
    use super::operation::SpatialResultKind;
    match kind {
        SpatialResultKind::Boolean => SpatialResult::Boolean(false),
        SpatialResultKind::Distance => SpatialResult::Distance(None),
        SpatialResultKind::Classification => SpatialResult::Classification(predicates::Classification::Unknown),
    }
}

fn center(value: Operand<'_>) -> Result<crate::Pos, crate::GeometryRefusal> {
    match value {
        Operand::Position(position) => return Ok(position.point),
        Operand::Geometry(geometry) => {
            if let crate::Coords::Point(point) = geometry.coords { return Ok(point); }
        }
        Operand::Absent | Operand::Box(_) | Operand::Circle { .. } => {}
    }
    Err(crate::invalid("Center distance requires a Point or Position"))
}

fn center_distance(
    space: &GeometrySpace, left: Operand<'_>, right: Operand<'_>, work: &mut crate::GeometryWork,
) -> Result<SpatialResult, crate::GeometryRefusal> {
    let empty = |operand: &Operand<'_>| matches!(operand, Operand::Geometry(value) if value.is_empty());
    if !step::distance_defined(empty(&left), empty(&right)) { return Ok(SpatialResult::Distance(None)); }
    let (center, origin) = (center(left)?, center(right)?);
    work.charge(1)?;
    Ok(SpatialResult::Distance(Some(predicates::space_point_distance(space, center, origin)?)))
}

fn classify(
    space: &GeometrySpace, left: Operand<'_>, right: Operand<'_>, work: &mut crate::GeometryWork,
) -> Result<SpatialResult, crate::GeometryRefusal> {
    let Operand::Position(position) = left else {
        return Err(crate::invalid("Classification requires a Position"));
    };
    let state = match right {
        Operand::Geometry(area) => area.classify(position.point, position.accuracy_m, work)?,
        Operand::Box(bounds) => {
            require_wgs84(space, "Box classification requires WGS84 XY")?;
            predicates::classify_box(position.point, position.accuracy_m, bounds, work)?
        },
        Operand::Circle { center, radius_m } => {
            require_wgs84(space, "Circle classification requires WGS84 XY")?;
            predicates::classify_circle(
                position.point,
                position.accuracy_m,
                center,
                radius_m,
                work,
            )?
        },
        Operand::Absent | Operand::Position(_) => {
            return Err(crate::invalid("Classification requires a region"))
        },
    };
    Ok(SpatialResult::Classification(state))
}

fn require_wgs84(space: &GeometrySpace, message: &'static str) -> Result<(), crate::GeometryRefusal> {
    if *space != GeometrySpace::wgs84_xy() { return Err(crate::unsupported_space(message)); }
    Ok(())
}

fn geometry_pair(
    operation: SpatialOperation, left: Operand<'_>, right: Operand<'_>, work: &mut crate::GeometryWork,
) -> Result<SpatialResult, crate::GeometryRefusal> {
    use SpatialOperation::*;
    let (Operand::Geometry(left), Operand::Geometry(right)) = (left, right) else {
        return Err(crate::invalid("Spatial predicates require geometry operands"));
    };
    if operation == Distance {
        let distance = if step::distance_defined(left.is_empty(), right.is_empty()) {
            Some(left.distance(right, work)?)
        } else {
            None
        };
        return Ok(SpatialResult::Distance(distance));
    }
    Ok(SpatialResult::Boolean(left.topology(right, topology(operation)?, work)?))
}

fn topology(operation: SpatialOperation) -> Result<predicates::TopologyPredicate, crate::GeometryRefusal> {
    use predicates::TopologyPredicate as P;
    use SpatialOperation::*;
    match operation {
        Contains => Ok(P::Contains),
        Within => Ok(P::Within),
        Covers => Ok(P::Covers),
        CoveredBy => Ok(P::CoveredBy),
        Equals | Intersects | Disjoint | Touches | Crosses | Overlaps => symmetric(operation),
        Distance | CenterDistance | Classify | IsUnknown => Err(crate::invalid("Not a topology predicate")),
    }
}

fn symmetric(operation: SpatialOperation) -> Result<predicates::TopologyPredicate, crate::GeometryRefusal> {
    use predicates::TopologyPredicate as P;
    use SpatialOperation::*;
    match operation {
        Intersects => Ok(P::Intersects),
        Equals => Ok(P::Equals),
        Disjoint => Ok(P::Disjoint),
        Touches => Ok(P::Touches),
        Crosses => Ok(P::Crosses),
        Overlaps => Ok(P::Overlaps),
        Contains | Within | Covers | CoveredBy | Distance | CenterDistance | Classify | IsUnknown =>
            Err(crate::invalid("Not a topology predicate")),
    }
}

/// Owned portable inputs use the same admitted operands as native execution.
pub enum AdmittedOperand {
    Absent,
    Geometry(crate::predicates::prepared::PreparedGeometry),
    Position(crate::Position),
    Box(crate::predicates::BoxRegion),
    Circle {
        center: crate::Pos,
        radius_m: f64,
    },
}
impl AdmittedOperand {
    fn borrow(&self) -> Operand<'_> {
        match self {
            Self::Absent => Operand::Absent,
            Self::Geometry(value) => Operand::Geometry(value),
            Self::Position(value) => Operand::Position(value),
            Self::Box(value) => Operand::Box(*value),
            Self::Circle { center, radius_m } => Operand::Circle {
                center: *center,
                radius_m: *radius_m,
            },
        }
    }
}

pub fn admit_operand(
    value: &crate::Gv,
    space: &GeometrySpace,
    classification_region: bool,
    preparation: crate::predicates::prepared::Preparation,
    work: &mut crate::GeometryWork,
) -> anyhow::Result<AdmittedOperand> {
    use crate::{GeometryDeclaration, Gv, Size};
    let declaration = GeometryDeclaration { space: space.clone(), size: Size::Large };
    if matches!(value, Gv::Null) {
        return Ok(AdmittedOperand::Absent);
    }
    if value.get("point").is_some() {
        return Ok(AdmittedOperand::Position(
            crate::admit_position_with_work(value, &declaration, work)?,
        ));
    }
    if value.get("west").is_some() {
        return admit_box(value, space, classification_region, preparation, work);
    }
    if value.get("radius_m").is_some() {
        return admit_circle(value, &declaration, work);
    }
    let geometry = crate::admit_declared_with_work(value, &Kind::ALL, &declaration, work)?;
    Ok(AdmittedOperand::Geometry(
        crate::predicates::prepared::PreparedGeometry::new(geometry, preparation, work)?,
    ))
}

fn quantity(value: &crate::Gv, name: &str) -> anyhow::Result<f64> {
    let value = value
        .get(name)
        .and_then(crate::number)
        .context("A spatial quantity requires a finite number")?;
    anyhow::ensure!(
        value.is_finite(),
        "A spatial quantity requires a finite number"
    );
    Ok(value)
}

fn field_count(value: &crate::Gv) -> Option<usize> {
    if let crate::Gv::Object(fields) = value { Some(fields.len()) } else { None }
}

fn admit_box(
    value: &crate::Gv, space: &GeometrySpace, classification_region: bool,
    preparation: predicates::prepared::Preparation, work: &mut crate::GeometryWork,
) -> anyhow::Result<AdmittedOperand> {
    anyhow::ensure!(
        *space == GeometrySpace::wgs84_xy(),
        "Box bounds require WGS84 XY"
    );
    let bounds = crate::predicates::BoxRegion {
        west: quantity(value, "west")?,
        east: quantity(value, "east")?,
        south: quantity(value, "south")?,
        north: quantity(value, "north")?,
    };
    anyhow::ensure!(
        step::box_shape(
            field_count(value), bounds.west.abs() <= 180.0, bounds.east.abs() <= 180.0,
            bounds.south >= -90.0, bounds.north <= 90.0, bounds.south <= bounds.north,
        ),
        "A box requires WGS84 west, south, east and north bounds"
    );
    Ok(if classification_region {
        AdmittedOperand::Box(bounds)
    } else {
        work.charge(8)?;
        work.allocate(1024)?;
        AdmittedOperand::Geometry(crate::predicates::prepared::PreparedGeometry::new(
            bounds.geometry(),
            preparation,
            work,
        )?)
    })
}

fn admit_circle(
    value: &crate::Gv, declaration: &crate::GeometryDeclaration, work: &mut crate::GeometryWork,
) -> anyhow::Result<AdmittedOperand> {
    anyhow::ensure!(
        declaration.space == GeometrySpace::wgs84_xy(),
        "Circle regions require WGS84 XY"
    );
    anyhow::ensure!(
        step::circle_shape(field_count(value)),
        "A circle has center and radius_m"
    );
    let radius_m = quantity(value, "radius_m")?;
    anyhow::ensure!(radius_m >= 0.0, "A circle radius is non-negative metres");
    let center = crate::admit_declared_with_work(
        value.get("center").context("A circle requires a center")?,
        &[Kind::Point],
        declaration,
        work,
    )?;
    let crate::Coords::Point(center) = center.coords else {
        return Err(crate::invalid("A circle requires a non-empty center").into());
    };
    Ok(AdmittedOperand::Circle { center, radius_m })
}

/// A caller's work limits for one geometry request.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct GeometryLimits {
    pub steps: u32,
    pub allocated_bytes: u32,
}

impl GeometryLimits {
    pub fn start(limits: Option<Self>) -> crate::GeometryWork {
        limits.map_or_else(crate::GeometryWork::default, |limits| {
            crate::GeometryWork::with_limits(limits.steps as usize, limits.allocated_bytes as usize)
        })
    }
}

/// The reply wire of a geometry request: the value or the typed refusal,
/// and the work it used.
pub fn reply(
    result: Result<serde_json::Value, crate::GeometryRefusal>,
    usage: crate::GeometryWorkUsage,
) -> serde_json::Value {
    match result {
        Ok(value) => serde_json::json!({"value":value,"usage":usage}),
        Err(refusal) => serde_json::json!({"refusal": {
            "code": refusal.code,
            "message": refusal.message,
            "bound": refusal.bound.map(|bound| serde_json::json!({"kind": bound.kind.name(), "limit": bound.limit})),
        }, "usage":usage}),
    }
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[serde(deny_unknown_fields)]
pub struct SpatialEvaluation {
    pub operation: SpatialOperation,
    pub space: GeometrySpace,
    pub operands: Vec<serde_json::Value>,
    #[serde(default)]
    #[cfg_attr(feature = "bindings", ts(optional))]
    pub allowance: Option<GeometryLimits>,
}

/// Evaluate spatial predicates over admitted geometry or JSON operands.
pub fn evaluate_values(
    operation: SpatialOperation,
    space: &GeometrySpace,
    operands: &[crate::Gv],
    work: &mut crate::GeometryWork,
) -> anyhow::Result<SpatialResult> {
    require_arity(operation, operands.len())?;
    work.charge(1)?;
    if operands
        .iter()
        .any(|value| matches!(value, crate::Gv::Null))
    {
        return Ok(evaluate(
            operation,
            space,
            Operand::Absent,
            Operand::Absent,
            work,
        )?);
    }
    let first = operands.first().context("A spatial operation requires an operand")?;
    let left = admit_operand(first, space, false, operation.preparation(), work)?;
    let right = match operands.get(1) {
        Some(value) => admit_operand(
            value,
            space,
            operation == SpatialOperation::Classify,
            operation.preparation(),
            work,
        )?,
        None => AdmittedOperand::Absent,
    };
    Ok(evaluate(
        operation,
        space,
        left.borrow(),
        right.borrow(),
        work,
    )?)
}

fn require_arity(operation: SpatialOperation, count: usize) -> anyhow::Result<()> {
    anyhow::ensure!(
        step::arity(count, operation.arity()),
        "Native operation has an invalid number of operands"
    );
    Ok(())
}

/// Spatial SDK binding with the same operators as native reads.
pub fn invoke(request: serde_json::Value) -> anyhow::Result<serde_json::Value> {
    let request: SpatialEvaluation = serde_json::from_value(request)?;
    if let Err(refusal) = request.space.validate_kernel() {
        return Ok(reply(
            Err(refusal),
            crate::GeometryWork::with_limits(0, 0).usage(),
        ));
    }
    require_arity(request.operation, request.operands.len())?;
    let mut work = GeometryLimits::start(request.allowance);
    let value = work.scoped(|work| -> anyhow::Result<serde_json::Value> {
        let operands: Vec<_> = request.operands.iter().map(crate::Gv::from).collect();
        Ok(evaluate_values(request.operation, &request.space, &operands, work)?.into())
    });
    let value = value.map_err(
        |error| match error.downcast::<crate::GeometryRefusal>() {
            Ok(refusal) => refusal,
            Err(error) => crate::invalid(error),
        },
    );
    Ok(reply(value, work.usage()))
}

#[cfg(test)]
mod evaluation_tests {
    #[test]
    fn refusals_distinguish_space_from_geometry() -> anyhow::Result<()> {
        let reply = super::invoke(serde_json::json!({
            "space": crate::GeometrySpace::wgs84_xyz(), "operation": "intersects",
            "operands": [{"type":"Point", "coordinates":[0,0,0]}, {"type":"Point", "coordinates":[0,0,0]}]
        }))?;
        assert_eq!(reply["refusal"]["code"], "UnsupportedCoordinateSpace");
        let reply = super::invoke(serde_json::json!({
            "space": crate::GeometrySpace::wgs84_xy(), "operation": "distance",
            "operands": [{"type":"Point", "coordinates":[181,0]}, {"type":"Point", "coordinates":[0,0]}]
        }))?;
        assert_eq!(reply["refusal"]["code"], "InvalidGeometry");
        Ok(())
    }

    #[test]
    fn spatial_arity_preserves_explicit_absence() -> anyhow::Result<()> {
        assert_eq!(
            super::invoke(
                serde_json::json!({"space":crate::GeometrySpace::wgs84_xy(),"operation":"distance","operands":[null,null]})
            )?["value"],
            serde_json::Value::Null
        );
        assert_eq!(
            super::invoke(
                serde_json::json!({"space":crate::GeometrySpace::wgs84_xy(),"operation":"is_unknown","operands":[null]})
            )?["value"],
            serde_json::json!(true)
        );
        for request in [
            serde_json::json!({"space":crate::GeometrySpace::wgs84_xy(),"operation":"distance","operands":[null]}),
            serde_json::json!({"space":crate::GeometrySpace::wgs84_xy(),"operation":"is_unknown","operands":[null,null]}),
            serde_json::json!({"space":crate::GeometrySpace::wgs84_xy(),"operation":"intersects","operands":[]}),
            serde_json::json!({"space":crate::GeometrySpace::wgs84_xy(),"operation":"intersects","operands":[{"type":"Point","coordinates":[0,0,1]},null],"fallback":true}),
        ] {
            assert!(super::invoke(request).is_err());
        }
        Ok(())
    }
}
