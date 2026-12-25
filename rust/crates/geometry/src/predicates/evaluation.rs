//! Exact predicates and metric evaluation under the caller's spatial work limits.
use anyhow::Context;
use serde::{Deserialize, Serialize};

use crate::{GeometrySpace, Kind};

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
    use crate::{
        predicates,
        Coords,
    };
    use SpatialOperation::*;
    space.validate_kernel()?;
    for operand in [&left, &right] {
        if let Operand::Geometry(value) = operand
            && value.space != *space
        {
            return Err(crate::unsupported_space(
                "Spatial operands require the declared coordinate space",
            ));
        }
    }
    if !matches!(operation, IsUnknown | Distance) && !space.is_ground() {
        return Err(crate::unsupported_space(
            "Ground topology and distance require explicit ground projection",
        ));
    }

    if operation == IsUnknown {
        return Ok(SpatialResult::Boolean(match left {
            Operand::Absent => true,
            Operand::Position(position) => position.accuracy_m.is_none(),
            Operand::Geometry(_) => false,
            Operand::Box(_) | Operand::Circle { .. } => {
                return Err(crate::invalid("Unknown requires geometry or position"));
            },
        }));
    }
    if matches!(left, Operand::Absent) || matches!(right, Operand::Absent) {
        return Ok(match operation {
            Classify => SpatialResult::Classification(predicates::Classification::Unknown),
            Distance | CenterDistance => SpatialResult::Distance(None),
            Intersects | Equals | Disjoint | CoveredBy | Covers | Contains | Within | Touches
            | Crosses | Overlaps => SpatialResult::Boolean(false),
            IsUnknown => return Err(crate::invalid("Unknown requires geometry or position")),
        });
    }
    if operation == CenterDistance {
        if matches!(left, Operand::Geometry(value) if value.is_empty())
            || matches!(right, Operand::Geometry(value) if value.is_empty())
        {
            return Ok(SpatialResult::Distance(None));
        }
        let center = |value| match value {
            Operand::Position(position) => Ok(position.point),
            Operand::Geometry(geometry) => match geometry.coords {
                Coords::Point(point) => Ok(point),
                _ => Err(crate::invalid(
                    "Center distance requires a Point or Position",
                )),
            },
            Operand::Absent | Operand::Box(_) | Operand::Circle { .. } => Err(crate::invalid(
                "Center distance requires a Point or Position",
            )),
        };
        let (center, origin) = (center(left)?, center(right)?);
        work.charge(1)?;
        return Ok(SpatialResult::Distance(Some(
            predicates::space_point_distance(space, center, origin)?,
        )));
    }
    if operation == Classify {
        let Operand::Position(position) = left else {
            return Err(crate::invalid("Classification requires a Position"));
        };
        let state = match right {
            Operand::Geometry(area) => area.classify(position.point, position.accuracy_m, work)?,
            Operand::Box(bounds) => {
                if *space != GeometrySpace::wgs84_xy() {
                    return Err(crate::unsupported_space(
                        "Box classification requires WGS84 XY",
                    ));
                }
                predicates::classify_box(position.point, position.accuracy_m, bounds, work)?
            },
            Operand::Circle { center, radius_m } => {
                if *space != GeometrySpace::wgs84_xy() {
                    return Err(crate::unsupported_space(
                        "Circle classification requires WGS84 XY",
                    ));
                }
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
        return Ok(SpatialResult::Classification(state));
    }
    let (Operand::Geometry(left), Operand::Geometry(right)) = (left, right) else {
        return Err(crate::invalid(
            "Spatial predicates require geometry operands",
        ));
    };
    Ok(match operation {
        Intersects | Equals | Disjoint | CoveredBy | Covers | Contains | Within | Touches
        | Crosses | Overlaps => {
            use predicates::TopologyPredicate as P;
            let predicate = match operation {
                Intersects => P::Intersects,
                Equals => P::Equals,
                Disjoint => P::Disjoint,
                CoveredBy => P::CoveredBy,
                Covers => P::Covers,
                Contains => P::Contains,
                Within => P::Within,
                Touches => P::Touches,
                Crosses => P::Crosses,
                Overlaps => P::Overlaps,
                Distance | CenterDistance | Classify | IsUnknown => {
                    return Err(crate::invalid("Not a topology predicate"));
                },
            };
            SpatialResult::Boolean(left.topology(right, predicate, work)?)
        },
        Distance => SpatialResult::Distance(if left.is_empty() || right.is_empty() {
            None
        } else {
            Some(left.distance(right, work)?)
        }),
        Classify | CenterDistance | IsUnknown => {
            return Err(crate::invalid("Not a predicate of two geometries"));
        },
    })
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
    use crate::{
        Coords,
        GeometryDeclaration,
        Gv,
        Size,
    };
    let declaration = GeometryDeclaration {
        space: space.clone(),
        size: Size::Large,
    };
    let number = |name: &str| -> anyhow::Result<f64> {
        let value = value
            .get(name)
            .and_then(crate::number)
            .context("A spatial quantity requires a finite number")?;
        anyhow::ensure!(
            value.is_finite(),
            "A spatial quantity requires a finite number"
        );
        Ok(value)
    };
    if matches!(value, Gv::Null) {
        return Ok(AdmittedOperand::Absent);
    }
    if value.get("point").is_some() {
        return Ok(AdmittedOperand::Position(
            crate::admit_position_with_work(value, &declaration, work)?,
        ));
    }
    if value.get("west").is_some() {
        anyhow::ensure!(
            *space == GeometrySpace::wgs84_xy(),
            "Box bounds require WGS84 XY"
        );
        let bounds = crate::predicates::BoxRegion {
            west: number("west")?,
            east: number("east")?,
            south: number("south")?,
            north: number("north")?,
        };
        anyhow::ensure!(
            matches!(value, Gv::Object(fields) if fields.len() == 4)
                && bounds.west.abs() <= 180.0
                && bounds.east.abs() <= 180.0
                && bounds.south >= -90.0
                && bounds.north <= 90.0
                && bounds.south <= bounds.north,
            "A box requires WGS84 west, south, east and north bounds"
        );
        return Ok(if classification_region {
            AdmittedOperand::Box(bounds)
        } else {
            work.charge(8)?;
            work.allocate(1024)?;
            AdmittedOperand::Geometry(crate::predicates::prepared::PreparedGeometry::new(
                bounds.geometry(),
                preparation,
                work,
            )?)
        });
    }
    if value.get("radius_m").is_some() {
        anyhow::ensure!(
            *space == GeometrySpace::wgs84_xy(),
            "Circle regions require WGS84 XY"
        );
        anyhow::ensure!(
            matches!(value, Gv::Object(fields) if fields.len() == 2),
            "A circle has center and radius_m"
        );
        let radius_m = number("radius_m")?;
        anyhow::ensure!(radius_m >= 0.0, "A circle radius is non-negative metres");
        let center = crate::admit_declared_with_work(
            value.get("center").context("A circle requires a center")?,
            &[Kind::Point],
            &declaration,
            work,
        )?;
        let Coords::Point(center) = center.coords else {
            return Err(crate::invalid("A circle requires a non-empty center").into());
        };
        return Ok(AdmittedOperand::Circle { center, radius_m });
    }
    let geometry = crate::admit_declared_with_work(value, &Kind::ALL, &declaration, work)?;
    Ok(AdmittedOperand::Geometry(
        crate::predicates::prepared::PreparedGeometry::new(geometry, preparation, work)?,
    ))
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
        count == operation.arity(),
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
