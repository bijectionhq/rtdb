//! Exact predicates and metric evaluation under the caller's spatial work limits.
#[path = "evaluation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evaluation_step;
use evaluation_step as step;
#[path = "evaluation_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evaluation_w29_step;
use evaluation_w29_step::{OperandShape, box_pair, exact_box, meeting_answer, operand_shape};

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
            Operand::Box(_) => Some(*space == GeometrySpace::wgs84_xy()),
            Operand::Absent | Operand::Position(_) | Operand::Circle { .. } => None,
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
    use predicates::box_relation::{box_covers, box_intersects};
    let answer = match (operation, &left, &right) {
        (Intersects | Disjoint, Operand::Geometry(shape), Operand::Box(area))
        | (Intersects | Disjoint, Operand::Box(area), Operand::Geometry(shape)) =>
            meeting_answer(box_intersects(shape, *area, work)?, operation == Disjoint),
        (CoveredBy, Operand::Geometry(shape), Operand::Box(area))
        | (Covers, Operand::Box(area), Operand::Geometry(shape)) => box_covers(shape, *area, work)?,
        (Intersects | Disjoint, Operand::Box(a), Operand::Box(b)) =>
            meeting_answer(a.meets_box(*b, work)?, operation == Disjoint),
        (CoveredBy, Operand::Box(a), Operand::Box(b)) | (Covers, Operand::Box(b), Operand::Box(a)) =>
            b.covers_box(*a, work)?,
        _ => return geometry_operands(operation, left, right, work),
    };
    Ok(SpatialResult::Boolean(answer))
}

fn geometry_operands(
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
    exact_region: bool,
    preparation: crate::predicates::prepared::Preparation,
    work: &mut crate::GeometryWork,
) -> Result<AdmittedOperand, crate::GeometryRefusal> {
    use crate::{GeometryDeclaration, Gv, Size};
    let declaration = GeometryDeclaration { space: space.clone(), size: Size::Large };
    let shape = operand_shape(
        matches!(value, Gv::Null), value.get("point").is_some(), value.get("west").is_some(), value.get("radius_m").is_some(),
    );
    Ok(match shape {
        OperandShape::Absent => AdmittedOperand::Absent,
        OperandShape::Position => AdmittedOperand::Position(crate::admit_position_with_work(value, &declaration, work)?),
        OperandShape::Box => admit_box(value, space, exact_region, preparation, work)?,
        OperandShape::Circle => admit_circle(value, &declaration, work)?,
        OperandShape::Geometry => {
            let geometry = crate::admit_declared_with_work(value, &Kind::ALL, &declaration, work)?;
            AdmittedOperand::Geometry(crate::predicates::prepared::PreparedGeometry::new(geometry, preparation, work)?)
        }
    })
}

fn quantity(value: &crate::Gv, name: &str) -> Result<f64, crate::GeometryRefusal> {
    value
        .get(name)
        .and_then(crate::number)
        .filter(|number| number.is_finite())
        .ok_or_else(|| crate::invalid("A spatial quantity requires a finite number"))
}

fn field_count(value: &crate::Gv) -> Option<usize> {
    if let crate::Gv::Object(fields) = value { Some(fields.len()) } else { None }
}

impl predicates::BoxRegion {
    /// Index probes and expressions admit the same WGS84 bounds. The west
    /// meridian may follow the east when the region crosses the date line.
    pub fn admitted(self) -> Option<Self> {
        self.admit_fields(Some(4))
    }

    fn admit_fields(self, fields: Option<usize>) -> Option<Self> {
        step::box_shape(
            fields, self.west.abs() <= 180.0, self.east.abs() <= 180.0,
            self.south >= -90.0, self.north <= 90.0, self.south <= self.north,
        ).then_some(self)
    }
}

/// Admit the same closed WGS84 bounds for index selection and residual evaluation.
pub fn box_region(value: &crate::Gv) -> Result<predicates::BoxRegion, crate::GeometryRefusal> {
    predicates::BoxRegion {
        west: quantity(value, "west")?,
        east: quantity(value, "east")?,
        south: quantity(value, "south")?,
        north: quantity(value, "north")?,
    }.admit_fields(field_count(value)).ok_or_else(|| crate::invalid("A box requires WGS84 west, south, east and north bounds"))
}

fn admit_box(
    value: &crate::Gv, space: &GeometrySpace, exact_region: bool,
    preparation: predicates::prepared::Preparation, work: &mut crate::GeometryWork,
) -> Result<AdmittedOperand, crate::GeometryRefusal> {
    if *space != GeometrySpace::wgs84_xy() {
        return Err(crate::invalid("Box bounds require WGS84 XY"));
    }
    let bounds = box_region(value)?;
    Ok(if exact_region {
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
) -> Result<AdmittedOperand, crate::GeometryRefusal> {
    if declaration.space != GeometrySpace::wgs84_xy() {
        return Err(crate::invalid("Circle regions require WGS84 XY"));
    }
    if !step::circle_shape(field_count(value)) {
        return Err(crate::invalid("A circle has center and radius_m"));
    }
    let radius_m = quantity(value, "radius_m")?;
    if radius_m < 0.0 {
        return Err(crate::invalid("A circle radius is non-negative metres"));
    }
    let center = crate::admit_declared_with_work(
        value.get("center").ok_or_else(|| crate::invalid("A circle requires a center"))?,
        &[Kind::Point],
        declaration,
        work,
    )?;
    let crate::Coords::Point(center) = center.coords else {
        return Err(crate::invalid("A circle requires a non-empty center"));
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
) -> Result<SpatialResult, crate::GeometryRefusal> {
    require_arity(operation, operands.len())?;
    work.charge(1)?;
    if operands
        .iter()
        .any(|value| matches!(value, crate::Gv::Null))
    {
        return evaluate(operation, space, Operand::Absent, Operand::Absent, work);
    }
    let first = operands.first().ok_or_else(|| crate::invalid("A spatial operation requires an operand"))?;
    let (left_box, right_box) = exact_boxes(operation, first, operands.get(1));
    let left = admit_operand(first, space, left_box, operation.preparation(), work)?;
    let right = match operands.get(1) {
        Some(value) => admit_operand(
            value,
            space,
            right_box,
            operation.preparation(),
            work,
        )?,
        None => AdmittedOperand::Absent,
    };
    evaluate(operation, space, left.borrow(), right.borrow(), work)
}

/// Which of the operands keep their box.
/// A region used as a box keeps its parallels, including on the converse path.
/// Other operations on a box explicitly request its polygonal representation.
fn exact_boxes(operation: SpatialOperation, first: &crate::Gv, second: Option<&crate::Gv>) -> (bool, bool) {
    use SpatialOperation::{Classify, CoveredBy, Covers, Disjoint, Intersects};
    let pair = box_pair(first.get("west").is_some(), second.map(|value| value.get("west").is_some()));
    (
        exact_box(matches!(operation, Intersects | Disjoint | Covers), pair, operation == CoveredBy),
        exact_box(matches!(operation, Intersects | Disjoint | CoveredBy | Classify), pair, operation == Covers),
    )
}

fn require_arity(operation: SpatialOperation, count: usize) -> Result<(), crate::GeometryRefusal> {
    if !step::arity(count, operation.arity()) {
        return Err(crate::invalid("Native operation has an invalid number of operands"));
    }
    Ok(())
}

/// Spatial SDK binding with the same operators as native reads.
pub fn invoke(request: serde_json::Value) -> Result<serde_json::Value, crate::GeometryRefusal> {
    let request: SpatialEvaluation = serde_json::from_value(request).map_err(crate::invalid)?;
    if let Err(refusal) = request.space.validate_kernel() {
        return Ok(reply(
            Err(refusal),
            crate::GeometryWork::with_limits(0, 0).usage(),
        ));
    }
    require_arity(request.operation, request.operands.len())?;
    let mut work = GeometryLimits::start(request.allowance);
    let value = work.scoped(|work| {
        let operands: Vec<_> = request.operands.iter().map(crate::Gv::from).collect();
        evaluate_values(request.operation, &request.space, &operands, work).map(serde_json::Value::from)
    });
    Ok(reply(value, work.usage()))
}

#[cfg(test)]
mod evaluation_tests {
    #[test]
    fn exact_boxes_keep_parallels_poles_and_both_names_of_the_seam() -> anyhow::Result<()> {
        use super::{SpatialOperation::*, evaluate_values};
        use crate::{GeometrySpace, GeometryWork, Gv};
        use serde_json::json;
        let area = |west: f64, south: f64, east: f64, north: f64|
            Gv::from(&json!({"west":west,"south":south,"east":east,"north":north}));
        let point = |x: f64, y: f64| Gv::from(&json!({"type":"Point","coordinates":[x,y]}));
        for (shape, region, meets, within) in [
            (point(0.25, 60.), area(0.,60.,90.,70.), true, true),
            (point(-180., 0.), area(170.,-1.,180.,1.), true, true),
            (point(-123., 90.), area(10.,80.,20.,90.), true, true),
            (point(0., 0.), area(170.,-10.,-170.,10.), false, false),
            (area(-180.,0.,-180.,1.), area(170.,0.,180.,1.), true, true),
            (area(-12.,80.,-5.,90.), area(10.,80.,20.,90.), true, false),
            (Gv::from(&json!({"type":"Polygon","coordinates":[[[100.,70.],[110.,70.],[110.,75.],[100.,75.],[100.,70.]]]})),
                area(104.,75.02,106.,76.), true, false),
        ] {
            for (op, expected) in [(Intersects, meets), (Disjoint, !meets), (CoveredBy, within)] {
                for (operation, operands) in [
                    (op, [shape.clone(), region.clone()]),
                    (op.transposed().unwrap(), [region.clone(), shape.clone()]),
                ] {
                    let result = evaluate_values(operation, &GeometrySpace::wgs84_xy(), &operands, &mut GeometryWork::default())?;
                    assert!(matches!(result, super::SpatialResult::Boolean(actual) if actual == expected));
                }
            }
        }
        Ok(())
    }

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
            assert_eq!(super::invoke(request).unwrap_err().code, crate::GeometryRefusalCode::InvalidGeometry);
        }
        Ok(())
    }

    #[test]
    fn spatial_work_refusals_keep_the_bound_in_the_reply() -> anyhow::Result<()> {
        let reply = super::invoke(serde_json::json!({
            "space": crate::GeometrySpace::wgs84_xy(), "operation": "distance",
            "operands": [null, null], "allowance": {"steps": 0, "allocated_bytes": 64}
        }))?;
        assert_eq!(reply["refusal"]["code"], "SpatialWorkLimit");
        assert_eq!(reply["refusal"]["bound"], serde_json::json!({"kind": "geometry_work_steps", "limit": 0}));
        assert_eq!(reply["usage"]["steps"], 0);
        Ok(())
    }
}
