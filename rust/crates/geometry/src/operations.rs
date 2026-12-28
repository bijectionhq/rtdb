//! Mathematical geometry operations, their parameters and pure kernels.
//! Logical row contracts and execution placement belong to query semantics.
use std::collections::BTreeMap;

#[path = "operation_space_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operation_space_step;
use operation_space_step::SpaceRule;

#[path = "operations_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operations_step;
use operations_step::PureKernel;

#[path = "operations_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operations_w29_step;
use operations_w29_step::SpaceRefusal;

use serde::{
    Deserialize,
    Deserializer,
    Serialize,
};

use crate::{
    admission_step,
    measure::Measurement,
    CoordinateFrame,
    Dimensions,
    Geometry, GeometryRefusal, GeometrySpace, GeometryWork,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum BufferCap {
    Round,
    Square,
    Flat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum BufferJoin {
    Round,
    Mitre,
    Bevel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum Overlay {
    Intersection,
    Union,
    Difference,
    SymmetricDifference,
}

/// Nearest offset of an admitted XY operand, in metres.
/// The identity cases preserve the admitted input. New boundaries pass large-tier admission.
pub fn buffer(
    of: &Geometry, metres: f64, max_deviation_m: f64, work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    of.space.validate_kernel()?;
    if !of.space.is_ground() {
        return Err(crate::unsupported_space("a buffer is defined on XY positions"));
    }
    if !crate::measurement_step::deviation(max_deviation_m.is_finite(), max_deviation_m >= 0.0) {
        return Err(crate::invalid("A deviation bound is finite and non-negative metres"));
    }
    let (result, deviation, _) = crate::offset::buffer(
        &of.space, of, metres, max_deviation_m, crate::generator::generator_step::Side::Nearest, work,
    )?;
    if deviation > max_deviation_m {
        return Err(crate::offset::bound_refusal("the buffer exceeds its deviation bound"));
    }
    Ok(result)
}

/// Overlay admitted XY operands in one space, dissolving shared interior boundaries.
pub fn overlay(
    a: &Geometry, b: &Geometry, operation: Overlay, work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    use crate::overlay::Overlay as Kernel;

    a.space.validate_kernel()?;
    if a.space != b.space || !a.space.is_ground() {
        return Err(crate::unsupported_space("an overlay requires one XY space"));
    }
    let kernel = match operation {
        Overlay::Intersection => Kernel::Intersection,
        Overlay::Union => Kernel::Union,
        Overlay::Difference => Kernel::Difference,
        Overlay::SymmetricDifference => Kernel::SymmetricDifference,
    };
    work.scoped(|work| {
        let (value, deviation, _) = crate::overlay::overlay(&a.space, a, b, kernel, work)?;
        if deviation > a.space.numerics.distance_absolute_m.get() {
            return Err(crate::offset::bound_refusal("the overlay exceeds the space's rounding bound"));
        }
        crate::overlay::construct(&a.space, value, work)
    })
}

/// Topological boundary of an admitted XY operand, admitted at the large tier.
pub fn boundary(
    of: &Geometry, work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    of.space.validate_kernel()?;
    if !of.space.is_ground() {
        return Err(crate::unsupported_space("a boundary is defined on XY positions"));
    }
    work.scoped(|work| {
        let (result, rounding, _) = crate::generator::boundary(&of.space, of, work)?;
        if rounding > of.space.numerics.distance_absolute_m.get() {
            return Err(crate::offset::bound_refusal("the boundary exceeds the space's rounding bound"));
        }
        Ok(result)
    })
}

pub use crate::hull::convex_hull;
pub use crate::linear::{line_interpolate_point, line_locate_point};
pub use crate::predicates::{relate, relate_pattern};
pub use crate::surface::point_on_surface;

/// Finite binary64 constants normalize signed zero at semantic admission.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(transparent)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct Finite(f64);
impl Eq for Finite {}
impl Finite {
    pub fn get(self) -> f64 {
        self.0
    }
}
impl TryFrom<f64> for Finite {
    type Error = String;

    fn try_from(value: f64) -> Result<Self, String> {
        crate::measurement_step::canonical_finite(value.to_bits())
            .map(|bits| Self(f64::from_bits(bits)))
            .ok_or_else(|| "A numerical constant is finite".into())
    }
}
impl<'de> Deserialize<'de> for Finite {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let number = serde_json::Number::deserialize(deserializer)?;
        let value = number
            .as_f64()
            .ok_or_else(|| serde::de::Error::custom("A numerical constant is finite"))?;
        Self::try_from(value).map_err(serde::de::Error::custom)
    }
}

/// An explicit coordinate map and its mathematical domain. Resource names are
/// logical operands: their content changes the map; installation paths do not.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct CoordinateMap {
    pub pipeline: String,
    pub resources: BTreeMap<String, String>,
    pub source_extent: Option<[Finite; 4]>,
    pub target_extent: Option<[Finite; 4]>,
}

impl CoordinateMap {
    pub fn validate(&self) -> Result<(), String> {
        self.validate_pipeline()?;
        self.validate_resources()?;
        self.validate_extents()
    }

    fn validate_pipeline(&self) -> Result<(), String> {
        if !operations_step::pipeline_length(self.pipeline.len(), self.pipeline.trim().is_empty())
            || self.pipeline.chars().any(char::is_control)
        {
            return Err("A coordinate map requires a bounded explicit operation".into());
        }
        Ok(())
    }

    fn validate_resources(&self) -> Result<(), String> {
        if !operations_step::resource_count(self.resources.len())
            || self.resources.iter().any(|(name, digest)| {
                !admission_step::resource_name(name.as_bytes())
                    || !admission_step::resource_digest(digest.as_bytes())
            })
        {
            return Err("Coordinate map resources require names and exact SHA-256 content".into());
        }
        Ok(())
    }

    fn validate_extents(&self) -> Result<(), String> {
        for extent in [&self.source_extent, &self.target_extent]
            .into_iter()
            .flatten()
        {
            if !operations_step::increasing_extent(
                extent[0].get() >= extent[2].get(),
                extent[1].get() >= extent[3].get(),
            ) {
                return Err("A coordinate map extent has increasing coordinate bounds".into());
            }
        }
        Ok(())
    }
}

/// Operand roles and result domains also generate the SDK authoring surface.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum GeometryOperand {
    Geometry,
    Point,
    Metres,
}

impl GeometryOperand {
    /// Operand domains drive literal admission and logical typing alike.
    pub fn geometry_kinds(self) -> Option<&'static [crate::Kind]> {
        match self {
            Self::Geometry => Some(&crate::Kind::ALL),
            Self::Point => Some(&[crate::Kind::Point]),
            Self::Metres => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum GeometryResult {
    Geometry,
    Same,
    Point,
    Polygons,
    Number,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct GeometryOperatorDescription {
    pub id: &'static str,
    pub operands: &'static [GeometryOperand],
    pub result: GeometryResult,
}

macro_rules! geometry_operations {
    ($( $( #[$attribute:meta] )* $variant:ident $( { $($field:ident: $field_type:ty),* $(,)? } )? =>
        ($id:literal, [$($operand:ident),*], $result:ident,
         $space_rule:ident, $kernel:expr) ),* $(,)?) => {
        /// Mathematical parameters are independent of libraries and work policy.
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(tag = "kind", deny_unknown_fields)]
        #[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
        pub enum GeometryOperation {
            $( $( #[$attribute] )* #[serde(rename = $id)] $variant $( { $($field: $field_type),* } )? ),*
        }
        pub const GEOMETRY_OPERATORS: &[GeometryOperatorDescription] = &[
            $( GeometryOperatorDescription {
                id: $id,
                operands: &[$(GeometryOperand::$operand),*],
                result: GeometryResult::$result,
            } ),*
        ];
        impl GeometryOperation {
            pub fn description(&self) -> GeometryOperatorDescription {
                match self {
                    $( Self::$variant $( { $($field: _),* } )? => GeometryOperatorDescription {
                        id: $id,
                        operands: &[$(GeometryOperand::$operand),*],
                        result: GeometryResult::$result,
                    } ),*
                }
            }
            pub fn arity(&self) -> usize { self.description().operands.len() }
            fn space_rule(&self) -> SpaceRule {
                match self {
                    $(Self::$variant $( { $($field: _),* } )? => SpaceRule::$space_rule),*
                }
            }
            fn pure_kernel(&self) -> Option<PureKernel<Measurement>> {
                match self { $(Self::$variant $( { $($field: _),* } )? => $kernel),* }
            }

        }
    };
}

geometry_operations! {
    Buffer { cap: BufferCap, join: BufferJoin, quadrant_segments: u16 } => ("buffer", [Geometry, Metres], Polygons, Xy, None),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Simplify => ("simplify", [Geometry, Metres], Same, Xy, None),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Centroid => ("centroid", [Geometry], Point, Xy, Some(PureKernel::Centroid)),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Standardize => ("standardize", [Geometry], Same, Preserve, Some(PureKernel::Standardize)),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    ConvexHull => ("convex_hull", [Geometry], Geometry, Xy, None),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Boundary => ("boundary", [Geometry], Geometry, Xy, None),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Area => ("area", [Geometry], Number, Xy, Some(PureKernel::Measure(Measurement::Area))),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Length => ("length", [Geometry], Number, Xy, Some(PureKernel::Measure(Measurement::Length))),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Perimeter => ("perimeter", [Geometry], Number, Xy, Some(PureKernel::Measure(Measurement::Perimeter))),
    Overlay { operation: Overlay } => ("overlay", [Geometry, Geometry], Geometry, Xy, None),
    Transform { target: GeometrySpace, mapping: CoordinateMap } => ("transform", [Geometry], Same, Preserve, None),
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    GroundProjection => ("ground_projection", [Geometry], Geometry, Xyz, Some(PureKernel::GroundProjection)),
    Affine3d { matrix: [[Finite; 4]; 3] } => ("affine_3d", [Geometry], Same, CartesianXyz, Some(PureKernel::Affine3d)),
    Destination { bearing_degrees: Finite, distance_m: Finite } => ("destination", [Point], Point, Wgs84Xy, Some(PureKernel::Destination)),
}

fn told(refusal: SpaceRefusal) -> &'static str {
    match refusal {
        SpaceRefusal::Ground => "Planar and surface operations require explicit ground projection",
        SpaceRefusal::Sphere => "A spherical destination requires a WGS84 frame",
        SpaceRefusal::Height => "Height operations require declared XYZ geometry",
        SpaceRefusal::Affine => "Affine geometry requires a Cartesian frame",
    }
}

/// The declared target of a transformation out of `space`.
fn mapped_space(space: &GeometrySpace, target: &GeometrySpace, mapping: &CoordinateMap) -> Result<GeometrySpace, String> {
    mapping.validate()?;
    target.validate()?;
    if space.dimensions != target.dimensions {
        return Err(
            "Coordinate transformation preserves dimensions; ground projection and \
             vertical conversion are explicit"
                .into(),
        );
    }
    Ok(target.clone())
}

fn no_kernel() -> crate::GeometryRefusal {
    crate::invalid("No pure kernel for the declared geometry operation")
}

impl GeometryOperation {
    /// Mathematical parameter and coordinate-space validation is independent
    /// of the implementation selected to execute this operation.
    pub fn output_space(&self, space: &GeometrySpace) -> Result<GeometrySpace, String> {
        space.validate()?;
        self.admit_space(space)?;
        self.validate_parameters()?;
        if let Self::Transform { target, mapping } = self {
            return mapped_space(space, target, mapping);
        }
        let mut output = space.clone();
        if matches!(self, Self::GroundProjection) {
            output.dimensions = Dimensions::Xy;
        }
        Ok(output)
    }

    fn admit_space(&self, space: &GeometrySpace) -> Result<(), String> {
        let refusal = operations_w29_step::space_refusal(
            self.space_rule(),
            space.is_ground(),
            space.frame == CoordinateFrame::Wgs84,
            matches!(space.dimensions, Dimensions::Xyz { .. }),
            matches!(space.frame, CoordinateFrame::Cartesian { .. }),
        );
        refusal.map_or(Ok(()), |refusal| Err(told(refusal).into()))
    }

    fn validate_parameters(&self) -> Result<(), String> {
        match self {
            Self::Destination { distance_m, .. }
                if !operations_step::destination_distance(
                    distance_m.get() < 0.0,
                    distance_m.get() > crate::predicates::MAX_POINT_DISTANCE_METRES,
                ) => Err("Destination distance is zero to half a meridian".into()),
            Self::Buffer { quadrant_segments, .. } if !operations_step::quadrants(*quadrant_segments) => {
                Err("Buffer quadrants require between one and 64 segments".into())
            }
            _ => Ok(()),
        }
    }

    pub fn supports_pure_kernel(&self, space: &GeometrySpace) -> bool {
        self.output_space(space).is_ok()
            && space.validate_kernel().is_ok()
            && operations_step::kernel_dimension(self.pure_kernel(), space.is_ground())
    }

    pub fn evaluate_pure(
        &self,
        value: crate::Geometry,
        work: &mut crate::GeometryWork,
    ) -> Result<KernelResult, crate::GeometryRefusal> {
        self.output_space(&value.space)
            .map_err(crate::unsupported_space)?;
        if !self.supports_pure_kernel(&value.space) {
            return Err(no_kernel());
        }
        self.run_kernel(value, work)
    }

    fn run_kernel(&self, value: crate::Geometry, work: &mut crate::GeometryWork) -> Result<KernelResult, crate::GeometryRefusal> {
        let geometry = match self.pure_kernel() {
            Some(PureKernel::Measure(measurement)) => {
                return crate::measure::measure(&value, measurement, work).map(KernelResult::Number);
            }
            Some(PureKernel::GroundProjection) => value.ground_projection(work),
            Some(PureKernel::Centroid) => crate::centroid::centroid(&value, work),
            Some(PureKernel::Standardize) => crate::standardize::standardize(value, work),
            Some(PureKernel::Affine3d) => self.run_affine(value, work),
            Some(PureKernel::Destination) => self.run_destination(value, work),
            None => Err(no_kernel()),
        };
        geometry.map(KernelResult::Geometry)
    }

    fn run_affine(&self, value: crate::Geometry, work: &mut crate::GeometryWork) -> Result<crate::Geometry, crate::GeometryRefusal> {
        let Self::Affine3d { matrix } = self else { return Err(no_kernel()) };
        crate::affine::apply(value, matrix, work)
    }

    fn run_destination(&self, value: crate::Geometry, work: &mut crate::GeometryWork) -> Result<crate::Geometry, crate::GeometryRefusal> {
        let Self::Destination { bearing_degrees, distance_m } = self else { return Err(no_kernel()) };
        crate::construction::destination(value, bearing_degrees.get(), distance_m.get(), work)
    }
}

/// Carrier adapters preserve the scalar's analyzed result domain.
pub enum KernelResult {
    Geometry(crate::Geometry),
    Number(f64),
}

#[cfg(test)]
#[test]
fn direct_construction_checks_spaces_and_spends_the_supplied_allowance() {
    use crate::{Coords, GeometryRefusalCode, Kind};

    let point = Geometry::new(Kind::Point, Coords::Point([1., 2.]), GeometrySpace::wgs84_xy());
    let sphere = Geometry::new(Kind::Point, Coords::Point([1., 2.]), GeometrySpace::wgs84_sphere(6_371_000.).unwrap());
    let mut work = GeometryWork::default();
    assert_eq!(overlay(&point, &sphere, Overlay::Union, &mut work).unwrap_err().code,
        GeometryRefusalCode::UnsupportedCoordinateSpace);
    assert!(buffer(&point, 10., f64::NAN, &mut work).is_err());
    let mut invalid = point.clone();
    invalid.space.segments = crate::SegmentModel::CoordinateLinear;
    assert_eq!(buffer(&invalid, 0., 0., &mut work).unwrap_err().code,
        GeometryRefusalCode::UnsupportedCoordinateSpace);
    assert_eq!(overlay(&invalid, &invalid, Overlay::Difference, &mut work).unwrap_err().code,
        GeometryRefusalCode::UnsupportedCoordinateSpace);
    assert_eq!(boundary(&invalid, &mut work).unwrap_err().code,
        GeometryRefusalCode::UnsupportedCoordinateSpace);
    let elevated = Geometry::new(Kind::Point, Coords::Point([1., 2.]), GeometrySpace::wgs84_xyz());
    assert_eq!(boundary(&elevated, &mut work).unwrap_err().code,
        GeometryRefusalCode::UnsupportedCoordinateSpace);
    let mut exhausted = GeometryWork::with_limits(0, 0);
    assert_eq!(buffer(&point, 0., 0., &mut exhausted).unwrap_err().code, GeometryRefusalCode::SpatialWorkLimit);
    assert_eq!(boundary(&point, &mut exhausted).unwrap_err().code, GeometryRefusalCode::SpatialWorkLimit);
    for operation in [Overlay::Intersection, Overlay::Union, Overlay::Difference, Overlay::SymmetricDifference] {
        assert_eq!(overlay(&point, &point, operation, &mut exhausted).unwrap_err().code,
            GeometryRefusalCode::SpatialWorkLimit);
    }
}

#[cfg(test)]
#[test]
fn ground_projection_and_measurement_require_opposite_dimensions() {
    let flat = GeometrySpace::wgs84_xy();
    let elevated = GeometrySpace::wgs84_xyz();
    assert!(GeometryOperation::GroundProjection.output_space(&flat).is_err());
    assert_eq!(GeometryOperation::GroundProjection.output_space(&elevated), Ok(flat.clone()));
    assert!(GeometryOperation::Area.output_space(&flat).is_ok());
    assert!(GeometryOperation::Area.output_space(&elevated).is_err());
}

#[cfg(test)]
#[test]
fn coordinate_map_admits_limits_and_rejects_flat_extents() {
    let mut map = CoordinateMap {
        pipeline: "x".repeat(16_384),
        resources: (0..64).map(|id| (id.to_string(), "a".repeat(64))).collect(),
        source_extent: Some([Finite(0.0), Finite(0.0), Finite(1.0), Finite(1.0)]),
        target_extent: None,
    };
    assert!(map.validate().is_ok());
    map.pipeline.push('x');
    assert!(map.validate().is_err());
    map.pipeline.truncate(16_384);
    map.target_extent = Some([Finite(0.0), Finite(0.0), Finite(1.0), Finite(0.0)]);
    assert!(map.validate().is_err());
}

#[cfg(test)]
#[path = "operations_tests.rs"]
mod tests;
