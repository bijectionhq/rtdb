//! Geometry meaning, independent of admission limits and physical placement.
use std::{
    cmp::Ordering,
    hash::{
        Hash,
        Hasher,
    },
};

use serde::{
    Deserialize,
    Deserializer,
    Serialize,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod space_step;
use space_step::{Edges, Frame, Ordinates, Refusal};

/// A finite positive numerical parameter. The constructor and wire decoder
/// enforce the invariant, so equality and hashing never encounter NaN or -0.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(transparent)]
pub struct Positive(f64);

impl Positive {
    pub fn new(value: f64) -> Result<Self, String> {
        if space_step::is_positive(value.to_bits()) {
            Ok(Self(value))
        } else {
            Err("A numerical parameter is finite and positive".into())
        }
    }

    pub fn get(self) -> f64 {
        self.0
    }
}
impl Eq for Positive {}
impl PartialOrd for Positive {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Positive {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}
impl Hash for Positive {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}
impl<'de> Deserialize<'de> for Positive {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // A JSON number buffered by an enclosing untagged or internally
        // tagged enum keeps its exact token; `Number` reads both forms.
        let value = serde_json::Number::deserialize(deserializer)?
            .as_f64()
            .ok_or_else(|| serde::de::Error::custom("A numerical parameter is a finite number"))?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum CoordinateFrame {
    /// Longitude and latitude in degrees on WGS84, in that order.
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Wgs84,
    /// WGS84 longitude and latitude in degrees read on the sphere of radius
    /// `radius_m`, geodetic latitude as spherical latitude: the warehouse
    /// `GEOGRAPHY` model. It measures on that sphere, so a sphere answer is
    /// never a geodesic one; its edges are the same coordinate curves as
    /// WGS84's (see `SegmentModel::GreatCircle`), so topology agrees.
    Wgs84Sphere {
        #[cfg_attr(feature = "bindings", ts(type = "number"))]
        radius_m: Positive,
    },
    /// A named Cartesian frame. A projected CRS is a particular named frame;
    /// its transformation remains an explicit computation.
    Cartesian { name: String, unit: LinearUnit },
}

impl CoordinateFrame {
    /// The sphere frame of radius `radius_m` metres.
    pub fn wgs84_sphere(radius_m: f64) -> Result<Self, String> {
        Ok(Self::Wgs84Sphere { radius_m: Positive::new(radius_m)? })
    }

    /// Whether positions are longitude and latitude in degrees (WGS84 or its
    /// sphere reading): the frames whose edges are arcs of one auxiliary
    /// sphere and whose topology is decided there.
    pub fn is_geographic(&self) -> bool {
        space_step::is_geographic(self.kind())
    }

    /// The radius, in metres, of a sphere frame.
    pub fn sphere_radius_m(&self) -> Option<f64> {
        match self {
            Self::Wgs84Sphere { radius_m } => Some(radius_m.get()),
            Self::Wgs84 | Self::Cartesian { .. } => None,
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if space_step::any_name_stands(self.name().map(|name| told(name))) {
            Ok(())
        } else {
            Err(refused(Refusal::FrameName))
        }
    }

    fn kind(&self) -> Frame {
        match self {
            Self::Wgs84 => Frame::Ellipsoid,
            Self::Wgs84Sphere { .. } => Frame::Sphere,
            Self::Cartesian { .. } => Frame::Cartesian,
        }
    }

    fn name(&self) -> Option<&String> {
        match self {
            Self::Cartesian { name, .. } => Some(name),
            Self::Wgs84 | Self::Wgs84Sphere { .. } => None,
        }
    }
}

/// The length of a name, and whether it holds a control character.
fn told(name: &str) -> (usize, bool) {
    (name.len(), name.chars().any(char::is_control))
}

fn refused(refusal: Refusal) -> String {
    match refusal {
        Refusal::RelativeError => "Relative distance error is less than one",
        Refusal::FrameName => "A Cartesian frame has a bounded nonempty name",
        Refusal::Edges => "Segment model must match the coordinate frame; convert explicitly",
        Refusal::VerticalName => "A vertical reference has a bounded nonempty name",
        Refusal::Ordinates => "Ordinate references must match their coordinate frame",
    }
    .into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct LinearUnit {
    #[cfg_attr(feature = "bindings", ts(type = "number"))]
    pub metres_per_unit: Positive,
}

impl LinearUnit {
    pub const fn metre() -> Self {
        Self {
            metres_per_unit: Positive(1.0),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum Dimensions {
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Xy,
    Xyz {
        vertical: VerticalReference,
        unit: LinearUnit,
    },
}

impl Dimensions {
    fn kind(&self) -> Ordinates {
        match self {
            Self::Xy => Ordinates::Flat,
            Self::Xyz { vertical: VerticalReference::Wgs84Ellipsoid, .. } => Ordinates::Ellipsoidal,
            Self::Xyz { vertical: VerticalReference::CartesianAxis | VerticalReference::Named { .. }, .. } => Ordinates::Other,
        }
    }

    fn name(&self) -> Option<&String> {
        match self {
            Self::Xyz { vertical: VerticalReference::Named { name }, .. } => Some(name),
            Self::Xy | Self::Xyz { .. } => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum VerticalReference {
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Wgs84Ellipsoid,
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    CartesianAxis,
    Named { name: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum SegmentModel {
    CoordinateLinear,
    /// The shorter intersection of WGS84 with the plane through the two
    /// vertices and the ellipsoid's centre. This is not a geodesic.
    GreatElliptic,
    /// The shorter great-circle arc of a `wgs84_sphere` frame, geodetic
    /// latitude read as spherical latitude. The direction (cos λ, sin λ,
    /// tan φ) is the great elliptic one, (cos λ, sin λ, (1 − f) tan φ),
    /// scaled along z, and a positive linear map keeps planes through the
    /// centre and minor arcs: both models name the same longitude/latitude
    /// curve, so they differ in metric only.
    GreatCircle,
}

impl SegmentModel {
    fn kind(self) -> Edges {
        match self {
            Self::CoordinateLinear => Edges::Straight,
            Self::GreatElliptic => Edges::Elliptic,
            Self::GreatCircle => Edges::Circular,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum TopologyModel {
    Binary64Exact,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct NumericalPolicy {
    /// Topology uses exact admitted coordinates; metric error never thickens a
    /// boundary.
    pub topology: TopologyModel,
    /// Absolute distance error, in metres, independent of the coordinate frame.
    #[cfg_attr(feature = "bindings", ts(type = "number"))]
    pub distance_absolute_m: Positive,
    #[cfg_attr(feature = "bindings", ts(type = "number"))]
    pub distance_relative: Positive,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct GeometrySpace {
    pub frame: CoordinateFrame,
    pub dimensions: Dimensions,
    pub segments: SegmentModel,
    pub numerics: NumericalPolicy,
}

impl NumericalPolicy {
    pub const fn binary64() -> Self {
        Self {
            topology: TopologyModel::Binary64Exact,
            distance_absolute_m: Positive(1e-3),
            distance_relative: Positive(1e-7),
        }
    }
}

impl GeometrySpace {
    pub const fn wgs84_xy() -> Self {
        Self::wgs84(Dimensions::Xy)
    }

    pub const fn wgs84_xyz() -> Self {
        Self::wgs84(Dimensions::Xyz {
            vertical: VerticalReference::Wgs84Ellipsoid,
            unit: LinearUnit::metre(),
        })
    }

    /// The sphere space of radius `radius_m` metres (XY, great-circle edges).
    pub fn wgs84_sphere(radius_m: f64) -> Result<Self, String> {
        Ok(Self {
            frame: CoordinateFrame::wgs84_sphere(radius_m)?,
            dimensions: Dimensions::Xy,
            segments: SegmentModel::GreatCircle,
            numerics: NumericalPolicy::binary64(),
        })
    }

    pub const fn wgs84(dimensions: Dimensions) -> Self {
        Self {
            frame: CoordinateFrame::Wgs84,
            dimensions,
            segments: SegmentModel::GreatElliptic,
            numerics: NumericalPolicy::binary64(),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        // The frame fixes the metric: WGS84 measures on its ellipsoid and a
        // Cartesian frame in its declared unit.
        match space_step::refusal(
            space_step::is_below_one(self.numerics.distance_relative.get().to_bits()),
            space_step::any_name_stands(self.frame.name().map(|name| told(name))),
            self.frame.kind(),
            self.segments.kind(),
            space_step::any_name_stands(self.dimensions.name().map(|name| told(name))),
            self.dimensions.kind(),
        ) {
            Some(refusal) => Err(refused(refusal)),
            None => Ok(()),
        }
    }

    /// Native and portable kernels implement this explicit numerical contract.
    pub fn validate_kernel(&self) -> Result<(), crate::GeometryRefusal> {
        self.validate().map_err(crate::unsupported_space)?;
        if self.numerics != NumericalPolicy::binary64() {
            return Err(crate::unsupported_space("Unsupported numerical policy"));
        }
        Ok(())
    }

    pub fn retained_bytes(&self) -> usize {
        space_step::retained(
            std::mem::size_of::<Self>(),
            self.frame.name().map_or(0, String::capacity),
            self.dimensions.name().map_or(0, String::capacity),
        )
    }

    pub fn is_ground(&self) -> bool {
        space_step::is_flat(self.dimensions.kind())
    }
}
