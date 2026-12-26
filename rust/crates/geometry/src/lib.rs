//! Pure geometry values, coordinate spaces, admission, canonical codecs and
//! deterministic numerical kernels. Native values, storage keys, execution
//! authority and dataset lifecycle belong to their existing host owners.
//!
//! A declaration separates mathematical space from admission size limits.
//! Coordinates retain their frame and dimensions; no operation implicitly
//! repairs, reprojects or removes heights. Valid empty values remain distinct
//! from absent input. Query operators own their supported operand domains.
//!
//! Every transcendental function goes through `libm`, so native and Wasm
//! builds return identical bits; a source test refuses the `std` methods.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::borrow::Cow;
use std::fmt;

/// Deterministic maths for spatial owners outside this crate.
pub use libm;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;
mod affine;
#[allow(clippy::indexing_slicing, reason = "A vertex index is taken modulo the length of a ring of at least three, and other indexes come from the list they read.")]
pub mod arcs;
pub mod binding;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod boxes;
#[allow(clippy::indexing_slicing, reason = "Quadrants, axes, faces and corners are below the length of the fixed table they read.")]
pub mod cells;
/// Shared physical bounds generated from the geometry package's bounds schema.
pub mod bounds_generated;
pub mod centroid;
mod construction;
pub mod encounters;
mod exact;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod float;
pub mod generator;
#[allow(clippy::indexing_slicing, reason = "Each series reads its constant table at offsets that its order fixes.")]
pub mod geodesy;
#[allow(clippy::indexing_slicing, reason = "`windows(2)` gives slices of two, and a vertex index is taken modulo the length of its ring.")]
pub mod measure;
#[allow(clippy::indexing_slicing, reason = "`windows(2)` gives slices of two.")]
mod offset;
pub mod operations;
#[allow(clippy::indexing_slicing, reason = "Pieces, edges, rings and groups are named by positions in the lists that they index.")]
mod overlay;
#[allow(clippy::indexing_slicing, reason = "Edges, rings and pieces are named by positions in the lists that they index, and a kept piece has two or more vertices.")]
pub mod planar;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod planar_step;
use bounds_generated as bounds;
pub use boxes::{boxes_meet, edge_box};
pub use operations::GeometryOperation;

/// Largest admitted absolute WGS84 ellipsoidal height, in metres.
pub const HEIGHT_LIMIT_METRES: f64 = bounds::GEOMETRY_HEIGHT_LIMIT_METRES as f64;
/// Conservative coordinate-plane padding for physical candidate bounds.
pub const TOLERANCE: f64 = bounds::GEOMETRY_TOLERANCE_DEGREES;
pub mod predicates;
pub mod raster;
pub mod space;
#[allow(clippy::indexing_slicing, reason = "A node names its children, and a leaf its item, by positions in the lists the tree was packed from.")]
pub(crate) mod spatial_tree;
#[allow(clippy::indexing_slicing, reason = "An axis is below the three coordinates of a vector.")]
mod sphere;
mod standardize;
#[allow(clippy::indexing_slicing, reason = "Edges, rings and polygons are named by positions in the lists that they index, and matrix cells by a location below three.")]
mod topology;
pub use space::{
    CoordinateFrame,
    Dimensions,
    GeometrySpace,
    LinearUnit,
    NumericalPolicy,
    Positive,
    SegmentModel,
    TopologyModel,
    VerticalReference,
};
pub mod trajectory;
pub mod union;
pub mod utm;
pub mod wkb;

#[cfg(test)]
mod value_tests;

/// A physical admission allowance, independent of mathematical space.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]



#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(feature = "bindings", ts(rename = "GeometrySize"))]
pub enum Size {
    Standard,
    Large,
}

impl Size {
    pub fn name(self) -> &'static str {
        match self {
            Size::Standard => "standard",
            Size::Large => "large",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "standard" => Some(Size::Standard),
            "large" => Some(Size::Large),
            _ => None,
        }
    }
}

/// What a geometry property declares: its profile and size tier.
#[derive(
    Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct GeometryDeclaration {
    pub space: GeometrySpace,
    pub size: Size,
}

impl GeometryDeclaration {
    /// The declaration of `{ space, size }`, refused when the space is
    /// invalid or the tier name is unknown.
    pub fn parse(space: GeometrySpace, size: &str) -> Result<Self, String> {
        space.validate()?;
        let size =
            Size::parse(size).ok_or_else(|| format!("Unknown geometry admission tier {size:?}"))?;
        Ok(Self { space, size })
    }

    /// The tier's bounds.
    pub fn limits(&self) -> Limits {
        match self.size {
            Size::Standard => STANDARD,
            Size::Large => LARGE,
        }
    }

    /// Whether every value admitted under `self` is admitted under `other`.
    pub fn within(&self, other: &GeometryDeclaration) -> bool {
        admission_step::declaration_within(
            self.space == other.space,
            self.size == Size::Large,
            other.size == Size::Large,
        )
    }
}

/// A bound of the large tier a value exceeds, named in the bound refusal
/// registry with the limit the check enforces ([`LARGE`]), in its own unit:
/// the elements of one coordinate array, the positions and rings of one
/// value, the bytes of its JSON text. The tier is sized to the engine (one
/// array holds at most 8192 elements, the value layer's `MAX_ARRAY_LEN`,
/// which refuses a longer array before any validator sees it; one stored
/// document at most 1 MiB, `MAX_USER_SIZE`), but a refusal names the tier
/// bound that refused, never an engine constant it did not check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TierBound {
    Array,
    Positions,
    Rings,
    Bytes,
    WorkSteps,
    AllocatedBytes,
    Components,
    Depth,
    WkbBytes,
}

impl TierBound {
    pub fn name(self) -> &'static str {
        match self {
            TierBound::Array => "geometry_array",
            TierBound::Components => "geometry_components",
            TierBound::Depth => "geometry_depth",
            TierBound::WkbBytes => "geometry_wkb_bytes",
            other => other.resource_name(),
        }
    }

    fn resource_name(self) -> &'static str {
        match self {
            TierBound::Positions => "geometry_positions",
            TierBound::Rings => "geometry_rings",
            TierBound::Bytes => "geometry_bytes",
            TierBound::WorkSteps => "geometry_work_steps",
            TierBound::AllocatedBytes => "geometry_allocated_bytes",
            _ => "geometry_array",
        }
    }

    /// The limit the large tier enforces, in the bound's own unit.
    pub fn limit(self) -> u64 {
        admission_step::tier_bound_limit(
            self as u8,
            LARGE.ring_coordinates,
            LARGE.coordinates,
            LARGE.rings,
            LARGE.bytes,
            bounds::GEOMETRY_WORK_STEPS,
            bounds::GEOMETRY_WORK_ALLOCATED_BYTES,
            LARGE.wkb_max_bytes(true),
        ) as u64
    }
}

/// The resource category and exact limit that this admission checked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GeometryBound {
    pub kind: TierBound,
    pub limit: u64,
}

/// Stable failure categories shared by native and portable adapters.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub enum GeometryRefusalCode {
    InvalidGeometry,
    UnsupportedCoordinateSpace,
    SpatialPrecisionLoss,
    SpatialWorkLimit,
    ReadWorkLimit,
}

impl GeometryRefusalCode {
    pub fn name(self) -> &'static str {
        match self {
            Self::InvalidGeometry => "InvalidGeometry",
            Self::UnsupportedCoordinateSpace => "UnsupportedCoordinateSpace",
            Self::SpatialPrecisionLoss => "SpatialPrecisionLoss",
            Self::SpatialWorkLimit => "SpatialWorkLimit",
            Self::ReadWorkLimit => "ReadWorkLimit",
        }
    }
}

/// Why a value is not admitted: the twins' text (`Invalid geometry: ...`)
/// and, for a resource refusal at any tier, its category and enforced limit.
#[derive(Clone, Debug, PartialEq)]
pub struct GeometryRefusal {
    pub code: GeometryRefusalCode,
    pub message: String,
    pub bound: Option<GeometryBound>,
}

impl fmt::Display for GeometryRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for GeometryRefusal {}

pub fn invalid(reason: impl fmt::Display) -> GeometryRefusal {
    GeometryRefusal {
        code: GeometryRefusalCode::InvalidGeometry,
        message: format!("Invalid geometry: {reason}"),
        bound: None,
    }
}

pub fn unsupported_space(reason: impl fmt::Display) -> GeometryRefusal {
    GeometryRefusal {
        code: GeometryRefusalCode::UnsupportedCoordinateSpace,
        message: format!("Unsupported coordinate space: {reason}"),
        bound: None,
    }
}

/// A size tier of the 2D profile (TypeScript `geometryLimits` /
/// `geometryLimitsLarge`). Every resource refusal names its enforced bound.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub bytes: usize,
    pub coordinates: usize,
    pub rings: usize,
    pub ring_coordinates: usize,
    pub standard: bool,
}

pub const STANDARD: Limits = Limits {
    bytes: bounds::GEOMETRY_STANDARD_BYTES,
    coordinates: bounds::GEOMETRY_STANDARD_COORDINATES,
    rings: bounds::GEOMETRY_STANDARD_RINGS,
    ring_coordinates: bounds::GEOMETRY_STANDARD_RING_COORDINATES,
    standard: true,
};
pub const LARGE: Limits = Limits {
    bytes: bounds::GEOMETRY_LARGE_BYTES,
    coordinates: bounds::GEOMETRY_LARGE_COORDINATES,
    rings: bounds::GEOMETRY_LARGE_RINGS,
    ring_coordinates: bounds::GEOMETRY_LARGE_RING_COORDINATES,
    standard: false,
};

impl Limits {
    pub fn detail(&self, text: impl FnOnce() -> String) -> String {
        if self.standard {
            String::new()
        } else {
            format!(" ({})", text())
        }
    }

    /// The refusal of a value over the tier: past the large tier it names
    /// the tier bound that refused.
    fn over(&self, reason: String, bound: TierBound) -> GeometryRefusal {
        let limit = admission_step::tier_bound_limit(
            bound as u8,
            self.ring_coordinates,
            self.coordinates,
            self.rings,
            self.bytes,
            bounds::GEOMETRY_WORK_STEPS,
            bounds::GEOMETRY_WORK_ALLOCATED_BYTES,
            self.wkb_max_bytes(true),
        ) as u64;
        GeometryRefusal {
            code: GeometryRefusalCode::SpatialWorkLimit,
            message: format!("Invalid geometry: {reason}"),
            bound: Some(GeometryBound { kind: bound, limit }),
        }
    }

    /// Largest WKB of one value of the tier: 16 bytes per position (24 with
    /// heights), a count per ring, a header per member.
    pub fn wkb_max_bytes(&self, z: bool) -> usize {
        admission_step::wkb_max_bytes(self.coordinates, self.rings, self.ring_coordinates, z)
    }
}

/// A decoded JSON-like value as the twins see it: a number is an integer
/// (Python `int`, JSON text without a fraction) or a float.
#[derive(Clone, Debug, PartialEq)]
pub enum Gv {
    Null,
    Bool(bool),
    Int64(i64),
    Float(f64),
    String(String),
    /// Anything no geometry member holds (bytes, a big integer).
    Other,
    Array(Vec<Gv>),
    Object(Vec<(String, Gv)>),
}

impl Gv {
    pub fn get(&self, key: &str) -> Option<&Gv> {
        match self {
            Gv::Object(fields) => fields.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
}

fn gv_number(value: &serde_json::Number) -> Gv {
    if let Some(int_val) = value.as_i64() {
        Gv::Int64(int_val)
    } else if let Some(float_val) = value.as_f64() {
        Gv::Float(float_val)
    } else {
        Gv::Other
    }
}

impl From<&serde_json::Value> for Gv {
    fn from(value: &serde_json::Value) -> Self {
        use serde_json::Value;
        match value {
            Value::Null => Self::Null,
            Value::Bool(value) => Self::Bool(*value),
            Value::Number(value) => gv_number(value),
            Value::String(value) => Self::String(value.clone()),
            Value::Array(values) => Self::Array(values.iter().map(Self::from).collect()),
            Value::Object(values) => Self::Object(
                values
                    .iter()
                    .map(|(key, value)| (key.clone(), Self::from(value)))
                    .collect(),
            ),
        }
    }
}

/// A borrowed input to geometry admission. Container traversal borrows from
/// the original value or its validated encoding.
pub trait AdmissionValue<'a>: Copy {
    fn view(self) -> AdmissionView<
        'a,
        impl AdmissionArray<Self>,
        impl Iterator<Item = (Cow<'a, str>, Self)>,
    >;
}

pub enum AdmissionView<'a, A, O> {
    Null,
    Bool(bool),
    Int64(i64),
    Float(f64),
    String(Cow<'a, str>),
    Other,
    Array(A),
    Object(O),
}

pub trait AdmissionArray<V>: IntoIterator<Item = V> {
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<'a, V> AdmissionArray<&'a V> for &'a [V] {
    fn len(&self) -> usize {
        <[V]>::len(self)
    }
}

/// Charge a native value's full input tree before admitting its geometry.
pub fn charge_native_input<'a>(
    value: impl AdmissionValue<'a>,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    work.charge(1)?;
    work.allocate(std::mem::size_of::<Gv>())?;
    match value.view() {
        AdmissionView::Array(items) => {
            for item in items {
                charge_native_input(item, work)?;
            }
        },
        AdmissionView::Object(fields) => {
            for (key, value) in fields {
                work.allocate(key.len())?;
                charge_native_input(value, work)?;
            }
        },
        AdmissionView::String(value) => work.allocate(value.len())?,
        AdmissionView::Null
        | AdmissionView::Bool(_)
        | AdmissionView::Int64(_)
        | AdmissionView::Float(_)
        | AdmissionView::Other => (),
    }
    Ok(())
}

impl<'a> AdmissionValue<'a> for &'a Gv {
    fn view(self) -> AdmissionView<
        'a,
        impl AdmissionArray<Self>,
        impl Iterator<Item = (Cow<'a, str>, Self)>,
    > {
        match self {
            Gv::Null => AdmissionView::Null,
            Gv::Bool(value) => AdmissionView::Bool(*value),
            Gv::Int64(value) => AdmissionView::Int64(*value),
            Gv::Float(value) => AdmissionView::Float(*value),
            Gv::String(value) => AdmissionView::String(Cow::Borrowed(value)),
            Gv::Other => AdmissionView::Other,
            Gv::Array(values) => AdmissionView::Array(values.as_slice()),
            Gv::Object(fields) => AdmissionView::Object(
                fields
                    .iter()
                    .map(|(key, value)| (Cow::Borrowed(key.as_str()), value)),
            ),
        }
    }
}

/// Admits a decoded value as a geometry of one of `types` under
/// `declaration`, the engine validator's check of a property declared
/// `geometry: { space, size }`. Bindings admit the same values; they
/// also return the canonical value (`-0` as `0`), which the engine
/// never returns: it stores the value as written, as it stores every
/// float64, and every reader that admits it canonicalises it. A native
/// series alone stores an archived geometry payload field canonically, since
/// its change log holds its WKB (`series_model::series::change_log`).
pub fn admit(
    value: &Gv,
    types: &[Kind],
    declaration: &GeometryDeclaration,
) -> Result<Geometry, GeometryRefusal> {
    admit_declared_with_work(value, types, declaration, &mut GeometryWork::default())
}

fn require_kind(g: Geometry, types: &[Kind]) -> Result<Geometry, GeometryRefusal> {
    if !types.contains(&g.kind) {
        return Err(invalid(format!(
            "expected {}",
            types
                .iter()
                .map(|t| t.name())
                .collect::<Vec<_>>()
                .join(" or ")
        )));
    }
    Ok(g)
}

/// A declared stored value's admission under one enclosing work budget.
/// Preserves ellipsoid heights; projection into a spatial ground query is an
/// explicit operation, independent of this lossless storage codec.
pub fn admit_declared_with_work(
    value: &Gv,
    types: &[Kind],
    declaration: &GeometryDeclaration,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    admit_declared_input(value, types, declaration, work)
}

pub fn admit_declared_input<'a>(
    value: impl AdmissionValue<'a>,
    types: &[Kind],
    declaration: &GeometryDeclaration,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    let geometry = admit_value_input(value, declaration, work)?;
    require_kind(geometry, types)
}

/// Admit a value in its declared space and physical limit.
pub fn admit_value(
    value: &Gv,
    declaration: &GeometryDeclaration,
) -> Result<Geometry, GeometryRefusal> {
    admit_value_with_work(value, declaration, &mut GeometryWork::default())
}

pub fn admit_value_with_work(
    value: &Gv,
    declaration: &GeometryDeclaration,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    admit_value_input(value, declaration, work)
}

pub fn admit_value_input<'a>(
    value: impl AdmissionValue<'a>,
    declaration: &GeometryDeclaration,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    admit_coordinates(value, &declaration.space, &declaration.limits(), work)
}

// ------------------------------------------------------------------ geometry

pub type Pos = [f64; 2];

/// A GeoJSON geometry type, in the profile's canonical order.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(feature = "bindings", ts(rename = "GeometryKind"))]
pub enum Kind {
    Point,
    MultiPoint,
    LineString,
    MultiLineString,
    Polygon,
    MultiPolygon,
    GeometryCollection,
}

impl Kind {
    pub const ALL: [Self; 7] = [
        Self::Point,
        Self::MultiPoint,
        Self::LineString,
        Self::MultiLineString,
        Self::Polygon,
        Self::MultiPolygon,
        Self::GeometryCollection,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "Point" => Kind::Point,
            "MultiPoint" => Kind::MultiPoint,
            "LineString" => Kind::LineString,
            "MultiLineString" => Kind::MultiLineString,
            "Polygon" => Kind::Polygon,
            "MultiPolygon" => Kind::MultiPolygon,
            "GeometryCollection" => Kind::GeometryCollection,
            _ => return None,
        })
    }

    pub fn name(self) -> &'static str {
        match self {
            Kind::Point => "Point",
            Kind::MultiPoint => "MultiPoint",
            Kind::LineString => "LineString",
            Kind::MultiLineString => "MultiLineString",
            Kind::Polygon => "Polygon",
            Kind::MultiPolygon => "MultiPolygon",
            Kind::GeometryCollection => "GeometryCollection",
        }
    }

    /// Nesting depth of a position (geometry.py `_DEPTH`).
    pub fn contents_key(self) -> &'static str {
        match self {
            Self::GeometryCollection => "geometries",
            Self::Point
            | Self::MultiPoint
            | Self::LineString
            | Self::MultiLineString
            | Self::Polygon
            | Self::MultiPolygon => "coordinates",
        }
    }

    pub fn depth(self) -> usize {
        admission_step::kind_depth(self.wkb_code())
    }

    pub fn wkb_code(self) -> i64 {
        match self {
            Kind::Point => 1,
            Kind::LineString => 2,
            Kind::Polygon => 3,
            Kind::MultiPoint => 4,
            Kind::MultiLineString => 5,
            Kind::MultiPolygon => 6,
            Kind::GeometryCollection => 7,
        }
    }

    pub fn from_wkb_code(code: i64) -> Option<Self> {
        Some(match code {
            1 => Kind::Point,
            2 => Kind::LineString,
            3 => Kind::Polygon,
            4 => Kind::MultiPoint,
            5 => Kind::MultiLineString,
            6 => Kind::MultiPolygon,
            7 => Kind::GeometryCollection,
            _ => return None,
        })
    }

    /// The member type of a multipart type (`kind[5:]`).
    pub fn member(self) -> Option<Self> {
        admission_step::kind_member_code(self.wkb_code()).and_then(Self::from_wkb_code)
    }
}

/// Geometry components preserve typed empties. MultiPoint members may be
/// empty; a LineString contains only positions. Heights enumerate nonempty
/// positions in coordinate order.
#[derive(Clone, Debug, PartialEq)]
pub enum Coords {
    /// A valid empty value, with its geometry kind retained by `Geometry`.
    Empty,
    Point(Pos),
    MultiPoint(Vec<Option<Pos>>),
    Points(Vec<Pos>),
    Lines(Vec<Vec<Pos>>),
    Polygons(Vec<Vec<Vec<Pos>>>),
    Collection(Vec<Geometry>),
}

/// An admitted (or, inside the preview, candidate) geometry; `heights` holds
/// the 3D profile's heights in coordinate order.
#[derive(Clone, Debug, PartialEq)]
pub struct Geometry {
    pub space: GeometrySpace,
    pub kind: Kind,
    pub coords: Coords,
    pub heights: Option<Vec<f64>>,
}

impl Geometry {
    pub fn is_empty(&self) -> bool {
        self.position_count() == 0
    }

    pub fn new(kind: Kind, coords: Coords, space: GeometrySpace) -> Self {
        Self {
            space,
            kind,
            coords,
            heights: None,
        }
    }

    pub fn for_each(&self, mut f: impl FnMut(&Pos)) {
        self.for_each_with(&mut f);
    }

    fn for_each_with(&self, f: &mut dyn FnMut(&Pos)) {
        match &self.coords {
            Coords::Collection(members) => {
                for member in members {
                    member.for_each_with(f);
                }
            },
            Coords::Empty => {},
            Coords::Point(p) => f(p),
            Coords::MultiPoint(ps) => ps.iter().flatten().for_each(f),
            Coords::Points(ps) => ps.iter().for_each(f),
            Coords::Lines(ls) => ls.iter().flatten().for_each(f),
            Coords::Polygons(ps) => ps.iter().flatten().flatten().for_each(f),
        }
    }

    pub fn component_count(&self) -> usize {
        1 + match &self.coords {
            Coords::Collection(members) => members.iter().map(Self::component_count).sum::<usize>(),
            _ => 0,
        }
    }

    pub fn position_count(&self) -> usize {
        let mut n = 0;
        self.for_each(|_| n += 1);
        n
    }

    pub fn ring_count(&self) -> usize {
        match (&self.coords, self.kind) {
            (Coords::Lines(rings), Kind::Polygon) => rings.len(),
            (Coords::Polygons(ps), _) => ps.iter().map(Vec::len).sum(),
            (Coords::Collection(members), _) => members.iter().map(Self::ring_count).sum(),
            _ => 0,
        }
    }

    pub fn lines(&self) -> Vec<&Vec<Pos>> {
        match &self.coords {
            Coords::Collection(members) => members.iter().flat_map(Self::lines).collect(),
            Coords::Points(ps) if self.kind == Kind::LineString => vec![ps],
            Coords::Lines(ls) if self.kind == Kind::MultiLineString => ls.iter().collect(),
            _ => vec![],
        }
    }

    pub fn polygons(&self) -> Vec<&Vec<Vec<Pos>>> {
        match &self.coords {
            Coords::Lines(rings) if self.kind == Kind::Polygon => vec![rings],
            Coords::Polygons(ps) => ps.iter().collect(),
            Coords::Collection(members) => members.iter().flat_map(Self::polygons).collect(),
            _ => vec![],
        }
    }

    /// Map a complete value once, preserving collection members and heights.
    pub fn map_value<T>(
        &self,
        position: impl Fn(&Pos, Option<f64>) -> T,
        array: impl Fn(Vec<T>) -> T,
        object: impl Fn(Kind, T) -> T,
    ) -> T {
        self.map_value_with(&position, &array, &object)
    }

    #[allow(clippy::indexing_slicing, reason = "A geometry holds one height for each of its positions.")]
    fn map_value_with<T>(
        &self,
        position: &dyn Fn(&Pos, Option<f64>) -> T,
        array: &dyn Fn(Vec<T>) -> T,
        object: &dyn Fn(Kind, T) -> T,
    ) -> T {
        let mut next = 0;
        let mut pos = |p: &Pos| {
            let h = self.heights.as_ref().map(|h| h[next]);
            next += 1;
            position(p, h)
        };
        let contents = match &self.coords {
            Coords::Empty => array(vec![]),
            Coords::Point(p) => pos(p),
            Coords::MultiPoint(ps) => map_multipoint_coords(ps, &mut pos, array),
            Coords::Points(ps) => array(ps.iter().map(&mut pos).collect()),
            Coords::Lines(ls) => map_lines_coords(ls, &mut pos, array),
            Coords::Polygons(ps) => array(ps.iter().map(|rs| map_lines_coords(rs, &mut pos, array)).collect()),
            Coords::Collection(members) => array(
                members.iter().map(|m| m.map_value_with(position, array, object)).collect(),
            ),
        };
        object(self.kind, contents)
    }

    /// Explicit height removal preserves the represented set. A vertical line
    /// collapses to a Point; mixed collapsed multipart results remain geometry.
    pub fn ground_projection(mut self, work: &mut GeometryWork) -> Result<Self, GeometryRefusal> {
        work.charge(self.position_count().saturating_add(1))?;
        self.space.dimensions = Dimensions::Xy;
        self.heights = None;
        let (kind, coords) = match self.coords {
            Coords::Points(points) if self.kind == Kind::LineString => ground_line(points),
            Coords::Lines(lines) if self.kind == Kind::MultiLineString => {
                ground_multiline(lines, &self.space, work)?
            },
            Coords::Collection(members) => (
                self.kind,
                Coords::Collection(
                    members
                        .into_iter()
                        .map(|member| member.ground_projection(work))
                        .collect::<Result<_, _>>()?,
                ),
            ),
            coordinates => (self.kind, coordinates),
        };
        self.kind = kind;
        self.coords = coords;
        Ok(self)
    }

    pub fn retained_bytes(&self) -> usize {
        let positions = |ps: &Vec<Pos>| ps.capacity().saturating_mul(std::mem::size_of::<Pos>());
        let lines = |ls: &Vec<Vec<Pos>>| {
            ls.capacity() * std::mem::size_of::<Vec<Pos>>()
                + ls.iter().map(positions).sum::<usize>()
        };
        self.space.retained_bytes()
            + std::mem::size_of::<Self>()
            + self.heights.as_ref().map_or(0, |h| h.capacity() * 8)
            + match &self.coords {
                Coords::Empty | Coords::Point(_) => 0,
                Coords::MultiPoint(ps) => ps
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Option<Pos>>()),
                Coords::Points(ps) => positions(ps),
                Coords::Lines(ls) => lines(ls),
                Coords::Polygons(ps) => {
                    ps.capacity() * std::mem::size_of::<Vec<Vec<Pos>>>()
                        + ps.iter().map(lines).sum::<usize>()
                },
                Coords::Collection(members) => {
                    members.capacity() * std::mem::size_of::<Self>()
                        + members.iter().map(Self::retained_bytes).sum::<usize>()
                },
            }
    }

    pub fn js_json(&self) -> String {
        self.map_value(
            |p, h| {
                let mut s = format!("[{},{}", json::number(p[0]), json::number(p[1]));
                if let Some(h) = h {
                    s.push(',');
                    s.push_str(&json::number(h));
                }
                s.push(']');
                s
            },
            |items| format!("[{}]", items.join(",")),
            |kind, contents| {
                format!(
                    "{{\"type\":\"{}\",\"{}\":{contents}}}",
                    kind.name(),
                    kind.contents_key()
                )
            },
        )
    }
}

fn map_multipoint_coords<T>(
    ps: &[Option<Pos>],
    pos: &mut dyn FnMut(&Pos) -> T,
    array: &dyn Fn(Vec<T>) -> T,
) -> T {
    array(ps.iter().map(|p| match p { Some(p) => pos(p), None => array(vec![]) }).collect())
}

fn map_lines_coords<T>(
    ls: &[Vec<Pos>],
    pos: &mut dyn FnMut(&Pos) -> T,
    array: &dyn Fn(Vec<T>) -> T,
) -> T {
    array(ls.iter().map(|l| array(l.iter().map(&mut *pos).collect())).collect())
}

fn ground_line(mut points: Vec<Pos>) -> (Kind, Coords) {
    points.dedup();
    if admission_step::ground_line_collapses(points.len())
        && let Some(&point) = points.first()
    {
        (Kind::Point, Coords::Point(point))
    } else {
        (Kind::LineString, Coords::Points(points))
    }
}

fn ground_multiline(
    mut lines: Vec<Vec<Pos>>,
    space: &GeometrySpace,
    work: &mut GeometryWork,
) -> Result<(Kind, Coords), GeometryRefusal> {
    for line in &mut lines {
        line.dedup();
    }
    if !lines.iter().any(|line| admission_step::ground_line_collapses(line.len())) {
        return Ok((Kind::MultiLineString, Coords::Lines(lines)));
    }
    work.allocate(lines.len().saturating_mul(std::mem::size_of::<Geometry>() + space.retained_bytes()))?;
    let members = lines
        .into_iter()
        .map(|line| {
            let (kind, coords) = ground_line(line);
            Geometry::new(kind, coords, space.clone())
        })
        .collect();
    Ok((Kind::GeometryCollection, Coords::Collection(members)))
}

impl From<&Geometry> for Gv {
    fn from(value: &Geometry) -> Self {
        value.map_value(
            |point, height| Gv::Array(point.iter().copied().chain(height).map(Gv::Float).collect()),
            Gv::Array,
            geojson,
        )
    }
}

pub fn geojson(kind: Kind, coordinates: Gv) -> Gv {
    Gv::Object(vec![
        ("type".into(), Gv::String(kind.name().into())),
        (kind.contents_key().into(), coordinates),
    ])
}

fn js_json_array(items: &[Gv], out: &mut String) -> Result<(), GeometryRefusal> {
    out.push('[');
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        js_json(item, out)?;
    }
    out.push(']');
    Ok(())
}

fn js_json_object(fields: &[(String, Gv)], out: &mut String) -> Result<(), GeometryRefusal> {
    out.push('{');
    for (i, (k, v)) in fields.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        json::string(k, out);
        out.push(':');
        js_json(v, out)?;
    }
    out.push('}');
    Ok(())
}

fn js_json_int(value: i64, out: &mut String) {
    if value.unsigned_abs() >= 1 << 53 {
        out.push_str(&json::number(value as f64));
    } else {
        out.push_str(&value.to_string());
    }
}

fn js_json_scalar(value: &Gv, out: &mut String) -> bool {
    match value {
        Gv::Null => out.push_str("null"),
        Gv::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Gv::Int64(i) => js_json_int(*i, out),
        Gv::Float(f) => {
            if f.is_finite() {
                out.push_str(&json::number(*f));
            } else {
                out.push_str("null");
            }
        }
        Gv::String(s) => json::string(s, out),
        _ => return false,
    }
    true
}

/// The canonical JSON text of a decoded value: bytes are not a geometry
/// member.
pub fn js_json(value: &Gv, out: &mut String) -> Result<(), GeometryRefusal> {
    if js_json_scalar(value, out) {
        return Ok(());
    }
    match value {
        Gv::Array(items) => js_json_array(items, out),
        Gv::Object(fields) => js_json_object(fields, out),
        _ => Err(invalid("expected geometry object")),
    }
}

fn quoted_json_length(value: &str, work: &mut GeometryWork) -> Result<usize, GeometryRefusal> {
    work.charge(value.len())?;
    let body: usize = value
        .chars()
        .map(|ch| admission_step::json_char_escaped_len(ch as u32, ch.len_utf8()))
        .sum();
    Ok(2 + body)
}

fn json_int_length(value: i64) -> usize {
    if value.unsigned_abs() >= 1 << 53 {
        json::number_len(value as f64)
    } else {
        decimal_digits(value.unsigned_abs()) + usize::from(value < 0)
    }
}

fn json_array_length<'a, V: AdmissionValue<'a>>(
    values: impl AdmissionArray<V>,
    work: &mut GeometryWork,
    depth: usize,
) -> Result<usize, GeometryRefusal> {
    let mut length = 2 + values.len().saturating_sub(1);
    for value in values {
        length += json_length(value, work, depth + 1)?;
    }
    Ok(length)
}

fn json_object_length<'a, V: AdmissionValue<'a>>(
    values: impl Iterator<Item = (Cow<'a, str>, V)>,
    work: &mut GeometryWork,
    depth: usize,
) -> Result<usize, GeometryRefusal> {
    let mut length = 2;
    for (index, (key, value)) in values.enumerate() {
        length += usize::from(index != 0)
            + quoted_json_length(&key, work)?
            + 1
            + json_length(value, work, depth + 1)?;
    }
    Ok(length)
}

fn json_view_length<'a, V: AdmissionValue<'a>>(
    view: AdmissionView<'a, impl AdmissionArray<V>, impl Iterator<Item = (Cow<'a, str>, V)>>,
    work: &mut GeometryWork,
    depth: usize,
) -> Result<usize, GeometryRefusal> {
    match view {
        AdmissionView::Null => Ok(4),
        AdmissionView::Bool(value) => Ok(5 - usize::from(value)),
        AdmissionView::Int64(value) => Ok(json_int_length(value)),
        AdmissionView::Float(value) => Ok(json_float_length(value)),
        AdmissionView::String(value) => quoted_json_length(&value, work),
        AdmissionView::Array(values) => json_array_length(values, work, depth),
        AdmissionView::Object(values) => json_object_length(values, work, depth),
        AdmissionView::Other => Err(invalid("expected geometry object")),
    }
}

/// Count canonical JSON bytes without constructing a second geometry-sized
/// string. One bounded scalar scratch reservation covers number formatting.
fn json_length<'a>(
    value: impl AdmissionValue<'a>,
    work: &mut GeometryWork,
    depth: usize,
) -> Result<usize, GeometryRefusal> {
    if !admission_step::admit_depth_ok(depth, 64) {
        return Err(invalid("Geometry value nesting exceeds 64"));
    }
    work.charge(1)?;
    json_view_length(value.view(), work, depth)
}

fn json_float_length(value: f64) -> usize {
    if value.is_finite() { json::number_len(value) } else { 4 }
}

fn decimal_digits(value: u64) -> usize {
    value.checked_ilog10().unwrap_or(0) as usize + 1
}

#[cfg(test)]
#[test]
fn spatial_arrow_decimal_length_matches_rendered_json_across_binary64() {
    let check = |value| assert_eq!(json::number_len(value), json::number(value).len(), "{value:e}");
    for value in [-0.0, 0.0, 1e-7, 1e-6, -1e-6, 1e20, 1e21, -1e21, f64::MAX, f64::from_bits(1)] {
        check(value);
        let previous = f64::from_bits(value.to_bits().saturating_sub(1));
        if previous.is_finite() {
            check(previous);
        }
        let next = f64::from_bits(value.to_bits() + 1);
        if next.is_finite() {
            check(next);
        }
    }
    let mut bits = 0x5f43_9edc_4411_2a31u64;
    for _ in 0..8192 {
        bits ^= bits << 13;
        bits ^= bits >> 7;
        bits ^= bits << 17;
        let value = f64::from_bits(bits);
        if value.is_finite() {
            check(value);
        }
    }
}

// ------------------------------------------------------------------ admission

/// A finite number as Python admits it (`int` or `float`, never `bool`),
/// with whether it is an integer (an int64, or a zero the profile
/// normalizes to the integer 0).
pub fn number(x: &Gv) -> Option<f64> {
    admission_number(x)
}

fn admission_number<'a>(value: impl AdmissionValue<'a>) -> Option<f64> {
    match value.view() {
        AdmissionView::Float(value) if value.is_finite() => Some(value),
        AdmissionView::Int64(value) => Some(value as f64),
        _ => None,
    }
}

fn is_empty_array<'a>(value: impl AdmissionValue<'a>) -> bool {
    matches!(value.view(), AdmissionView::Array(items) if items.is_empty())
}

fn array<'a, V: AdmissionValue<'a>>(
    value: Option<V>,
    limits: &Limits,
) -> Result<(usize, impl Iterator<Item = V>), GeometryRefusal> {
    let Some(AdmissionView::Array(items)) = value.map(AdmissionValue::view) else {
        return Err(invalid("array bound"));
    };
    let count = items.len();
    if count > limits.ring_coordinates {
        return Err(limits.over(
            format!(
                "array bound{}",
                limits.detail(|| format!(
                    "{} elements in one array, at most {}",
                    count,
                    limits.ring_coordinates
                ))
            ),
            TierBound::Array,
        ));
    }
    Ok((count, items.into_iter()))
}

/// Optional enclosing native read budget. Portable evaluation has none.
pub trait WorkObserver: Send + Sync {
    fn charge(&self, steps: usize) -> Result<(), GeometryRefusal>;
    fn allocate(&self, bytes: usize) -> Result<(), GeometryRefusal>;
    fn release(&self, bytes: usize);
}

/// One admission's work and owned-allocation account; not host RSS.
pub struct GeometryWork {
    steps: usize,
    allocated_bytes: usize,
    peak_allocated_bytes: usize,
    step_limit: usize,
    allocation_limit: usize,
    observer: Option<std::sync::Arc<dyn WorkObserver>>,
    observed_bytes: usize,
}

impl Default for GeometryWork {
    fn default() -> Self {
        Self::with_limits(
            TierBound::WorkSteps.limit() as usize,
            TierBound::AllocatedBytes.limit() as usize,
        )
    }
}

#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct GeometryWorkUsage {
    pub steps: usize,
    pub peak_allocated_bytes: usize,
}

impl GeometryWork {
    pub fn with_limits(steps: usize, allocated_bytes: usize) -> Self {
        Self {
            observer: None,
            observed_bytes: 0,
            steps: 0,
            allocated_bytes: 0,
            peak_allocated_bytes: 0,
            step_limit: admission_step::work_clamp_limit(steps, TierBound::WorkSteps.limit() as usize),
            allocation_limit: admission_step::work_clamp_limit(
                allocated_bytes,
                TierBound::AllocatedBytes.limit() as usize,
            ),
        }
    }

    pub fn observe(&mut self, observer: std::sync::Arc<dyn WorkObserver>) {
        self.observer = Some(observer);
    }

    /// Capacity available to optional planning work before doing that work.
    pub fn remaining_steps(&self) -> usize {
        admission_step::work_remaining(self.step_limit, self.steps)
    }

    pub fn usage(&self) -> GeometryWorkUsage {
        GeometryWorkUsage {
            steps: self.steps,
            peak_allocated_bytes: self.peak_allocated_bytes,
        }
    }

    /// Release temporary reservations on success and refusal without resetting
    /// the work already spent by the enclosing read.
    pub fn scoped<T, E>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T, E>,
    ) -> Result<T, E> {
        let allocated = self.allocated_bytes;
        let observed = self.observed_bytes;
        let result = operation(self);
        if let Some(observer) = &self.observer {
            observer.release(self.observed_bytes.saturating_sub(observed));
        }
        self.allocated_bytes = allocated;
        self.observed_bytes = observed;
        result
    }

    fn take(
        used: &mut usize,
        amount: usize,
        bound: TierBound,
        limit: usize,
    ) -> Result<(), GeometryRefusal> {
        let Some(next) = admission_step::work_take(*used, amount, limit) else {
            return Err(GeometryRefusal {
                code: GeometryRefusalCode::SpatialWorkLimit,
                message: format!("Geometry operation exceeds {} ({limit})", bound.name()),
                bound: Some(GeometryBound {
                    kind: bound,
                    limit: limit as u64,
                }),
            });
        };
        *used = next;
        Ok(())
    }

    pub fn charge(&mut self, steps: usize) -> Result<(), GeometryRefusal> {
        if steps > self.remaining_steps() {
            return Self::take(
                &mut self.steps,
                steps,
                TierBound::WorkSteps,
                self.step_limit,
            );
        }
        if let Some(observer) = &self.observer {
            observer.charge(steps)?;
        }
        Self::take(
            &mut self.steps,
            steps,
            TierBound::WorkSteps,
            self.step_limit,
        )
    }

    pub fn allocate(&mut self, bytes: usize) -> Result<(), GeometryRefusal> {
        Self::take(
            &mut self.allocated_bytes,
            bytes,
            TierBound::AllocatedBytes,
            self.allocation_limit,
        )?;
        if let Some(observer) = &self.observer
            && let Err(error) = observer.allocate(bytes)
        {
            self.allocated_bytes -= bytes;
            return Err(error);
        }
        self.observed_bytes += bytes;
        self.peak_allocated_bytes =
            admission_step::work_peak(self.peak_allocated_bytes, self.allocated_bytes);
        Ok(())
    }

    /// Native host allocations already retained under their own lifetime lease.
    pub fn allocate_retained(&mut self, bytes: usize) -> Result<(), GeometryRefusal> {
        Self::take(
            &mut self.allocated_bytes,
            bytes,
            TierBound::AllocatedBytes,
            self.allocation_limit,
        )?;
        self.peak_allocated_bytes =
            admission_step::work_peak(self.peak_allocated_bytes, self.allocated_bytes);
        Ok(())
    }

    pub fn release(&mut self, bytes: usize) {
        let release = admission_step::work_release(self.allocated_bytes, self.observed_bytes, bytes);
        assert!(release.is_some(), "Invalid geometry allocation release");
        if let Some((new_alloc, rel_obs, new_obs)) = release {
            self.allocated_bytes = new_alloc;
            self.observed_bytes = new_obs;
            if let Some(observer) = &self.observer {
                observer.release(rel_obs);
            }
        }
    }
}

struct Admission<'l, 'w> {
    limits: &'l Limits,
    space: &'l GeometrySpace,
    work: &'w mut GeometryWork,
    count: usize,
    rings: usize,
    heights: Option<Vec<f64>>,
}

fn expected_coord_error(space: &GeometrySpace) -> GeometryRefusal {
    let message = match (&space.frame, &space.dimensions) {
        (CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. }, Dimensions::Xy) => {
            "expected WGS84 longitude/latitude"
        },
        (CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. }, Dimensions::Xyz { .. }) => {
            "expected WGS84 longitude/latitude and height"
        },
        (CoordinateFrame::Cartesian { .. }, Dimensions::Xy) => "expected finite XY coordinates",
        (CoordinateFrame::Cartesian { .. }, Dimensions::Xyz { .. }) => {
            "expected finite XYZ coordinates"
        },
    };
    invalid(message)
}

fn height_unit_scale(dimensions: &Dimensions) -> f64 {
    match dimensions {
        Dimensions::Xyz { unit, .. } => unit.metres_per_unit.get(),
        Dimensions::Xy => 1.0,
    }
}

fn normalize_zero(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

fn check_coord_domain(x: f64, y: f64) -> Result<Pos, GeometryRefusal> {
    let coordinate_limit = f64::MAX.sqrt().sqrt() / 16.0;
    if x.abs() > coordinate_limit || y.abs() > coordinate_limit {
        return Err(invalid("Pos exceeds the binary64 topology domain"));
    }
    Ok([normalize_zero(x), normalize_zero(y)])
}

impl Admission<'_, '_> {
    fn admit_height(&mut self, height: Option<f64>) -> Result<(), GeometryRefusal> {
        let Some(heights) = &mut self.heights else {
            return Ok(());
        };
        self.work.allocate(16)?;
        let Some(height) = height else {
            return Err(expected_coord_error(self.space));
        };
        let over_wgs84 = self.space.frame == CoordinateFrame::Wgs84
            && height.abs() * height_unit_scale(&self.space.dimensions) > HEIGHT_LIMIT_METRES;
        if over_wgs84 || height.abs() > f64::MAX.sqrt().sqrt() / 16.0 {
            return Err(invalid("height bound"));
        }
        heights.push(normalize_zero(height));
        Ok(())
    }

    /// One coordinate, -0 normalized to 0, and whether both ordinates are
    /// Python integers.
    fn point<'a>(
        &mut self,
        value: Option<impl AdmissionValue<'a>>,
    ) -> Result<Pos, GeometryRefusal> {
        self.work.charge(1)?;
        self.count += 1;
        if self.count > self.limits.coordinates {
            let detail = self.limits.detail(|| format!("more than {} positions", self.limits.coordinates));
            return Err(self.limits.over(format!("coordinate bound{detail}"), TierBound::Positions));
        }
        let Some(AdmissionView::Array(items)) = value.map(AdmissionValue::view) else {
            return Err(expected_coord_error(self.space));
        };
        if items.len() != admission_step::position_arity(self.heights.is_some()) {
            return Err(expected_coord_error(self.space));
        }
        let mut items = items.into_iter();
        let (Some(x), Some(y)) = (
            items.next().and_then(admission_number),
            items.next().and_then(admission_number),
        ) else {
            return Err(expected_coord_error(self.space));
        };
        if self.space.frame.is_geographic() && !boxes::on_earth(x, y) {
            return Err(expected_coord_error(self.space));
        }
        self.admit_height(items.next().and_then(admission_number))?;
        check_coord_domain(x, y)
    }

    #[allow(clippy::indexing_slicing, reason = "Each position pushed one height, and `i` is in `1..ps.len()`.")]
    fn check_line_edges(
        &mut self,
        ps: &[Pos],
        ring: bool,
        height_start: usize,
    ) -> Result<(), GeometryRefusal> {
        for i in 1..ps.len() {
            let same_z = ring
                || self.heights.as_ref().is_none_or(|h| h[height_start + i - 1] == h[height_start + i]);
            if ps[i - 1] == ps[i] && same_z {
                return Err(invalid("two adjacent positions are equal as doubles"));
            }
            if topology::antipodal_edge(&self.space.frame, ps[i - 1], ps[i], self.work)? {
                return Err(invalid("An edge joins antipodal vertices, which fix no unique arc"));
            }
        }
        Ok(())
    }

    #[allow(clippy::indexing_slicing, reason = "A ring reaching this check has at least four positions and matching heights.")]
    fn check_ring_bounds(&mut self, ps: &[Pos], height_start: usize) -> Result<(), GeometryRefusal> {
        self.rings += 1;
        if self.rings > self.limits.rings {
            let detail = self.limits.detail(|| format!("more than {} rings", self.limits.rings));
            return Err(self.limits.over(format!("ring bound or unclosed ring{detail}"), TierBound::Rings));
        }
        let last = ps.len() - 1;
        let z_mismatch = self.heights.as_ref().is_some_and(|h| h[height_start] != h[height_start + last]);
        if ps[0] != ps[last] || z_mismatch {
            return Err(invalid("ring bound or unclosed ring"));
        }
        Ok(())
    }

    fn line<'a>(
        &mut self,
        value: Option<impl AdmissionValue<'a>>,
        ring: bool,
    ) -> Result<Vec<Pos>, GeometryRefusal> {
        let (count, items) = array(value, self.limits)?;
        self.work.allocate(count.saturating_mul(32))?;
        let height_start = self.heights.as_ref().map_or(0, Vec::len);
        let mut ps = Vec::with_capacity(count);
        for item in items {
            ps.push(self.point(Some(item))?);
        }
        if !ring && ps.is_empty() {
            return Ok(ps);
        }
        if ps.len() < admission_step::line_min_positions(ring) {
            return Err(invalid("short line/ring"));
        }
        self.check_line_edges(&ps, ring, height_start)?;
        if ring {
            self.check_ring_bounds(&ps, height_start)?;
        }
        Ok(ps)
    }

    /// A closed ring of great elliptic arcs (or segments), simple.
    fn ring<'a>(
        &mut self,
        v: impl AdmissionValue<'a>,
    ) -> Result<(Vec<Pos>, arcs::Ring), GeometryRefusal> {
        let ps = self.line(Some(v), true)?;
        let ring = self.work.scoped(|work| {
            work.charge(ps.len())?;
            arcs::Ring::admit(&self.space.frame, &ps, work)
        })?;
        let ring = ring.map_err(invalid)?;
        self.work
            .allocate(ring.vertices().len().saturating_mul(std::mem::size_of::<arcs::Vector>()))?;
        Ok((ps, ring))
    }

    fn polygon<'a>(
        &mut self,
        value: Option<impl AdmissionValue<'a>>,
    ) -> Result<(Vec<Vec<Pos>>, Vec<arcs::Ring>), GeometryRefusal> {
        let (count, items) = array(value, self.limits)?;
        let mut coordinate_rings = Vec::with_capacity(count);
        let mut rings = Vec::with_capacity(count);
        for item in items {
            let (ps, ring) = self.ring(item)?;
            coordinate_rings.push(ps);
            rings.push(ring);
        }
        let geographic = self.space.frame.is_geographic();
        if let Some(defect) = topology::polygon_defect(geographic, &rings, self.work)? {
            return Err(invalid(defect));
        }
        Ok((coordinate_rings, rings))
    }
}

/// Canonical geometry admission in a declared frame and physical limit.
/// Language bindings use this kernel; nothing is repaired.
pub fn admit_geometry(
    value: &Gv,
    space: &GeometrySpace,
    limits: &Limits,
) -> Result<Geometry, GeometryRefusal> {
    admit_coordinates(value, space, limits, &mut GeometryWork::default())
}

fn admit_coordinates<'a>(
    value: impl AdmissionValue<'a>,
    space: &GeometrySpace,
    limits: &Limits,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    admit_coordinates_nested(value, space, limits, work, 0)
}

struct ObjectMembers<V> {
    kind: Kind,
    coordinates: Option<V>,
    geometries: Option<V>,
}

fn parse_object_kind<'a, V: AdmissionValue<'a>>(kind_value: Option<V>) -> Result<Kind, GeometryRefusal> {
    let kind = match kind_value.map(AdmissionValue::view) {
        Some(AdmissionView::String(name)) => Kind::parse(&name),
        _ => None,
    };
    kind.ok_or_else(|| invalid("unsupported geometry type"))
}

fn scan_object_members<'a, V: AdmissionValue<'a>>(
    value: V,
) -> Result<ObjectMembers<V>, GeometryRefusal> {
    let AdmissionView::Object(members) = value.view() else {
        return Err(invalid("expected geometry object"));
    };
    let (mut kind_value, mut coordinates, mut geometries, mut unsupported) = (None, None, None, false);
    for (key, member) in members {
        match key.as_ref() {
            "type" => { kind_value.get_or_insert(member); },
            "coordinates" => { coordinates.get_or_insert(member); },
            "geometries" => { geometries.get_or_insert(member); },
            _ => unsupported = true,
        }
    }
    let kind = parse_object_kind(kind_value)?;
    if !admission_step::object_members_ok(
        kind == Kind::GeometryCollection,
        unsupported,
        coordinates.is_some(),
        geometries.is_some(),
    ) {
        return Err(invalid("unsupported member"));
    }
    Ok(ObjectMembers { kind, coordinates, geometries })
}

fn collection_bound_error(limits: &Limits, code: u8) -> GeometryRefusal {
    match code {
        0 => limits.over("collection component bound".into(), TierBound::Components),
        1 => limits.over("position bound".into(), TierBound::Positions),
        _ => limits.over("ring bound".into(), TierBound::Rings),
    }
}

fn admit_collection<'a>(
    geometries: Option<impl AdmissionValue<'a>>,
    space: &GeometrySpace,
    limits: &Limits,
    work: &mut GeometryWork,
    depth: usize,
) -> Result<Geometry, GeometryRefusal> {
    let (count, members) = array(geometries, limits)?;
    work.allocate(count.saturating_mul(std::mem::size_of::<Geometry>()))?;
    let mut out = Vec::with_capacity(count);
    let (mut components, mut positions, mut rings) = (1usize, 0usize, 0usize);
    for member in members {
        let geometry = work.scoped(|w| admit_coordinates_nested(member, space, limits, w, depth + 1))?;
        let next = admission_step::collection_step(
            components, positions, rings,
            geometry.component_count(), geometry.position_count(), geometry.ring_count(),
            limits.ring_coordinates, limits.coordinates, limits.rings,
        )
        .map_err(|code| collection_bound_error(limits, code))?;
        (components, positions, rings) = next;
        work.allocate(geometry.retained_bytes())?;
        out.push(geometry);
    }
    Ok(Geometry {
        space: space.clone(),
        kind: Kind::GeometryCollection,
        coords: Coords::Collection(out),
        heights: (!space.is_ground()).then(Vec::new),
    })
}

fn admit_multipoint<'a>(
    admission: &mut Admission<'_, '_>,
    coordinates: Option<impl AdmissionValue<'a>>,
) -> Result<Coords, GeometryRefusal> {
    let (count, items) = array(coordinates, admission.limits)?;
    admission.work.allocate(count.saturating_mul(std::mem::size_of::<Option<Pos>>()))?;
    let ps = items
        .map(|x| {
            admission.work.charge(1)?;
            if is_empty_array(x) { Ok(None) } else { admission.point(Some(x)).map(Some) }
        })
        .collect::<Result<Vec<_>, GeometryRefusal>>()?;
    Ok(Coords::MultiPoint(ps))
}

fn admit_multipolygon<'a>(
    admission: &mut Admission<'_, '_>,
    coordinates: Option<impl AdmissionValue<'a>>,
) -> Result<Coords, GeometryRefusal> {
    let (_, items) = array(coordinates, admission.limits)?;
    let (ps, rings): (Vec<_>, Vec<_>) = items
        .map(|x| admission.polygon(Some(x)))
        .collect::<Result<Vec<_>, GeometryRefusal>>()?
        .into_iter()
        .unzip();
    let geographic = admission.space.frame.is_geographic();
    let parts: Vec<&[arcs::Ring]> = rings.iter().map(Vec::as_slice).collect();
    if parts.len() > 1 && topology::parts_overlap(geographic, &parts, admission.work)? {
        return Err(invalid("multipart polygons must be disjoint"));
    }
    Ok(Coords::Polygons(ps))
}

fn admit_point_coords<'a>(
    admission: &mut Admission<'_, '_>,
    coordinates: Option<impl AdmissionValue<'a>>,
) -> Result<Coords, GeometryRefusal> {
    if coordinates.is_some_and(is_empty_array) {
        Ok(Coords::Empty)
    } else {
        Ok(Coords::Point(admission.point(coordinates)?))
    }
}

fn admit_multilinestring<'a>(
    admission: &mut Admission<'_, '_>,
    coordinates: Option<impl AdmissionValue<'a>>,
) -> Result<Coords, GeometryRefusal> {
    let (_, items) = array(coordinates, admission.limits)?;
    Ok(Coords::Lines(items.map(|x| admission.line(Some(x), false)).collect::<Result<Vec<_>, _>>()?))
}

fn admit_kind_coords<'a>(
    kind: Kind,
    admission: &mut Admission<'_, '_>,
    coordinates: Option<impl AdmissionValue<'a>>,
) -> Result<Coords, GeometryRefusal> {
    match kind {
        Kind::Point => admit_point_coords(admission, coordinates),
        Kind::MultiPoint => admit_multipoint(admission, coordinates),
        Kind::LineString => Ok(Coords::Points(admission.line(coordinates, false)?)),
        Kind::MultiLineString => admit_multilinestring(admission, coordinates),
        Kind::Polygon => Ok(Coords::Lines(admission.polygon(coordinates)?.0)),
        Kind::MultiPolygon => admit_multipolygon(admission, coordinates),
        Kind::GeometryCollection => Err(invalid("unsupported geometry type")),
    }
}

fn admit_non_collection<'a>(
    kind: Kind,
    coordinates: Option<impl AdmissionValue<'a>>,
    space: &GeometrySpace,
    limits: &Limits,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    let mut admission = Admission {
        limits,
        space,
        work,
        count: 0,
        rings: 0,
        heights: (!space.is_ground()).then(Vec::new),
    };
    let coords = admit_kind_coords(kind, &mut admission, coordinates)?;
    let mut geometry = Geometry::new(kind, coords, space.clone());
    geometry.heights = admission.heights;
    Ok(geometry)
}

fn admit_coordinates_nested<'a>(
    value: impl AdmissionValue<'a>,
    space: &GeometrySpace,
    limits: &Limits,
    work: &mut GeometryWork,
    depth: usize,
) -> Result<Geometry, GeometryRefusal> {
    if !admission_step::admit_depth_ok(depth, 16) {
        return Err(limits.over("geometry collection nesting exceeds 16".into(), TierBound::Depth));
    }
    space.validate_kernel()?;
    work.charge(1)?;
    work.allocate(space.retained_bytes())?;
    let members = scan_object_members(value)?;
    let size = work.scoped(|work| {
        work.allocate(256)?;
        json_length(value, work, 0)
    })?;
    if size > limits.bytes {
        let detail = limits.detail(|| format!("{size} bytes, at most {}", limits.bytes));
        return Err(limits.over(format!("byte bound{detail}"), TierBound::Bytes));
    }
    if members.kind == Kind::GeometryCollection {
        return admit_collection(members.geometries, space, limits, work, depth);
    }
    admit_non_collection(members.kind, members.coordinates, space, limits, work)
}

// ------------------------------------------------------------------ topology

pub use topology::regions::Rel;

/// The point at parameter t of segment a-b (a and b exactly at 0 and 1).
pub fn point_along(a: Pos, b: Pos, t: f64) -> Pos {
    if t == 0.0 {
        a
    } else if t == 1.0 {
        b
    } else {
        [a[0] + t * (b[0] - a[0]), a[1] + t * (b[1] - a[1])]
    }
}

// ------------------------------------------------------------------ numerics

pub(crate) fn square(x: f64) -> f64 {
    x * x
}

/// The canonical JSON encoding: compact separators, members in their stored
/// order, UTF-8 text, and numbers in ECMAScript's shortest round-trip form.
pub mod json {
    use serde_json::Value;

    /// Shortest round-trip decimal digits of a positive finite number and
    /// the position of its decimal point.
    #[allow(
        clippy::expect_used,
        clippy::indexing_slicing,
        reason = "The shortest text of a finite binary64 is at most 17 ASCII digits and an exponent."
    )]
    fn shortest(x: f64, digits: &mut [u8; 17]) -> (&str, i32) {
        let mut text = std::io::Cursor::new([0; 32]);
        std::io::Write::write_fmt(&mut text, format_args!("{x:e}")).expect("fits binary64");
        let length = text.position() as usize;
        let text = std::str::from_utf8(&text.get_ref()[..length]).expect("ASCII decimal");
        let (mantissa, exponent) = text.split_once('e').expect("exponent form");
        let mut count = 0;
        for digit in mantissa.bytes().filter(|&byte| byte != b'.') {
            digits[count] = digit;
            count += 1;
        }
        while count > 1 && digits[count - 1] == b'0' {
            count -= 1;
        }
        let digits = std::str::from_utf8(&digits[..count]).expect("ASCII decimal digits");
        (digits, exponent.parse::<i32>().expect("exponent") + 1)
    }

    pub(crate) fn number_len(x: f64) -> usize {
        if x == 0.0 {
            return 1;
        }
        let mut scratch = [0; 17];
        let (digits, point) = shortest(x.abs(), &mut scratch);
        let exp_digits = super::decimal_digits((point - 1).unsigned_abs() as u64);
        let body = super::admission_step::json_number_body_len(digits.len(), point, exp_digits);
        usize::from(x < 0.0) + body
    }

    fn format_scientific(sign: &str, digits: &str, point: i32) -> String {
        let e = point - 1;
        let (first, rest) = digits.split_at(1);
        let fraction = if rest.is_empty() { String::new() } else { format!(".{rest}") };
        format!("{sign}{first}{fraction}e{}{}", if e >= 0 { '+' } else { '-' }, e.abs())
    }

    fn format_fixed(sign: &str, digits: &str, point: i32) -> Option<String> {
        let k = digits.len() as i32;
        if k <= point && point <= 21 {
            return Some(format!("{sign}{digits}{}", "0".repeat((point - k) as usize)));
        }
        if 0 < point && point <= 21 {
            let (whole, fraction) = digits.split_at(point as usize);
            return Some(format!("{sign}{whole}.{fraction}"));
        }
        if -6 < point && point <= 0 {
            return Some(format!("{sign}0.{}{digits}", "0".repeat((-point) as usize)));
        }
        None
    }

    /// ECMAScript `Number::toString` of a finite double; zero of either sign
    /// is `0`.
    pub fn number(x: f64) -> String {
        if x == 0.0 {
            return "0".into();
        }
        let mut scratch = [0; 17];
        let (digits, point) = shortest(x.abs(), &mut scratch);
        let sign = if x < 0.0 { "-" } else { "" };
        match format_fixed(sign, digits, point) {
            Some(text) => text,
            None => format_scientific(sign, digits, point),
        }
    }

    fn hex_nibble(nibble: u32) -> char {
        match nibble & 0xf {
            0..=9 => char::from(b'0' + (nibble & 0xf) as u8),
            n => char::from(b'a' + (n - 10) as u8),
        }
    }

    fn push_control_escape(code: u32, out: &mut String) {
        out.push_str("\\u00");
        out.push(hex_nibble(code >> 4));
        out.push(hex_nibble(code));
    }

    fn named_json_escape(c: char) -> Option<&'static str> {
        Some(match c {
            '"' => "\\\"",
            '\\' => "\\\\",
            '\n' => "\\n",
            '\r' => "\\r",
            '\t' => "\\t",
            '\u{8}' => "\\b",
            '\u{c}' => "\\f",
            _ => return None,
        })
    }

    fn push_escaped_char(c: char, out: &mut String) {
        if let Some(escaped) = named_json_escape(c) {
            out.push_str(escaped);
        } else if (c as u32) < 0x20 {
            push_control_escape(c as u32, out);
        } else {
            out.push(c);
        }
    }

    /// A JSON string: `"`, `\` and controls escaped, other text as UTF-8.
    pub fn string(s: &str, out: &mut String) {
        out.push('"');
        for c in s.chars() {
            push_escaped_char(c, out);
        }
        out.push('"');
    }

    fn write_array(items: &[Value], out: &mut String) {
        out.push('[');
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            write_value(item, out);
        }
        out.push(']');
    }

    fn write_object(members: &serde_json::Map<String, Value>, out: &mut String) {
        out.push('{');
        for (i, (k, v)) in members.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            string(k, out);
            out.push(':');
            write_value(v, out);
        }
        out.push('}');
    }

    fn write_number(n: &serde_json::Number, out: &mut String) {
        match n.as_f64() {
            Some(f) if n.is_f64() => out.push_str(&number(f)),
            _ => out.push_str(&n.to_string()),
        }
    }

    fn write_value(value: &Value, out: &mut String) {
        match value {
            Value::Null => out.push_str("null"),
            Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Number(n) => write_number(n, out),
            Value::String(s) => string(s, out),
            Value::Array(items) => write_array(items, out),
            Value::Object(members) => write_object(members, out),
        }
    }

    /// The canonical text of a JSON value.
    pub fn write(value: &Value) -> String {
        let mut out = String::new();
        write_value(value, &mut out);
        out
    }
}

/// One point estimate. Null accuracy is unknown, independent of index tiers.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Position {
    pub point: Pos,
    pub accuracy_m: Option<f64>,
}

pub fn admit_position_with_work(
    value: &Gv,
    declaration: &GeometryDeclaration,
    work: &mut GeometryWork,
) -> Result<Position, GeometryRefusal> {
    admit_position_input(value, declaration, work)
}

fn admit_position_accuracy<'a>(
    value: Option<impl AdmissionValue<'a>>,
) -> Result<Option<f64>, GeometryRefusal> {
    if let Some(value) = value
        && matches!(value.view(), AdmissionView::Null)
    {
        return Ok(None);
    }
    value
        .and_then(admission_number)
        .filter(|radius| *radius >= 0.0)
        .map(Some)
        .ok_or_else(|| invalid("Accuracy must be finite non-negative metres or explicit null"))
}

pub fn admit_position_input<'a>(
    value: impl AdmissionValue<'a>,
    declaration: &GeometryDeclaration,
    work: &mut GeometryWork,
) -> Result<Position, GeometryRefusal> {
    if !declaration.space.is_ground() {
        return Err(invalid("Positions require XY coordinates"));
    }
    let AdmissionView::Object(mut object) = value.view() else {
        return Err(invalid("A position is an object"));
    };
    let (Some(first), Some(second), None) = (object.next(), object.next(), object.next()) else {
        return Err(invalid("A position has point and accuracy_m"));
    };
    let fields = [first, second];
    let field = |name: &str| fields.iter().find(|(k, _)| k.as_ref() == name).map(|(_, v)| *v);
    let accuracy_m = admit_position_accuracy(field("accuracy_m"))?;
    let point = field("point").ok_or_else(|| invalid("A position requires a point"))?;
    let geometry = admit_declared_input(point, &[Kind::Point], declaration, work)?;
    let Coords::Point(point) = geometry.coords else {
        return Err(invalid("A position requires a Point"));
    };
    Ok(Position { point, accuracy_m })
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_key;
pub use spatial_key::{KeyRange, holds_key};
mod errors;
pub mod spatial_index;
pub mod spatial_read;
