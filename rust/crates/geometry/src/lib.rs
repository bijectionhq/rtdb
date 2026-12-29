//! Datum geometry with RTDB's spatial read and error boundary.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod errors;
pub mod spatial_read;

pub use bijection_geometry::{
    AdmissionArray, AdmissionValue, AdmissionView, CoordinateFrame, Coords, Dimensions,
    Geometry, GeometryBound, GeometryDeclaration, GeometryError, GeometryErrorKind,
    GeometryOperation, GeometryRefusal, GeometryRefusalCode, GeometrySpace, GeometryWork,
    GeometryWorkUsage, Gv, HEIGHT_LIMIT_METRES, KeyRange, Kind, LARGE, Limits, LinearUnit,
    NumericalPolicy, Pos, Position, Positive, Rel, STANDARD, SegmentModel, Size, TOLERANCE,
    TierBound, TopologyModel, VerticalReference, WorkObserver, admit, admit_declared_input,
    admit_declared_with_work, admit_geometry, admit_position_input, admit_position_with_work,
    admit_value, admit_value_input, admit_value_with_work, arcs, binding, bounds_generated,
    boxes_meet, cells, centroid, charge_native_input, construction, edge_box, encounters,
    extent, generator, geodesy, geojson, holds_key, invalid, js_json, json, libm, measure,
    number, operations, planar, point_along, predicates, raster, space, spatial_index,
    trajectory, union, unsupported_space, utm, wkb, wkt,
};
