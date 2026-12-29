//! Geometry anomalies shared by index and scalar reads.

use bijection_geometry::{GeometryError, GeometryErrorKind};
use rtdb_value::error::{Anomaly, Code, Kind};

pub const INVALID_SPATIAL: Code = rtdb_value::errors::INVALID_GEOMETRY;
pub const SPATIAL_WORK_LIMIT: Code = Code::new(
    "rtdb.spatial/work-limit",
    Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
);

pub fn geometry_error(error: impl Into<GeometryError>) -> Anomaly {
    let GeometryError { kind, message } = error.into();
    let code = match kind {
        GeometryErrorKind::Invalid => INVALID_SPATIAL,
        GeometryErrorKind::WorkLimit => SPATIAL_WORK_LIMIT,
    };
    Anomaly::from_code(code, message)
}
