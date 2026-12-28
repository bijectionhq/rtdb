//! Geometry anomalies shared by index and scalar reads.

use rtdb_value::error::{Code, Kind};

pub const INVALID_SPATIAL: Code = rtdb_value::errors::INVALID_GEOMETRY;
pub const SPATIAL_WORK_LIMIT: Code = Code::new(
    "rtdb.spatial/work-limit",
    Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
);
