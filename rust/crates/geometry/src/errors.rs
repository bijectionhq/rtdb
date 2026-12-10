//! Geometry anomalies shared by index and scalar reads.

use rtdb_value::error::{Code, IncorrectKind, Kind};

pub const INVALID_SPATIAL: Code = Code::new(
    "rtdb.spatial/invalid",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SPATIAL_WORK_LIMIT: Code = Code::new(
    "rtdb.spatial/work-limit",
    Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable),
);
