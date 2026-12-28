//! Measurements and point ordinates can have no result even when every input is present.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::scalar_id::ScalarId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn measurement(id: ScalarId) -> bool {
    id is StDistance || id is SpatialDistance || id is StLength || id is StArea || id is StPerimeter
        || id is StX || id is StY
        || id is StXMin || id is StYMin || id is StXMax || id is StYMax || id is StGeometryN
        || id is StAzimuth || id is StLineLocatePoint
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == measurement(id)))]
pub(super) fn intrinsically_nullable(id: ScalarId) -> bool {
    matches!(id, ScalarId::StDistance | ScalarId::SpatialDistance | ScalarId::StLength | ScalarId::StArea)
        || matches!(id, ScalarId::StPerimeter | ScalarId::StX | ScalarId::StY)
        || matches!(id, ScalarId::StXMin | ScalarId::StYMin | ScalarId::StXMax | ScalarId::StYMax | ScalarId::StGeometryN)
        || matches!(id, ScalarId::StAzimuth | ScalarId::StLineLocatePoint)
}
