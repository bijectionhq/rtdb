#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{BoxRelation, F64, SpatialArea, SpatialRelation};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Operand<'a> {
    Bounds(F64, F64, F64, F64, BoxRelation),
    Point(F64, F64, Option<F64>),
    Geometry(&'a Vec<u8>, Option<F64>),
    Region(&'a Vec<u8>, SpatialRelation, Option<F64>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *area {
        SpatialArea::Within { west, south, east, north } => Operand::Bounds(west, south, east, north, BoxRelation::Intersects),
        SpatialArea::CoveredByBox { west, south, east, north } => Operand::Bounds(west, south, east, north, BoxRelation::CoveredBy),
        SpatialArea::Near { lon, lat, radius_m } => Operand::Point(lon, lat, Some(radius_m)),
        SpatialArea::Knn { lon, lat } => Operand::Point(lon, lat, None),
        SpatialArea::NearGeometry { wkb, radius_m } => Operand::Geometry(&wkb, radius_m),
        SpatialArea::Intersects { wkb, relation, distance_m } => Operand::Region(&wkb, relation, distance_m),
    },
))]
pub(super) fn operand(area: &SpatialArea) -> Operand<'_> {
    match area {
        SpatialArea::Within { west, south, east, north } => Operand::Bounds(*west, *south, *east, *north, BoxRelation::Intersects),
        SpatialArea::CoveredByBox { west, south, east, north } => Operand::Bounds(*west, *south, *east, *north, BoxRelation::CoveredBy),
        SpatialArea::Near { lon, lat, radius_m } => Operand::Point(*lon, *lat, Some(*radius_m)),
        SpatialArea::Knn { lon, lat } => Operand::Point(*lon, *lat, None),
        SpatialArea::NearGeometry { wkb, radius_m } => Operand::Geometry(wkb, *radius_m),
        SpatialArea::Intersects { wkb, relation, distance_m } => Operand::Region(wkb, *relation, *distance_m),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reach { None => radius, Some(r) => r },
))]
pub(super) fn cover_distance<T>(reach: Option<T>, radius: T) -> T {
    match reach { Some(r) => r, None => radius }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held { Some(zero) } else { None },
))]
pub(super) fn region_score<T>(held: bool, zero: T) -> Option<T> {
    if !held { None } else { Some(zero) }
}
