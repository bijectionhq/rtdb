//! Spatial filters, rankings and joins share the same nine relation tags.

use rtdb_read::query::SpatialRelation;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn relation_code(relation: SpatialRelation, tag: i32) -> bool {
    ||| relation is Intersects && tag == 0
    ||| relation is Within && tag == 1
    ||| relation is CoveredBy && tag == 2
    ||| relation is Contains && tag == 3
    ||| relation is Covers && tag == 4
    ||| relation is Touches && tag == 5
    ||| relation is Crosses && tag == 6
    ||| relation is Overlaps && tag == 7
    ||| relation is Equals && tag == 8
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures relation_code(relation, out)))]
pub(super) fn relation_tag_step(relation: SpatialRelation) -> i32 {
    match relation {
        SpatialRelation::Intersects => 0,
        SpatialRelation::Within => 1,
        SpatialRelation::CoveredBy => 2,
        SpatialRelation::Contains => 3,
        SpatialRelation::Covers => 4,
        SpatialRelation::Touches => 5,
        SpatialRelation::Crosses => 6,
        SpatialRelation::Overlaps => 7,
        SpatialRelation::Equals => 8,
    }
}

/// Omission selects intersection. An explicit unknown tag cannot select a default.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match raw {
        None => out == Some(SpatialRelation::Intersects),
        Some(tag) => {
            &&& (out is Some) <==> (0 <= tag && tag <= 8)
            &&& out matches Some(relation) ==> relation_code(relation, tag)
        },
    },
))]
pub(super) fn relation_step(raw: Option<i32>) -> Option<SpatialRelation> {
    match raw {
        None | Some(0) => Some(SpatialRelation::Intersects),
        Some(1) => Some(SpatialRelation::Within),
        Some(2) => Some(SpatialRelation::CoveredBy),
        Some(3) => Some(SpatialRelation::Contains),
        Some(4) => Some(SpatialRelation::Covers),
        Some(5) => Some(SpatialRelation::Touches),
        Some(6) => Some(SpatialRelation::Crosses),
        Some(7) => Some(SpatialRelation::Overlaps),
        Some(8) => Some(SpatialRelation::Equals),
        Some(_) => None,
    }
}
