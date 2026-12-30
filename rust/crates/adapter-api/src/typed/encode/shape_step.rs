//! Bind the wire decisions to the original typed query and filter variants.

use rtdb_read::{
    filter::{KeysetSide, OrderKey},
    query::{Projection, SeriesDirection, Shape},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::encode_step::{self, JoinSource};

/// Only fusion reads its predicates from the components instead of the request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (*shape) is Fuse { None } else { Some(predicate) },
))]
pub(super) fn predicate_step<P>(shape: &Shape, predicate: P) -> Option<P> {
    encode_step::outer_predicate(matches!(shape, Shape::Fuse { .. }), predicate)
}

/// A row cursor belongs to the left page, even when its key is empty.
/// A text ranking reserves its own index name and retains the complete ranking.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *shape {
        Shape::Rows { project, order, limit, after } => match out {
            JoinSource::Rows { fields, limit: bound, continued } =>
                *fields.0 == project && fields.1@ == order@ && bound == limit && (continued <==> after is Some),
            _ => false,
        },
        Shape::Text { index, .. } =>
            out matches JoinSource::Text(name, rank) && name@ == index@ && rank == shape,
        Shape::Vector { .. } => out == JoinSource::Vector(shape),
        Shape::Spatial { .. } => out == JoinSource::Spatial(shape),
        _ => out is Other,
    },
))]
pub(super) fn join_source_step(shape: &Shape) -> JoinSource<'_, (&Projection, &[OrderKey]), &Shape> {
    match shape {
        Shape::Rows { project, order, limit, after } => JoinSource::Rows {
            fields: (project, order.as_slice()), limit: *limit, continued: after.is_some(),
        },
        Shape::Text { index, .. } => JoinSource::Text(index.as_str(), shape),
        Shape::Vector { .. } => JoinSource::Vector(shape),
        Shape::Spatial { .. } => JoinSource::Spatial(shape),
        Shape::InstantSeries { .. } | Shape::Count | Shape::Aggregate { .. } | Shape::Total { .. }
        | Shape::Fuse { .. } | Shape::Describe | Shape::UnitRows { .. } | Shape::PrimaryRows { .. }
        | Shape::CompleteCount | Shape::CountContributors(_) | Shape::CompleteGroups { .. }
        | Shape::StrictScan { .. } | Shape::SpatialJoin { .. } | Shape::NearestJoin { .. }
        | Shape::CorrelatedSpatialJoin { .. } => JoinSource::Other,
    }
}

/// Keep the key and an explicit side, including the zero tag for an exclusive lower bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == Some(key),
    out.1 == match side {
        KeysetSide::After => Some(0i32),
        KeysetSide::Through => Some(1i32),
    },
))]
pub(super) fn wire_keyset_step<K>(key: K, side: KeysetSide) -> (Option<K>, Option<i32>) {
    let through = match side {
        KeysetSide::After => false,
        KeysetSide::Through => true,
    };
    encode_step::keyset_bound_step(key, through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *direction {
        SeriesDirection::Ascending => out == 1,
        SeriesDirection::Descending => out == 2,
    },
))]
pub(super) fn series_direction_step(direction: &SeriesDirection) -> i32 {
    let descending = match direction {
        SeriesDirection::Ascending => false,
        SeriesDirection::Descending => true,
    };
    encode_step::series_direction(descending)
}
