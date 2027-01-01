#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{Compared, Shape};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *shape {
        Shape::InstantSeries { .. } | Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::Total { .. }
        | Shape::Spatial { .. } | Shape::Vector { .. } | Shape::Text { .. } => Compared::Rows,
        Shape::CompleteCount | Shape::CompleteGroups { .. } => Compared::Committed,
        Shape::Count | Shape::Aggregate { .. } => Compared::Aggregate,
        Shape::Fuse { .. } => Compared::Fused { shared },
        Shape::Describe | Shape::UnitRows { .. } | Shape::CountContributors(_) | Shape::StrictScan { .. }
        | Shape::SpatialJoin { .. } | Shape::NearestJoin { .. } | Shape::CorrelatedSpatialJoin { .. } => Compared::Never,
    },
))]
pub(super) fn comparison_kind(shape: &Shape, shared: bool) -> Compared {
    match shape {
        Shape::InstantSeries { .. } | Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::Total { .. }
        | Shape::Spatial { .. } | Shape::Vector { .. } | Shape::Text { .. } => Compared::Rows,
        Shape::CompleteCount | Shape::CompleteGroups { .. } => Compared::Committed,
        Shape::Count | Shape::Aggregate { .. } => Compared::Aggregate,
        Shape::Fuse { .. } => Compared::Fused { shared },
        Shape::Describe | Shape::UnitRows { .. } | Shape::CountContributors(_) | Shape::StrictScan { .. }
        | Shape::SpatialJoin { .. } | Shape::NearestJoin { .. } | Shape::CorrelatedSpatialJoin { .. } => Compared::Never,
    }
}
