//! Selection of the admission rules for a request.
use super::{Kind, Shape, Use};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Route { Rows, Fold, Known(Kind) }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum ColumnIssue { Group, Missing, Measure, Probe(ProbeIssue) }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum ProbeIssue { Vector(usize), Origin }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum CursorRule<T> { Primary, Absent, Ordered(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *shape {
        Shape::Describe => Route::Known(Kind::Describe),
        Shape::InstantSeries { .. } => Route::Known(Kind::Series),
        Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::UnitRows { .. } | Shape::StrictScan { .. } => Route::Rows,
        Shape::Count | Shape::CompleteCount | Shape::Aggregate { .. } | Shape::CompleteGroups { .. } => Route::Fold,
        Shape::CountContributors(_) => Route::Known(Kind::CountContributors),
        Shape::Total { .. } => Route::Known(Kind::Total),
        Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. } => Route::Known(Kind::Ranked),
        Shape::Fuse { .. } | Shape::SpatialJoin { .. } | Shape::CorrelatedSpatialJoin { .. } | Shape::NearestJoin { .. } => Route::Known(Kind::Composed),
    },
))]
pub(super) fn route(shape: &Shape) -> Route {
    match shape {
        Shape::Describe => Route::Known(Kind::Describe),
        Shape::InstantSeries { .. } => Route::Known(Kind::Series),
        Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::UnitRows { .. } | Shape::StrictScan { .. } => Route::Rows,
        Shape::Count | Shape::CompleteCount | Shape::Aggregate { .. } | Shape::CompleteGroups { .. } => Route::Fold,
        Shape::CountContributors(_) => Route::Known(Kind::CountContributors),
        Shape::Total { .. } => Route::Known(Kind::Total),
        Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. } => Route::Known(Kind::Ranked),
        Shape::Fuse { .. } | Shape::SpatialJoin { .. } | Shape::CorrelatedSpatialJoin { .. } | Shape::NearestJoin { .. } => Route::Known(Kind::Composed),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match used {
        Use::Grouped => ColumnIssue::Group,
        Use::Nearest(len) => if missing { ColumnIssue::Missing } else { ColumnIssue::Probe(ProbeIssue::Vector(len)) },
        Use::Origin => if missing { ColumnIssue::Missing } else { ColumnIssue::Probe(ProbeIssue::Origin) },
        Use::Shown | Use::Extreme | Use::Summed => if missing { ColumnIssue::Missing } else { ColumnIssue::Measure },
    },
))]
pub(super) fn column_issue(used: Use, missing: bool) -> ColumnIssue {
    match used {
        Use::Grouped => ColumnIssue::Group,
        _ if missing => ColumnIssue::Missing,
        Use::Shown | Use::Extreme | Use::Summed => ColumnIssue::Measure,
        Use::Nearest(len) => ColumnIssue::Probe(ProbeIssue::Vector(len)),
        Use::Origin => ColumnIssue::Probe(ProbeIssue::Origin),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if primary { CursorRule::Primary } else {
        match cursor { Some(key) => CursorRule::Ordered(key), None => CursorRule::Absent }
    },
))]
pub(super) fn cursor_rule<T>(primary: bool, cursor: Option<T>) -> CursorRule<T> {
    if primary { return CursorRule::Primary; }
    match cursor {
        Some(key) => CursorRule::Ordered(key),
        None => CursorRule::Absent,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (posting == Some(true)),
))]
pub(super) fn unit_named(posting: Option<bool>) -> bool {
    posting.unwrap_or(false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (approximate != Some(false)),
))]
pub(super) fn recall_fits(approximate: Option<bool>) -> bool {
    approximate.unwrap_or(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (*shape matches Shape::Total { frame: Some(frame), .. } && frame.moving_valid_time),
))]
pub(super) fn moving_frame(shape: &Shape) -> bool {
    matches!(shape, Shape::Total { frame: Some(frame), .. } if frame.moving_valid_time)
}
