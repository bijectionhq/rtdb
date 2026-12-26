//! Operand, request and reservation decisions for an exact spatial read.

use super::selection::Predicate;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DistanceKind {
    Nearest,
    Within,
    Other,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArgumentFault {
    UnexpectedCenter,
    UnexpectedRadius,
    MissingRadius,
}

/// Only a tagged observation must be a nonempty point, even when its accuracy is unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (accuracy is None || point),
))]
pub(super) fn is_readable(accuracy: Option<Option<f64>>, point: bool) -> bool {
    point || accuracy.is_none()
}

/// The caller checks the radius word before checking how the operation uses it.
/// A request without distance arguments continues to the topology and classification grammar.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match kind {
        DistanceKind::Nearest => out == Ok(Some(Predicate::Nearest { radius_m, reported_center })),
        DistanceKind::Within => if reported_center {
            out == Err(ArgumentFault::UnexpectedCenter)
        } else {
            match radius_m {
                Some(limit) => out == Ok(Some(Predicate::WithinDistance(limit))),
                None => out == Err(ArgumentFault::MissingRadius),
            }
        },
        DistanceKind::Other => if reported_center {
            out == Err(ArgumentFault::UnexpectedCenter)
        } else if radius_m is Some {
            out == Err(ArgumentFault::UnexpectedRadius)
        } else {
            out == Ok(None)
        },
    },
))]
pub(super) fn distance_request(
    kind: DistanceKind, radius_m: Option<f64>, reported_center: bool,
) -> Result<Option<Predicate>, ArgumentFault> {
    if !matches!(kind, DistanceKind::Nearest) && reported_center {
        return Err(ArgumentFault::UnexpectedCenter);
    }
    match kind {
        DistanceKind::Nearest => Ok(Some(Predicate::Nearest { radius_m, reported_center })),
        DistanceKind::Within => match radius_m {
            Some(limit) => Ok(Some(Predicate::WithinDistance(limit))),
            None => Err(ArgumentFault::MissingRadius),
        },
        DistanceKind::Other => match radius_m {
            Some(_) => Err(ArgumentFault::UnexpectedRadius),
            None => Ok(None),
        },
    }
}

/// Each requested index contributes its own upper bound before either index is built.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let p = match points { Some(bytes) => bytes as int, None => 0int };
        let s = match segments { Some(bytes) => bytes as int, None => 0int };
        if p + s > usize::MAX { usize::MAX as int } else { p + s }
    },
))]
pub(super) fn reference_bytes(points: Option<usize>, segments: Option<usize>) -> usize {
    let point_bytes = match points { Some(bytes) => bytes, None => 0 };
    match segments {
        Some(bytes) => point_bytes.saturating_add(bytes),
        None => point_bytes,
    }
}

/// Preparation only adds retained bytes. Settle the increment alone against the reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before <= after,
    ensures before + out == after,
))]
pub(super) fn reference_growth(before: usize, after: usize) -> usize {
    after - before
}
