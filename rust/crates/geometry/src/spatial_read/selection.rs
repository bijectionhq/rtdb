//! Candidate selection and the reference indexes that exact refinement needs.

use crate::predicates::{Classification, CoverPredicate, TopologyPredicate};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Predicate {
    All,
    Topology(TopologyPredicate),
    WithinDistance(f64),
    Classification(Classification),
    Nearest {
        radius_m: Option<f64>,
        reported_center: bool,
    },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Predicate {
    /// A predicate that can match anywhere must see the whole place.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match self {
            Self::All => out is None,
            Self::Topology(operation) => if operation is Disjoint {
                out is None
            } else {
                out == Some(CoverPredicate::Touches)
            },
            Self::WithinDistance(distance_m) => out == Some(CoverPredicate::Within { distance_m }),
            Self::Nearest { radius_m, .. } => match radius_m {
                Some(distance_m) => out == Some(CoverPredicate::Within { distance_m }),
                None => out is None,
            },
            Self::Classification(place) => match place {
                Classification::Inside => out == Some(CoverPredicate::ClassifyInside),
                Classification::Uncertain => out == Some(CoverPredicate::Classify),
                Classification::Outside | Classification::Unknown => out is None,
            },
        },
    ))]
    pub fn cover_predicate(self) -> Option<CoverPredicate> {
        Some(match self {
            Self::All
            | Self::Classification(Classification::Outside | Classification::Unknown)
            | Self::Nearest { radius_m: None, .. } => return None,
            Self::Topology(operation) => {
                if operation.apart(false, false) {
                    return None;
                }
                CoverPredicate::Touches
            }
            Self::WithinDistance(distance_m)
            | Self::Nearest {
                radius_m: Some(distance_m),
                ..
            } => CoverPredicate::Within { distance_m },
            Self::Classification(Classification::Inside) => CoverPredicate::ClassifyInside,
            Self::Classification(Classification::Uncertain) => CoverPredicate::Classify,
        })
    }

    /// Only nearest orders results from a point origin.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (point || !(self is Nearest)),
    ))]
    pub(super) fn accepts_origin(self, point: bool) -> bool {
        !matches!(self, Self::Nearest { .. }) || point
    }

    /// The point and segment indexes to reserve before preparing either one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0 == !(self is All || self is Classification),
            out.1 == (self is WithinDistance || self is Nearest),
            out.1 ==> out.0,
    ))]
    pub(super) fn reference_indexes(self) -> (bool, bool) {
        match self {
            Self::All | Self::Classification(_) => (false, false),
            Self::Topology(_) => (true, false),
            Self::WithinDistance(_) | Self::Nearest { .. } => (true, true),
        }
    }
}

/// Even an observation of unknown accuracy needs permission to rank its reported centre.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reported_center || accuracy is None),
))]
pub(super) fn rankable(accuracy: Option<Option<f64>>, reported_center: bool) -> bool {
    accuracy.is_none() || reported_center
}

/// The distance engine supplies no score for a nonfinite measurement.
/// Bounded ranking and exact distance filtering use the same closed interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires crate::float::ieee(),
    ensures match measured {
        None => out is None,
        Some(distance) => match radius_m {
            None => out == Some(distance),
            Some(limit) => if distance.ieee_le(limit) { out == Some(distance) } else { out is None },
        },
    },
))]
pub(super) fn within_radius(measured: Option<f64>, radius_m: Option<f64>) -> Option<f64> {
    let Some(distance) = measured else { return None };
    match radius_m {
        None => Some(distance),
        Some(limit) => if !crate::float::at_most(distance, limit) { None } else { Some(distance) },
    }
}
