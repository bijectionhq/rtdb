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
