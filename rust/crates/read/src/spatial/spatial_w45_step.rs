//! Spatial admission and the exact predicate needed for a stored point.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::TopologyPredicate;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The stored geometry is the first operand and the query region is the second.
/// Every supported relation implies contact for nonempty geometries.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SpatialRelation {
    Intersects,
    Within,
    CoveredBy,
    Contains,
    Covers,
    Touches,
    Crosses,
    Overlaps,
    Equals,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition that the default is Intersects.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for SpatialRelation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Intersects))]
    fn default() -> Self { Self::Intersects }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn topology(relation: SpatialRelation) -> TopologyPredicate {
    match relation {
        SpatialRelation::Intersects => TopologyPredicate::Intersects,
        SpatialRelation::Within => TopologyPredicate::Within,
        SpatialRelation::CoveredBy => TopologyPredicate::CoveredBy,
        SpatialRelation::Contains => TopologyPredicate::Contains,
        SpatialRelation::Covers => TopologyPredicate::Covers,
        SpatialRelation::Touches => TopologyPredicate::Touches,
        SpatialRelation::Crosses => TopologyPredicate::Crosses,
        SpatialRelation::Overlaps => TopologyPredicate::Overlaps,
        SpatialRelation::Equals => TopologyPredicate::Equals,
    }
}

pub(super) open spec fn allows_radius(relation: SpatialRelation, supplied: bool) -> bool {
    !supplied || (relation is Intersects)
}

pub(super) open spec fn needs_topology(relation: SpatialRelation) -> bool {
    !(topology(relation) is Intersects) && !(topology(relation) is CoveredBy)
}

}

impl SpatialRelation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == topology(self),
    ))]
    pub fn predicate(self) -> TopologyPredicate {
        match self {
            Self::Intersects => TopologyPredicate::Intersects,
            Self::Within => TopologyPredicate::Within,
            Self::CoveredBy => TopologyPredicate::CoveredBy,
            Self::Contains => TopologyPredicate::Contains,
            Self::Covers => TopologyPredicate::Covers,
            Self::Touches => TopologyPredicate::Touches,
            Self::Crosses => TopologyPredicate::Crosses,
            Self::Overlaps => TopologyPredicate::Overlaps,
            Self::Equals => TopologyPredicate::Equals,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == allows_radius(self, supplied),
    ))]
    pub(super) fn accepts_distance(self, supplied: bool) -> bool {
        !supplied || matches!(self, Self::Intersects)
    }

    /// A closed point containment test suffices exactly for intersection and covered-by.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Some) == needs_topology(self),
            out matches Some(operation) ==> operation == topology(self),
    ))]
    pub(super) fn point_predicate(self) -> Option<TopologyPredicate> {
        match self {
            Self::Intersects | Self::CoveredBy => None,
            Self::Within | Self::Contains | Self::Covers | Self::Touches
            | Self::Crosses | Self::Overlaps | Self::Equals => Some(self.predicate()),
        }
    }
}

/// A missing radius denotes an unbounded nearest-neighbour query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (in_range && radius_valid != Some(false)),
))]
pub(super) fn admits_centre(in_range: bool, radius_valid: Option<bool>) -> bool {
    match radius_valid {
        Some(valid) => in_range && valid,
        None => in_range,
    }
}
