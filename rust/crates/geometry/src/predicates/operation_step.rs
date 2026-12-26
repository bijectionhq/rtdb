//! The spatial operators: how many operands each reads, what its result means, and which operator reads them exchanged.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the result of an operation is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SpatialResultKind {
    Boolean,
    Distance,
    Classification,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SpatialOperation {
    Intersects,
    Equals,
    Disjoint,
    CoveredBy,
    Covers,
    Contains,
    Within,
    Touches,
    Crosses,
    Overlaps,
    Distance,
    CenterDistance,
    Classify,
    IsUnknown,
}

/// Metric preparation keeps the same distance contract.
/// Area membership remains exact when needed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Preparation {
    Metric,
    Topology,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize))]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub struct SpatialOperatorDescription {
    pub id: SpatialOperation,
    pub arity: usize,
    pub result: SpatialResultKind,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn reads_pair(operation: SpatialOperation) -> bool { !(operation is IsUnknown) }

pub open spec fn measures(operation: SpatialOperation) -> bool {
    operation is Distance || operation is CenterDistance
}

pub open spec fn preparation_for(operation: SpatialOperation) -> Preparation {
    if measures(operation) || !reads_pair(operation) { Preparation::Metric } else { Preparation::Topology }
}

pub open spec fn result_of(operation: SpatialOperation) -> SpatialResultKind {
    if measures(operation) {
        SpatialResultKind::Distance
    } else if operation is Classify {
        SpatialResultKind::Classification
    } else {
        SpatialResultKind::Boolean
    }
}

/// Whether both operand domains stay valid when the operands are exchanged.
pub open spec fn exchanges(operation: SpatialOperation) -> bool {
    !(operation is Classify) && !(operation is IsUnknown)
}

pub open spec fn converse_of(operation: SpatialOperation) -> SpatialOperation {
    match operation {
        SpatialOperation::CoveredBy => SpatialOperation::Covers,
        SpatialOperation::Covers => SpatialOperation::CoveredBy,
        SpatialOperation::Contains => SpatialOperation::Within,
        SpatialOperation::Within => SpatialOperation::Contains,
        _ => operation,
    }
}

pub open spec fn transposition(operation: SpatialOperation) -> Option<SpatialOperation> {
    if exchanges(operation) { Some(converse_of(operation)) } else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.id == id,
        out.arity == if reads_pair(id) { 2usize } else { 1usize },
        out.result == result_of(id),
))]
pub(super) const fn described(id: SpatialOperation) -> SpatialOperatorDescription {
    SpatialOperatorDescription { id, arity: id.arity(), result: id.result() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SpatialOperation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if reads_pair(self) { 2usize } else { 1usize }))]
    pub const fn arity(self) -> usize {
        match self {
            Self::IsUnknown => 1,
            Self::Intersects | Self::Equals | Self::Disjoint | Self::CoveredBy | Self::Covers | Self::Contains
            | Self::Within | Self::Touches | Self::Crosses | Self::Overlaps | Self::Distance | Self::CenterDistance
            | Self::Classify => 2,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == result_of(self)))]
    pub const fn result(self) -> SpatialResultKind {
        match self {
            Self::Distance | Self::CenterDistance => SpatialResultKind::Distance,
            Self::Classify => SpatialResultKind::Classification,
            Self::Intersects | Self::Equals | Self::Disjoint | Self::CoveredBy | Self::Covers | Self::Contains
            | Self::Within | Self::Touches | Self::Crosses | Self::Overlaps | Self::IsUnknown => SpatialResultKind::Boolean,
        }
    }

    /// Whether an operand needs only its metric edges, and no topology.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> measures(self) || !reads_pair(self)))]
    const fn reads_metric(self) -> bool {
        match self {
            Self::Distance | Self::CenterDistance | Self::IsUnknown => true,
            Self::Intersects | Self::Equals | Self::Disjoint | Self::CoveredBy | Self::Covers | Self::Contains
            | Self::Within | Self::Touches | Self::Crosses | Self::Overlaps | Self::Classify => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == preparation_for(self)))]
    pub fn preparation(self) -> Preparation {
        if self.reads_metric() { Preparation::Metric } else { Preparation::Topology }
    }

    /// Position classification is directional, and an unknown test reads one operand.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exchanges(self)))]
    const fn has_converse(self) -> bool {
        match self {
            Self::Classify | Self::IsUnknown => false,
            Self::Intersects | Self::Equals | Self::Disjoint | Self::CoveredBy | Self::Covers | Self::Contains
            | Self::Within | Self::Touches | Self::Crosses | Self::Overlaps | Self::Distance | Self::CenterDistance => true,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exchanges(self),
        ensures out == converse_of(self),
    ))]
    const fn converse(self) -> Self {
        match self {
            Self::CoveredBy => Self::Covers,
            Self::Covers => Self::CoveredBy,
            Self::Contains => Self::Within,
            Self::Within => Self::Contains,
            Self::Intersects | Self::Equals | Self::Disjoint | Self::Touches | Self::Crosses | Self::Overlaps
            | Self::Distance | Self::CenterDistance | Self::Classify | Self::IsUnknown => self,
        }
    }

    /// The equivalent operation after exchanging operands, when both domains
    /// remain valid. Position classification is directional; the admitted
    /// point/position reported-center metric is symmetric.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == transposition(self)))]
    pub const fn transposed(self) -> Option<Self> {
        if self.has_converse() { Some(self.converse()) } else { None }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn containment_turns_round_and_a_classification_has_no_converse() {
        assert_eq!(SpatialOperation::CoveredBy.transposed(), Some(SpatialOperation::Covers));
        assert_eq!(SpatialOperation::Within.transposed(), Some(SpatialOperation::Contains));
        assert_eq!(SpatialOperation::Touches.transposed(), Some(SpatialOperation::Touches));
        assert_eq!(SpatialOperation::Classify.transposed(), None);
        assert_eq!(SpatialOperation::IsUnknown.transposed(), None);
    }
}
