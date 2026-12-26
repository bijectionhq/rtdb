//! The spatial operator grammar. Result meaning and arity are declared once,
//! beside each operation. The portable evaluator uses these operation contracts.
#[path = "operation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod operation_step;

use operation_step::described;
pub use operation_step::{SpatialOperation, SpatialOperatorDescription, SpatialResultKind};

macro_rules! spatial_operators {
    ($($name:ident),+ $(,)?) => {
        pub const SPATIAL_OPERATORS: &[SpatialOperatorDescription] = &[$(described(SpatialOperation::$name)),+];
        // An operation that the list leaves out does not compile.
        const _: fn(SpatialOperation) = |operation| match operation { $(SpatialOperation::$name => ()),+ };
    };
}
spatial_operators! {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::predicates::prepared::Preparation;

    #[test]
    fn published_operators_keep_their_arity_result_and_preparation_across_exchange() {
        use SpatialOperation::*;
        assert_eq!(SPATIAL_OPERATORS.len(), 14);
        for description in SPATIAL_OPERATORS {
            let operation = description.id;
            let (arity, result, preparation) = match operation {
                IsUnknown => (1, SpatialResultKind::Boolean, Preparation::Metric),
                Distance | CenterDistance => (2, SpatialResultKind::Distance, Preparation::Metric),
                Classify => (2, SpatialResultKind::Classification, Preparation::Topology),
                Intersects | Equals | Disjoint | CoveredBy | Covers | Contains | Within | Touches | Crosses | Overlaps =>
                    (2, SpatialResultKind::Boolean, Preparation::Topology),
            };
            assert_eq!(description.arity, arity);
            assert_eq!(description.result, result);
            assert_eq!(operation.preparation(), preparation);
            if let Some(other) = operation.transposed() {
                assert_eq!(other.preparation(), preparation);
                assert_eq!(other.transposed(), Some(operation));
            }
        }
    }
}
