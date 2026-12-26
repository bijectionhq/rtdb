//! The spatial operator grammar. Result meaning and arity are declared once,
//! beside each operation. The portable evaluator uses these operation contracts.
use serde::Serialize;

#[path = "operation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operation_step;

pub use operation_step::{SpatialOperation, SpatialResultKind};

#[derive(Clone, Copy, Debug, Serialize)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct SpatialOperatorDescription {
    pub id: SpatialOperation,
    pub arity: usize,
    pub result: SpatialResultKind,
}

const fn described(id: SpatialOperation) -> SpatialOperatorDescription {
    SpatialOperatorDescription { id, arity: id.arity(), result: id.result() }
}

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

impl SpatialOperation {
    pub fn preparation(self) -> super::prepared::Preparation {
        use super::prepared::Preparation;
        if self.reads_metric() { Preparation::Metric } else { Preparation::Topology }
    }
}
