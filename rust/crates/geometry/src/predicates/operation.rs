//! The spatial operator grammar. Result meaning and arity are declared once,
//! beside each operation. The portable evaluator uses these operation contracts.
use serde::{
    Deserialize,
    Serialize,
};

/// Result meaning and arity are declared once, beside each operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[serde(rename_all = "snake_case")]
pub enum SpatialResultKind {
    Boolean,
    Distance,
    Classification,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub struct SpatialOperatorDescription {
    pub id: SpatialOperation,
    pub arity: usize,
    pub result: SpatialResultKind,
}

macro_rules! spatial_operators {
    ($($name:ident => ($arity:literal, $result:ident)),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
        #[serde(rename_all = "snake_case")]
        pub enum SpatialOperation { $($name),+ }

        pub const SPATIAL_OPERATORS: &[SpatialOperatorDescription] = &[
            $(SpatialOperatorDescription { id: SpatialOperation::$name, arity: $arity,
                result: SpatialResultKind::$result }),+
        ];
        impl SpatialOperation {
            pub const fn arity(self) -> usize {
                match self { $(Self::$name => $arity),+ }
            }
            pub const fn result(self) -> SpatialResultKind {
                match self { $(Self::$name => SpatialResultKind::$result),+ }
            }
        }
    };
}
spatial_operators! {
    Intersects => (2, Boolean),
    Equals => (2, Boolean),
    Disjoint => (2, Boolean),
    CoveredBy => (2, Boolean),
    Covers => (2, Boolean),
    Contains => (2, Boolean),
    Within => (2, Boolean),
    Touches => (2, Boolean),
    Crosses => (2, Boolean),
    Overlaps => (2, Boolean),
    Distance => (2, Distance),
    CenterDistance => (2, Distance),
    Classify => (2, Classification),
    IsUnknown => (1, Boolean),
}

impl SpatialOperation {
    pub fn preparation(self) -> super::prepared::Preparation {
        use super::prepared::Preparation;
        match self {
            Self::Distance | Self::CenterDistance | Self::IsUnknown => Preparation::Metric,
            Self::Intersects
            | Self::Equals
            | Self::Disjoint
            | Self::CoveredBy
            | Self::Covers
            | Self::Contains
            | Self::Within
            | Self::Touches
            | Self::Crosses
            | Self::Overlaps
            | Self::Classify => Preparation::Topology,
        }
    }

    /// The equivalent operation after exchanging operands, when both domains
    /// remain valid. Position classification is directional; the admitted
    /// point/position reported-center metric is symmetric.
    pub fn transposed(self) -> Option<Self> {
        Some(match self {
            Self::Intersects => Self::Intersects,
            Self::Equals => Self::Equals,
            Self::Disjoint => Self::Disjoint,
            Self::CoveredBy => Self::Covers,
            Self::Covers => Self::CoveredBy,
            Self::Contains => Self::Within,
            Self::Within => Self::Contains,
            Self::Touches => Self::Touches,
            Self::Crosses => Self::Crosses,
            Self::Overlaps => Self::Overlaps,
            Self::Distance => Self::Distance,
            Self::CenterDistance => Self::CenterDistance,
            Self::Classify | Self::IsUnknown => return None,
        })
    }
}
