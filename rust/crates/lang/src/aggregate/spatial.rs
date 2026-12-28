//! Spatial aggregate identities shared by binding and execution.

use crate::call_id::AggregateId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Spatial reductions share the scalar geometry input domain and always
/// answer a nullable tagged binary, including over a nonempty group.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SpatialAggregate { Extent, Collect }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SpatialAggregate {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == if self is Extent { "st_extent"@ } else { "st_collect"@ },
    ))]
    pub fn name(self) -> &'static str {
        match self {
            Self::Extent => "st_extent",
            Self::Collect => "st_collect",
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is StExtent <==> self is Extent,
        out is StCollect <==> self is Collect,
    ))]
    pub fn id(self) -> AggregateId {
        match self {
            Self::Extent => AggregateId::StExtent,
            Self::Collect => AggregateId::StCollect,
        }
    }
}
