pub use crate::query::{Rank, SpatialRowScorer};

/// Immutable index version identity bound to a maintained ranked operator.
/// Any change in table generation, index projection identity, or router generation
/// invalidates the operator immediately.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RankedIndexVersion {
    pub table_generation: u64,
    pub projection_identity: [u8; 32],
    /// Active learned router generation when approximate or router-dependent; `None` for exact-only reads.
    pub router_generation: Option<u64>,
}
