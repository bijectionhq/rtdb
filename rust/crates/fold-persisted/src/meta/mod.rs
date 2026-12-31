#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod clock;
mod fold_meta;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod key_bounds;

pub use crate::branch_table::{BranchTable, CountRange, GroupedCount, HistoryAccess, IndexDefinition};
pub use crate::history::HeadLimits;
pub use fold_meta::{Sighting, index_key};
pub(crate) use fold_meta::binary_cell;
