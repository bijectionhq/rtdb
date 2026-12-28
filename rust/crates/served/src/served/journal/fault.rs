//! Why a page of the served log was not folded. The replay
//! (`replay.rs`) says it, and `rule.rs` says what the caller
//! learns of it.

use super::replay::LogCursor;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unfolded {
    /// It holds no record, although one is still needed.
    Empty,
    Gap,
    Malformed(LogCursor),
}
