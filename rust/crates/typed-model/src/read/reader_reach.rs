//! Database read access for planning and recorded answers.

#![allow(unexpected_cfgs)]

/// Which rows of a table the reader's scope lets them see.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScopeReach {
    Every,
    Nothing,
}
