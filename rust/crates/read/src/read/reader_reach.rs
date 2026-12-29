//! Database read access for planning and recorded answers.

#![allow(unexpected_cfgs)]

/// Which rows of a table the reader's scope lets them see.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScopeReach {
    Every,
    Nothing,
}
