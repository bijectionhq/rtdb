//! How long a founder lets work of a lost cell stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StaleWorkBound {
    Undeclared,
    Declared(u64),
}
