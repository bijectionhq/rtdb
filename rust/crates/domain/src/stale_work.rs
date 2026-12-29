//! How long a founder lets work of a lost cell stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StaleWorkBound {
    Undeclared,
    Declared(u64),
}
