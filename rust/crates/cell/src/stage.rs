#![allow(unexpected_cfgs)]

/// The state of a database head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: seat_ownership
pub enum Stage {
    Hot,
    Cold,
    End,
}
