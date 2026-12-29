#![allow(unexpected_cfgs)]

/// The state of a database head.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: seat_ownership
pub enum Stage {
    Hot,
    Cold,
    End,
}
