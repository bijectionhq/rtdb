//! How SQL operators read dates from a stream of batches. The Verus area is `batch_shape`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How SQL operators read dates from a stream of batches.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BatchShape {
    Native,
    Projected,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BatchShape {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Projected)))]
    pub fn admits_dates(self) -> bool { matches!(self, Self::Projected) }

    /// The shape of the rows of two inputs together. One projected input is enough to read the dates of both as projected.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Projected <==> self is Projected || other is Projected))]
    pub fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Native, Self::Native) => Self::Native,
            _ => Self::Projected,
        }
    }
}
