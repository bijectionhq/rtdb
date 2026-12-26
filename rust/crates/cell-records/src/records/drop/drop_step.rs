//! The bound of the label that a caller puts on a drop. Verus area `w21_c07_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a label of `bytes` is kept. One at the limit still is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes <= limit))]
pub(crate) fn label_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}
