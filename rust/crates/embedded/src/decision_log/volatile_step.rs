//! Which tip a volatile log may buffer before its next barrier.
//!
//! `verification/verus/w32_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::decision_log_step::Tip;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Append {
    Buffer(Tip),
    TooLarge { limit: usize },
    OutOfOrder,
}

/// Size takes precedence even if the decision also names a stale predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TooLarge <==> bytes > limit,
    out matches Append::TooLarge { limit: bound } ==> bound == limit,
    out is OutOfOrder <==> bytes <= limit && prior != buffered,
    out is Buffer <==> bytes <= limit && prior == buffered,
    out matches Append::Buffer(tip) ==> tip == next,
))]
pub(super) fn append(buffered: Tip, prior: Tip, next: Tip, bytes: usize, limit: usize) -> Append {
    if bytes > limit {
        Append::TooLarge { limit }
    } else if prior.sequence != buffered.sequence
        || prior.version.0 != buffered.version.0 || prior.ordinal != buffered.ordinal
    {
        Append::OutOfOrder
    } else {
        Append::Buffer(next)
    }
}
