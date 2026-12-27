//! Only a continuing writer can replace the prior epoch of a rolling seat.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Opening {
    Opened(u64),
    Strayed(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn reopened(prior: u64, writer: Option<u64>, continues: bool) -> Opening {
    match writer {
        Some(epoch) if continues => Opening::Opened(epoch),
        _ => Opening::Strayed(prior),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reopened(prior, writer, continues),
))]
pub(super) fn opening(prior: u64, writer: Option<u64>, continues: bool) -> Opening {
    if continues {
        if let Some(epoch) = writer { return Opening::Opened(epoch); }
    }
    Opening::Strayed(prior)
}
