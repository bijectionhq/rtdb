//! Which writer can still report a position after sealing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !released && held == Some(epoch),
))]
pub(super) fn writer_reports(released: bool, held: Option<u64>, epoch: u64) -> bool {
    !released && match held { Some(current) => current == epoch, None => false }
}
