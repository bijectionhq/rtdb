#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < event < publication && (!departure || prior)),
))]
pub(super) fn admits_historical_marker(event: u64, publication: u64, departure: bool, prior: bool) -> bool {
    event > 0 && event < publication && (!departure || prior)
}
