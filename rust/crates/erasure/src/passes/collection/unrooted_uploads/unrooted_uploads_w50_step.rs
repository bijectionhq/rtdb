#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn asks_fence_spec(epoch: u64, registered: u64) -> bool {
    !(epoch == 0 || epoch < registered)
}

pub(super) open spec fn needs_tenure_spec(asks: bool, waits: bool) -> bool {
    !(!asks && !waits)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asks_fence_spec(epoch, registered)))]
pub(super) fn asks_fence(epoch: u64, registered: u64) -> bool {
    epoch != 0 && epoch >= registered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> needs_tenure_spec(asks, waits)))]
pub(super) fn needs_tenure(asks: bool, waits: bool) -> bool {
    asks || waits
}
