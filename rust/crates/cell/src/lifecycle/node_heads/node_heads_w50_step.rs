//! When a Drop can still refuse to abandon outstanding owner counters.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn check_before_mark(waits: bool, relied_on: bool) -> bool {
    !relied_on && waits
}

pub open spec fn check_after_park(waits: bool, serving: bool) -> bool {
    serving && waits
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> check_before_mark(waits, relied_on),
))]
pub(super) fn before_mark(waits: bool, relied_on: bool) -> bool {
    waits && !relied_on
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> check_after_park(waits, serving),
))]
pub(super) fn after_park(waits: bool, serving: bool) -> bool {
    waits && serving
}
