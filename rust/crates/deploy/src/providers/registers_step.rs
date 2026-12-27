//! Register binding admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !same_registers,
))]
pub(crate) fn refuse_move(same_registers: bool) -> bool {
    !same_registers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !reserved,
))]
pub(crate) fn data_pool(reserved: bool) -> bool {
    !reserved
}
