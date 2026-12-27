//! Register binding admission and what a failed read of a local hint means.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum ReadFailure { Missing, Denied, Failed }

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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Missing <==> missing),
        (out is Denied <==> !missing && denied),
        (out is Failed <==> !missing && !denied),
))]
pub(crate) fn read_failure(missing: bool, denied: bool) -> ReadFailure {
    if missing {
        ReadFailure::Missing
    } else if denied {
        ReadFailure::Denied
    } else {
        ReadFailure::Failed
    }
}
