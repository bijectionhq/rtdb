//! Which tables of unit bindings an operation touches.
//!
//! `verification/verus/w29_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The tables of unit bindings that an operation touches.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BindingTables {
    Neither,
    Live,
    /// A binding for a descendant also writes what attaches it to its lineage.
    LiveAndAttachments,
}

/// `binds` says that the operation is of the kind that binds, and `descends` that one of its bindings names a descendant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Neither <==> !binds,
    out is LiveAndAttachments <==> binds && descends,
))]
pub(crate) fn binding_tables(binds: bool, descends: bool) -> BindingTables {
    if !binds {
        BindingTables::Neither
    } else if descends {
        BindingTables::LiveAndAttachments
    } else {
        BindingTables::Live
    }
}
