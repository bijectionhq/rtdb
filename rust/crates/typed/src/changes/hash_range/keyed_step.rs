//! Which key a keyed feed may divide its rows by.
//!
//! `verification/verus/w38_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn admitted(declared: Option<bool>) -> bool {
    declared != Some(false)
}

}

/// `declared` is `None` for the row ID, which every table has. For a declared column it says whether the name is valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(declared),
))]
pub(super) fn key_admitted(declared: Option<bool>) -> bool {
    match declared {
        None => true,
        Some(valid) => valid,
    }
}
