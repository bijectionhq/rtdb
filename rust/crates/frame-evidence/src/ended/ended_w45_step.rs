//! Which database an ended head can be the end of.
//!
//! `verification/verus/w45_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An address that a head embeds is of `database`. A head without the address says nothing against it.
pub(super) open spec fn is_of(database: u128, named: Option<u128>) -> bool {
    named matches Some(log) ==> log == database
}

/// Every address that the head embeds is of `database`.
pub(super) open spec fn ends(database: u128, last: Option<u128>, checkpoint: Option<u128>) -> bool {
    is_of(database, last) && is_of(database, checkpoint)
}

}

/// Whether an ended head can be the end of `database`. `last` is the log of its last record, `checkpoint` that of its checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ends(database, last, checkpoint)))]
pub(super) fn is_end_of(database: u128, last: Option<u128>, checkpoint: Option<u128>) -> bool {
    let recorded = match last {
        Some(log) => log == database,
        None => true,
    };
    let kept = match checkpoint {
        Some(log) => log == database,
        None => true,
    };
    recorded && kept
}
