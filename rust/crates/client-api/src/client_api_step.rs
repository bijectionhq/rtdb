//! Whether a submission is for the log of the database that it was handed to.
//!
//! `verification/verus/w37_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn names_log(named: Seq<u8>, own: Seq<u8>) -> bool {
    named == own
}

}

/// Whether a request names the log `own`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_log(named@, own@)))]
pub(super) fn same_log(named: &[u8], own: &[u8]) -> bool {
    if named.len() != own.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= named@.len(),
            named@.len() == own@.len(),
            forall|j: int| 0 <= j < at ==> #[trigger] named@[j] == own@[j],
        decreases named@.len() - at,
    ))]
    while at < named.len() {
        if named[at] != own[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(named@ =~= own@); }
    true
}
