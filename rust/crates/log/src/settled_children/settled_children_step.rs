//! Whether every successor that an ended head names is accounted for, and what the end still waits for.
//!
//! `verification/verus/w39_c07_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the successors that were shown say of an ended log.
#[derive(Clone, Copy)]
pub(super) enum Verdict {
    /// None of them reads it any more.
    Settled,
    /// They are not the ones that the end names.
    Misnamed,
    /// One of them may still read it.
    Awaited,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every named database is shown, and as many are shown as are named.
pub open spec fn exact(shown: Seq<u128>, named: Seq<u128>) -> bool {
    shown.len() == named.len() && forall|k: int| 0 <= k < named.len() ==> shown.contains(#[trigger] named[k])
}

/// Wrong names are told before a wait, which could not mend them.
pub(super) open spec fn judged(exact: bool, unsettled: bool) -> Verdict {
    if !exact { Verdict::Misnamed } else if unsettled { Verdict::Awaited } else { Verdict::Settled }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ids@.contains(id)))]
pub(super) fn is_among(ids: &[u128], id: u128) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ids@.len(),
            forall|k: int| 0 <= k < at ==> #[trigger] ids@[k] != id,
        decreases ids@.len() - at,
    ))]
    while at < ids.len() {
        if ids[at] == id {
            return true;
        }
        at += 1;
    }
    false
}

/// Whether `shown` are the databases that an end names. An end names each one once, so equal counts leave none over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exact(shown@, named@)))]
pub(super) fn is_exact(shown: &[u128], named: &[u128]) -> bool {
    if shown.len() != named.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= named@.len(), shown@.len() == named@.len(),
            forall|k: int| 0 <= k < at ==> shown@.contains(#[trigger] named@[k]),
        decreases named@.len() - at,
    ))]
    while at < named.len() {
        if !is_among(shown, named[at]) {
            return false;
        }
        at += 1;
    }
    true
}

/// `unsettled` says that some successor may still read the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(exact, unsettled)))]
pub(super) fn verdict(exact: bool, unsettled: bool) -> Verdict {
    if !exact {
        Verdict::Misnamed
    } else if unsettled {
        Verdict::Awaited
    } else {
        Verdict::Settled
    }
}
