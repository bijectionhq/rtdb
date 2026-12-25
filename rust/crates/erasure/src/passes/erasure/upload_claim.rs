//! What the claim on an uploaded object proves about an erase.
//!
//! An object that no root names can still hold the rows that an erase took. Only its claim tells from which version of the
//! database its content came. A claim that names none proves nothing, and the object holds the erase.
//!
//! Verus area `upload_claim`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who claimed the upload, as far as it orders the content on the history of the erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Holder {
    /// A writer took the content from the version `projected`. The writer of a birth (`genesis`) took it from another history.
    Writer { genesis: bool, projected: u64 },
    /// A record of the log names the object. `projected` is zero until the record landed.
    Log { projected: u64 },
    /// The job of the erase at `position`. `same` says that its issuer is the one of the erase in question.
    Job { same: bool, position: u64 },
    Rewrite,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The version that the content was taken from, where the claim names one of this history.
pub(crate) open spec fn named(holder: Holder) -> Option<u64> {
    match holder {
        Holder::Writer { genesis, projected } => if genesis { None } else { Some(projected) },
        Holder::Log { projected } => if projected > 0 { Some(projected) } else { None },
        _ => None,
    }
}

/// The claim says that its object holds nothing of the erase.
pub(crate) open spec fn clears(holder: Holder, reflected_at: u64, erase: u64, audit_failed: bool) -> bool {
    match holder {
        Holder::Job { same, position } => same && position > erase && !audit_failed,
        _ => named(holder) matches Some(version) && version >= reflected_at,
    }
}

}

/// The version that the content was taken from. `None` holds every erase: no later version of the history clears the object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(holder)))]
pub(crate) fn taken_from(holder: Holder) -> Option<u64> {
    match holder {
        Holder::Writer { genesis, projected } => if genesis { None } else { Some(projected) },
        Holder::Log { projected } => if projected > 0 { Some(projected) } else { None },
        Holder::Job { .. } | Holder::Rewrite => None,
    }
}

/// Whether the claim proves that its object holds nothing of the erase at `erase`, which the history reflects from the version
/// `reflected_at` on. The job of an issuer writes the patches of a later erase after those of the earlier ones are swapped in,
/// so only a later job proves anything, and none does after an audit of the erase failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match holder {
        Holder::Job { same, position } => out == (same && position > erase && !audit_failed),
        _ => out == (named(holder) matches Some(version) && version >= reflected_at),
    },
))]
pub(crate) fn proves(holder: Holder, reflected_at: u64, erase: u64, audit_failed: bool) -> bool {
    if let Holder::Job { same, position } = holder {
        return !audit_failed && same && position > erase;
    }
    match taken_from(holder) {
        Some(version) => version >= reflected_at,
        None => false,
    }
}

/// Whether an object holds nothing of the erase. All its claims are about the same bytes, so one that proves it is enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exists|i: int| 0 <= i < holders@.len() && clears(#[trigger] holders@[i], reflected_at, erase, audit_failed),
))]
pub(crate) fn one_proves(holders: &[Holder], reflected_at: u64, erase: u64, audit_failed: bool) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= holders@.len(),
            forall|i: int| 0 <= i < at ==> !clears(#[trigger] holders@[i], reflected_at, erase, audit_failed),
        decreases holders@.len() - at,
    ))]
    while at < holders.len() {
        let proved = proves(holders[at], reflected_at, erase, audit_failed);
        #[cfg(verus_keep_ghost)]
        proof! { assert(proved == clears(holders@[at as int], reflected_at, erase, audit_failed)); }
        if proved { return true; }
        at += 1;
    }
    false
}

/// Whether the job that holds a claim until `expires` can swap nothing in any more. `closed` is the generation through which
/// the swaps of its erase are closed, `None` where no pass closed them. A claim without a lease (`expires` 0) swaps nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expires == 0 || (closed matches Some(through) && expires <= through)),
))]
pub(crate) fn swaps_closed(expires: u64, closed: Option<u64>) -> bool {
    if expires == 0 { return true; }
    match closed {
        Some(through) => expires <= through,
        None => false,
    }
}
