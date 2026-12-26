//! What a store may answer when a staged upload that never completed is aborted.
//!
//! `verification/verus/w28_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer to an abort, without the metadata of what was published.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AbortSeen {
    Revoked,
    /// The upload was over and published nothing.
    EndedUnpublished,
    /// The upload was over and published its object.
    EndedPublished,
    Unconfirmed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn may_come_first(seen: AbortSeen) -> bool {
    seen is Revoked || seen is Unconfirmed
}

pub open spec fn may_come_again(seen: AbortSeen) -> bool {
    seen is EndedUnpublished || seen is Unconfirmed
}

}

/// The first abort revokes the upload, or a store that cannot fence it says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> may_come_first(seen)))]
pub(super) fn first_abort_holds(seen: AbortSeen) -> bool {
    match seen {
        AbortSeen::Revoked | AbortSeen::Unconfirmed => true,
        AbortSeen::EndedUnpublished | AbortSeen::EndedPublished => false,
    }
}

/// A second abort finds the upload over, and never says that it published.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> may_come_again(seen)))]
pub(super) fn second_abort_holds(seen: AbortSeen) -> bool {
    match seen {
        AbortSeen::EndedUnpublished | AbortSeen::Unconfirmed => true,
        AbortSeen::Revoked | AbortSeen::EndedPublished => false,
    }
}
