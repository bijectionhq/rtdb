//! Fencing and publication evidence from an abort, and the answers allowed for an uncompleted upload.
//!
//! `verification/verus/w28_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer to an abort, carrying evidence only for an owned publication.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AbortSeen<T> {
    Revoked,
    /// The upload was over and published nothing.
    EndedUnpublished,
    /// The upload was over and published its object.
    EndedPublished(T),
    Unconfirmed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn may_come_first<T>(seen: AbortSeen<T>) -> bool {
    seen is Revoked || seen is Unconfirmed
}

pub open spec fn may_come_again<T>(seen: AbortSeen<T>) -> bool {
    seen is EndedUnpublished || seen is Unconfirmed
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> AbortSeen<T> {
    /// An ended handle rules out late writes even when it did not publish the current object.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(self is Unconfirmed)))]
    pub(crate) fn fenced(self) -> bool {
        matches!(self, Self::Revoked | Self::EndedUnpublished | Self::EndedPublished(_))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self {
            AbortSeen::EndedPublished(meta) => Some(meta),
            AbortSeen::Revoked | AbortSeen::EndedUnpublished | AbortSeen::Unconfirmed => None,
        },
    ))]
    pub(crate) fn publication(self) -> Option<T> {
        match self {
            Self::EndedPublished(meta) => Some(meta),
            Self::Revoked | Self::EndedUnpublished | Self::Unconfirmed => None,
        }
    }
}

/// The first abort revokes the upload, or a store that cannot fence it says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> may_come_first(seen)))]
pub(super) fn first_abort_holds<T>(seen: AbortSeen<T>) -> bool {
    match seen {
        AbortSeen::Revoked | AbortSeen::Unconfirmed => true,
        AbortSeen::EndedUnpublished | AbortSeen::EndedPublished(_) => false,
    }
}

/// A second abort finds the upload over, and never says that it published.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> may_come_again(seen)))]
pub(super) fn second_abort_holds<T>(seen: AbortSeen<T>) -> bool {
    match seen {
        AbortSeen::EndedUnpublished | AbortSeen::Unconfirmed => true,
        AbortSeen::Revoked | AbortSeen::EndedPublished(_) => false,
    }
}
