//! What the timer of an import does about a database that it finds, or does not find. It keeps its watch until the import is
//! published, ended or given up, and it tells an operator of one that nobody finished in time.
//! `verification/verus/import_end` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands of the replacement.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stands {
    /// It has no head.
    Unborn,
    /// It has a head, and Control has no birth record of it.
    Unrecorded,
    /// Its birth is recorded and its route is only reserved, so nobody is served.
    Unpublished,
    Published,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Watch {
    /// A repeat of the import can still finish it. Look again.
    Wait,
    /// Nothing is left to do.
    Over,
    /// Fence the unborn id, so that no late attempt bears it.
    Fence,
    /// No repeat can finish it any more. Tell an operator, and look again.
    Tell,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Somebody still has to finish the replacement or end it.
pub open spec fn unfinished(stands: Stands) -> bool {
    stands is Unborn || stands is Unrecorded || stands is Unpublished
}

}

/// `images_ended`: the images of the family have certainly ended, so every further attempt is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Over <==> !unfinished(stands),
        out is Wait <==> unfinished(stands) && !images_ended,
        out is Fence <==> stands is Unborn && images_ended,
))]
pub fn watch(stands: Stands, images_ended: bool) -> Watch {
    match stands {
        Stands::Published | Stands::Ended => Watch::Over,
        Stands::Unborn if !images_ended => Watch::Wait,
        Stands::Unrecorded if !images_ended => Watch::Wait,
        Stands::Unpublished if !images_ended => Watch::Wait,
        Stands::Unborn => Watch::Fence,
        Stands::Unrecorded | Stands::Unpublished => Watch::Tell,
    }
}
