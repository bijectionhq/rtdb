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

/// What remains of an import with no stored images.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reservation<R> {
    Clear,
    Release(R),
    InspectHead,
}

/// Another birth has a record before this import stored anything. Only its route needs releasing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Clear <==> held is None,
        out is InspectHead <==> held is Some && !recorded,
        match out {
            Reservation::Release(reference) => recorded && held == Some(reference),
            _ => !(recorded && held is Some),
        },
))]
pub fn empty_reservation<R>(held: Option<R>, recorded: bool) -> Reservation<R> {
    match held {
        None => Reservation::Clear,
        Some(reference) if recorded => Reservation::Release(reference),
        Some(_) => Reservation::InspectHead,
    }
}

/// A missing head and a gone route both lead to the unborn fence. Other errors must survive the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Ok(view) => Ok(view),
        Err(error) => if gone { Ok(None) } else { Err(error) },
    },
))]
pub fn import_head<V, E>(read: Result<Option<V>, E>, gone: bool) -> Result<Option<V>, E> {
    match read {
        Err(_) if gone => Ok(None),
        other => other,
    }
}

/// Only a recorded birth needs a route read. An ended head wins over all birth evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ended <==> ended,
        out is Unrecorded <==> !ended && reserved is None,
        out is Unpublished <==> !ended && reserved == Some(true),
        out is Published <==> !ended && reserved == Some(false),
))]
pub fn standing(ended: bool, reserved: Option<bool>) -> Stands {
    if ended { return Stands::Ended; }
    match reserved {
        None => Stands::Unrecorded,
        Some(true) => Stands::Unpublished,
        Some(false) => Stands::Published,
    }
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
