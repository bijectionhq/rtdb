//! What stands under a name of the recovery history.
//!
//! A name takes one object for good. Its retirement leaves an empty one, so a copy that was still on its way when the name
//! was retired never lands.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum ReadbackFailure { Erased, Conflict }

/// Only a retirement may claim a name with zero bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes > 0)))]
pub(super) fn payload(bytes: usize) -> bool { bytes != 0 }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retirement<T> {
    Already,
    Create,
    Replace(T),
}

/// An absent name still needs a tombstone. A replacement must target the exact object read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Create <==> object is None,
    out is Already <==> (object matches Some((length, _)) && length == 0),
    out is Replace <==> (object matches Some((length, _)) && length > 0),
    object matches Some((length, tag)) ==> (length > 0 ==> out == Retirement::Replace(tag)),
))]
pub(super) fn retirement<T>(object: Option<(usize, T)>) -> Retirement<T> {
    match object {
        None => Retirement::Create,
        Some((length, tag)) => {
            if payload(length) { Retirement::Replace(tag) } else { Retirement::Already }
        }
    }
}

pub(super) enum RetirementReply {
    Retired,
    Lost,
    Ambiguous,
}

/// Only a confirmed tombstone ends the loop.
/// Losing a comparison cannot settle an earlier unanswered write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> reply is Retired,
    out matches Some(next) ==> next == (uncertain || reply is Ambiguous),
))]
pub(super) fn retirement_reply_step(uncertain: bool, reply: RetirementReply) -> Option<bool> {
    match reply {
        RetirementReply::Retired => None,
        RetirementReply::Lost => Some(uncertain),
        RetirementReply::Ambiguous => Some(true),
    }
}

pub(super) enum Stands {
    Nothing,
    Retired,
    /// The copy that was looked for.
    Shipped,
    /// Another object.
    Other,
}

/// `object` holds whether the stored object is empty and whether it is equal to the copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> object is None,
        out is Retired <==> (object matches Some((empty, _)) && empty),
        out is Shipped <==> object == Some((false, true)),
        out is Other <==> object == Some((false, false)),
))]
pub(super) fn stands(object: Option<(bool, bool)>) -> Stands {
    match object {
        None => Stands::Nothing,
        Some((true, _)) => Stands::Retired,
        Some((false, true)) => Stands::Shipped,
        Some((false, false)) => Stands::Other,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (uncertain || ambiguous),
))]
pub(super) fn prior_unknown(uncertain: bool, ambiguous: bool) -> bool {
    uncertain || ambiguous
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match standing {
        Stands::Nothing => Ok(false),
        Stands::Shipped => Ok(true),
        Stands::Retired => Err(ReadbackFailure::Erased),
        Stands::Other => Err(ReadbackFailure::Conflict),
    },
))]
pub(super) fn readback(standing: Stands) -> Result<bool, ReadbackFailure> {
    match standing {
        Stands::Nothing => Ok(false),
        Stands::Shipped => Ok(true),
        Stands::Retired => Err(ReadbackFailure::Erased),
        Stands::Other => Err(ReadbackFailure::Conflict),
    }
}
