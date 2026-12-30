//! What stands under a name of the recovery history.
//!
//! A name takes one object for good. Its retirement leaves an empty one, so a copy that was still on its way when the name
//! was retired never lands.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

// lean-link: recovery_copy
pub(super) enum ReadbackFailure { Erased, Conflict }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: recovery_copy = RTDB.Reclaim.RecoveryCopy.payload
pub(super) open spec fn payload_spec(bytes: usize) -> bool {
    bytes > 0
}

// lean-link: recovery_copy = RTDB.Reclaim.RecoveryCopy.retire
pub(super) open spec fn retirement_spec<T>(object: Option<(usize, T)>) -> Retirement<T> {
    match object {
        Some(entry) => if entry.0 == 0 { Retirement::Already } else { Retirement::Replace(entry.1) },
        None => Retirement::Create,
    }
}

// lean-link: recovery_copy = RTDB.Reclaim.RecoveryCopy.retry
pub(super) open spec fn retry_spec(prior: bool, reply: RetirementReply) -> Option<bool> {
    match reply {
        RetirementReply::Retired => None,
        RetirementReply::Lost => Some(prior),
        RetirementReply::Ambiguous => Some(true),
    }
}

// lean-link: recovery_copy = RTDB.Reclaim.RecoveryCopy.classify
pub(super) open spec fn stands_spec(object: Option<(bool, bool)>) -> Stands {
    match object {
        None => Stands::Nothing,
        Some(facts) => if facts.0 { Stands::Retired }
            else if facts.1 { Stands::Shipped } else { Stands::Other },
    }
}

// lean-link: recovery_copy = RTDB.Reclaim.RecoveryCopy.unknown
pub(super) open spec fn unknown_spec(prior: bool, latest: bool) -> bool {
    prior || latest
}

// lean-link: recovery_copy = RTDB.Reclaim.RecoveryCopy.readback
pub(super) open spec fn readback_spec(standing: Stands) -> Result<bool, ReadbackFailure> {
    match standing {
        Stands::Retired => Err(ReadbackFailure::Erased),
        Stands::Other => Err(ReadbackFailure::Conflict),
        Stands::Nothing => Ok(false),
        Stands::Shipped => Ok(true),
    }
}
}

/// Only a retirement may claim a name with zero bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == payload_spec(bytes), out == (bytes > 0)))]
pub(super) fn payload(bytes: usize) -> bool { bytes != 0 }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: recovery_copy
pub(super) enum Retirement<T> {
    Already,
    Create,
    Replace(T),
}

/// An absent name still needs a tombstone. A replacement must target the exact object read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == retirement_spec(object),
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

// lean-link: recovery_copy
pub(super) enum RetirementReply {
    Retired,
    Lost,
    Ambiguous,
}

/// Only a confirmed tombstone ends the loop.
/// Losing a comparison cannot settle an earlier unanswered write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == retry_spec(uncertain, reply),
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

// lean-link: recovery_copy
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
        out == stands_spec(object),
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
    out == unknown_spec(uncertain, ambiguous),
    out <==> (uncertain || ambiguous),
))]
pub(super) fn prior_unknown(uncertain: bool, ambiguous: bool) -> bool {
    uncertain || ambiguous
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
    out == readback_spec(standing),
    out == match standing {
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
