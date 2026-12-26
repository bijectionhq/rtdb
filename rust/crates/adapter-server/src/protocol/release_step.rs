//! What a unary answer holds beside its reply, and what the transport takes from its released stream.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the stream of one released reply gave.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Taken<T, E> {
    Reply(T),
    /// The stream held no frame.
    Lost,
    /// The window or the custody of the answer lapsed.
    Refused(E),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn took<T, E>(frame: Option<Result<T, E>>) -> Taken<T, E> {
    match frame {
        None => Taken::Lost,
        Some(Ok(reply)) => Taken::Reply(reply),
        Some(Err(error)) => Taken::Refused(error),
    }
}

pub open spec fn paired<T, R, C>(reply: T, release: R, closure: C) -> (T, Option<(R, C)>) {
    (reply, Some((release, closure)))
}
}

/// An answer never holds its release without its closure check, nor the check without the release.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == paired(reply, release, closure),
))]
pub(crate) fn with_release<T, R, C>(reply: T, release: R, closure: C) -> (T, Option<(R, C)>) {
    (reply, Some((release, closure)))
}

/// Whether a reply carries an answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> *released is Some,
))]
pub(crate) fn holds_release<G>(released: &Option<G>) -> bool {
    match released {
        Some(_) => true,
        None => false,
    }
}

/// A reply leaves only as the frame that the stream let in.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == took(frame),
))]
pub(crate) fn taken<T, E>(frame: Option<Result<T, E>>) -> Taken<T, E> {
    match frame {
        Some(Ok(reply)) => Taken::Reply(reply),
        Some(Err(error)) => Taken::Refused(error),
        None => Taken::Lost,
    }
}
