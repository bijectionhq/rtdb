//! What a certificate authority may sign, for how long, and which signing requests it reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whom a certificate names.
#[derive(Clone)]
pub(super) enum Subject<P, O> {
    Process(P),
    Operator(O),
}

/// One day.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 24 * 60 * 60,
))]
pub(super) const fn validity_seconds() -> u64 {
    86_400
}

/// A cell CA can sign exactly the attested subject of a request without a requested URI.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(subject) <==> requested_uri is None,
        out is None <==> requested_uri is Some,
))]
pub(super) fn signable<S, U>(subject: S, requested_uri: Option<U>) -> Option<S> {
    match requested_uri {
        None => Some(subject),
        Some(_) => None,
    }
}

/// Nothing follows the request, and no attribute stands in it twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> trailing == 0 && distinct,
))]
pub(super) fn is_whole(trailing: usize, distinct: bool) -> bool {
    trailing == 0 && distinct
}

/// The process that a certificate names, none for an operator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> *subject is Process,
        out matches Some(process) ==> *subject == Subject::<P, O>::Process(*process),
))]
pub(super) fn process_of<P, O>(subject: &Subject<P, O>) -> Option<&P> {
    match subject {
        Subject::Process(process) => Some(process),
        Subject::Operator(_) => None,
    }
}
