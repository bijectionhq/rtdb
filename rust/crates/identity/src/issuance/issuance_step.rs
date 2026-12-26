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

/// A task has a place in its pool and brings no zone, since the platform alone attests one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !zoned && placed,
))]
pub(super) fn is_task(zoned: bool, placed: bool) -> bool {
    !zoned && placed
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
