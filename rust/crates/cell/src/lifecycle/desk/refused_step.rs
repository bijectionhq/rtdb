//! Evidence about one attempt and what it establishes for the whole order key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Attempt {
    NotApplied,
    Uncertain,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn excluded(attempt: Attempt, earlier_possible: bool) -> bool {
    !earlier_possible && attempt is NotApplied
}

pub open spec fn disclosed<T>(error: T, absent: bool) -> (T, bool) {
    (error, absent)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> attempt is NotApplied,
))]
pub(crate) fn attempt_failed(attempt: Attempt) -> bool {
    match attempt { Attempt::NotApplied => true, Attempt::Uncertain => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> excluded(attempt, earlier_possible),
))]
pub(crate) fn key_clear(attempt: Attempt, earlier_possible: bool) -> bool {
    !earlier_possible && attempt_failed(attempt)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> excluded(attempt, false),
))]
pub(crate) fn unrecorded(attempt: Attempt) -> bool {
    key_clear(attempt, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(error, true),
))]
pub(crate) fn given_up<T>(error: T) -> (T, bool) {
    (error, true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(error, false),
))]
pub(crate) fn unknown<T>(error: T) -> (T, bool) {
    (error, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(prior.0, false),
))]
pub(crate) fn reopen<T>(prior: (T, bool)) -> (T, bool) {
    unknown(prior.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(error, false),
))]
pub(crate) fn may_stand<T>(error: T) -> (T, bool) {
    (error, key_clear(Attempt::Uncertain, true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(redacted, absent),
))]
pub(crate) fn concealed<T>(redacted: T, absent: bool) -> (T, bool) {
    (redacted, absent)
}
