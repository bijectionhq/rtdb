//! Pair a maintenance refusal with the code and wording belonging to its cause.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Fault<M> {
    Invalid(M),
    Closed,
}

pub(crate) enum Cause {
    InvalidState,
    Ended,
}

pub(crate) enum Notice<C, M> {
    Invalid(C, M),
    Closed(C),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn reason<M>(fault: Fault<M>) -> Cause {
    match fault {
        Fault::Invalid(_) => Cause::InvalidState,
        Fault::Closed => Cause::Ended,
    }
}

pub(crate) open spec fn selected<C>(cause: Cause, invalid: C, closed: C) -> C {
    match cause {
        Cause::InvalidState => invalid,
        Cause::Ended => closed,
    }
}

pub(crate) open spec fn notice<C, M>(fault: Fault<M>, invalid: C, closed: C) -> Notice<C, M> {
    match fault {
        Fault::Invalid(detail) => Notice::Invalid(invalid, detail),
        Fault::Closed => Notice::Closed(closed),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Fault::Invalid(detail),
))]
pub(crate) fn invalid<M>(detail: M) -> Fault<M> {
    Fault::Invalid(detail)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Fault::<String>::Closed,
))]
pub(crate) fn closed() -> Fault<String> {
    Fault::Closed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reason(*fault),
))]
pub(crate) fn cause<M>(fault: &Fault<M>) -> Cause {
    match fault {
        Fault::Invalid(_) => Cause::InvalidState,
        Fault::Closed => Cause::Ended,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(cause, invalid, closed),
))]
pub(crate) fn code<C>(cause: Cause, invalid: C, closed: C) -> C {
    match cause {
        Cause::InvalidState => invalid,
        Cause::Ended => closed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == notice(fault, code, code),
))]
pub(crate) fn attach<C, M>(fault: Fault<M>, code: C) -> Notice<C, M> {
    match fault {
        Fault::Invalid(detail) => Notice::Invalid(code, detail),
        Fault::Closed => Notice::Closed(code),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == notice(fault, invalid, closed),
))]
pub(crate) fn report<C, M>(fault: Fault<M>, invalid: C, closed: C) -> Notice<C, M> {
    let chosen = code(cause(&fault), invalid, closed);
    attach(fault, chosen)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Notice::Invalid(bad, detail),
))]
pub(crate) fn invalid_report<C, M>(detail: M, bad: C, ended: C) -> Notice<C, M> {
    report(invalid(detail), bad, ended)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Notice::<C, String>::Closed(ended),
))]
pub(crate) fn closed_report<C>(bad: C, ended: C) -> Notice<C, String> {
    report(closed(), bad, ended)
}
