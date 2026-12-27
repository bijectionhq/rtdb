//! What a journal of a derived copy may still do: publish an image, end the copy, or say who refused.
//!
//! `verification/verus/w39_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who refused an image. In both cases the journal holds what it held.
pub(super) enum RefusedBy<R> {
    Journal,
    Source(R),
}

/// What a journal holds, with what each case carries.
pub(super) enum Held<C, R> {
    Nothing,
    Copy(C),
    End(R),
}

/// What is left to do for a copy that nobody advances.
pub(super) enum Upkeep<C, R> {
    /// The answer stands without the source: there is no copy, or it ended before.
    Answered(Option<R>),
    /// Only the source can tell whether the copy may stay.
    AskSource(C),
}

/// Whether an image of which `erased` units are erased may be stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> erased == 0))]
pub(super) fn may_store(erased: usize) -> bool {
    erased == 0
}

/// Who refused, where the refusal of the source is `refusal` if it is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Journal <==> refusal is None,
    out matches RefusedBy::Source(told) ==> refusal == Some(told),
))]
pub(super) fn refused_by<R>(refusal: Option<R>) -> RefusedBy<R> {
    match refusal {
        Some(told) => RefusedBy::Source(told),
        None => RefusedBy::Journal,
    }
}

/// The source is asked for a copy that stands, and for nothing else. An end is never taken back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is AskSource <==> held is Copy,
    held matches Held::Copy(copy) ==> out == Upkeep::<C, R>::AskSource(copy),
    held matches Held::End(end) ==> out == Upkeep::<C, R>::Answered(Some(end)),
    held is Nothing ==> out == Upkeep::<C, R>::Answered(None),
))]
pub(super) fn upkeep<C, R>(held: Held<C, R>) -> Upkeep<C, R> {
    match held {
        Held::Nothing => Upkeep::Answered(None),
        Held::End(end) => Upkeep::Answered(Some(end)),
        Held::Copy(copy) => Upkeep::AskSource(copy),
    }
}
