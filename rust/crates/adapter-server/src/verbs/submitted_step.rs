//! What a client is told of a write that its writer answered.
//!
//! A Submit and a Publish have the same reply, so one table says for both which outcome each answer of the writer becomes. The
//! Verus area `submit_told` proves that a change that stands is never told as a refusal, that a refusal is never told as
//! anything else, and that an answer which its order cannot have is told as unknown.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The order that a writer answered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ordered {
    Submit,
    /// It settles staged parts, so it neither erases nor writes only its fences.
    Publication,
}

/// What the writer answered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Answer {
    Applied,
    /// The fences of the write already stood, so nothing was appended.
    FenceNoop,
    Validated,
    AnswerErased,
    ErasedLate,
    /// The refusal has a cut in the log.
    RefusedAtCut,
    /// The log holds no decision, and the writer says how far the write came.
    Refused,
}

/// What the reply says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    Applied,
    Fences,
    Validated,
    AnswerErased,
    ErasedLate,
    RecordedRefusal,
    Refusal,
    /// The writer answered what this order cannot have. The write may stand.
    Unknown,
}

/// A durable refusal takes its evidence from the log. Otherwise the exchange speaks for itself.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal<C, E> {
    Recorded(C),
    Unrecorded(E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if *cut is Some { Answer::RefusedAtCut } else { Answer::Refused },
))]
pub(super) fn refusal_answer<C>(cut: &Option<C>) -> Answer {
    match cut {
        Some(_) => Answer::RefusedAtCut,
        None => Answer::Refused,
    }
}

/// Keep the reason, site and evidence together. The verdict selects exactly one source of finality.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match cut {
        Some(at) => if verdict is RecordedRefusal { Some((Refusal::Recorded(at), details)) } else { None },
        None => if verdict is Refusal { Some((Refusal::Unrecorded(exchange), details)) } else { None },
    },
))]
pub(super) fn refusal_parts<C, E, D>(
    verdict: Told, cut: Option<C>, exchange: E, details: D,
) -> Option<(Refusal<C, E>, D)> {
    match (verdict, cut) {
        (Told::RecordedRefusal, Some(at)) => Some((Refusal::Recorded(at), details)),
        (Told::Refusal, None) => Some((Refusal::Unrecorded(exchange), details)),
        (Told::RecordedRefusal, None) | (Told::Refusal, Some(_)) => None,
        (Told::Applied | Told::Fences | Told::Validated | Told::AnswerErased | Told::ErasedLate | Told::Unknown, _) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Applied == (answer is Applied),
        out is Fences == (answer is FenceNoop && ordered is Submit),
        out is Validated == (answer is Validated),
        out is AnswerErased == (answer is AnswerErased),
        out is ErasedLate == (answer is ErasedLate && ordered is Submit),
        out is RecordedRefusal == (answer is RefusedAtCut),
        out is Refusal == (answer is Refused),
))]
pub(super) fn told(ordered: Ordered, answer: Answer) -> Told {
    match (answer, ordered) {
        (Answer::Applied, _) => Told::Applied,
        (Answer::Validated, _) => Told::Validated,
        (Answer::AnswerErased, _) => Told::AnswerErased,
        (Answer::RefusedAtCut, _) => Told::RecordedRefusal,
        (Answer::Refused, _) => Told::Refusal,
        (Answer::FenceNoop, Ordered::Submit) => Told::Fences,
        (Answer::ErasedLate, Ordered::Submit) => Told::ErasedLate,
        (Answer::FenceNoop | Answer::ErasedLate, Ordered::Publication) => Told::Unknown,
    }
}
