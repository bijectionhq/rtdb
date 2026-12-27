//! Which end of a log its cause and the succession of its annex tell together.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the memo of a closing seal holds.
#[derive(Clone, Copy)]
pub(super) enum Memo {
    Empty,
    /// The one memo that a split carries.
    Split,
    Other,
}

/// Who continues the history, as the annex names them.
pub(super) enum Heirs<C, S> {
    Nobody,
    Children(C),
    /// Of a declared loss.
    Successor(S),
}

/// How a log ended. `M` is the memo of a decision.
pub(super) enum End<M, C, S> {
    Dropped,
    Decided(M),
    Split(C),
    Lost(S),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `None` where the cause and the annex disagree. A cause without a memo is a declared loss.
pub(super) open spec fn told<M, C, S>(memo: Option<(M, Memo)>, heirs: Heirs<C, S>) -> Option<End<M, C, S>> {
    match (memo, heirs) {
        (Some((memo, kind)), Heirs::Nobody) => Some(if kind is Empty { End::Dropped } else { End::Decided(memo) }),
        (Some((memo, kind)), Heirs::Children(children)) => if kind is Split { Some(End::Split(children)) } else { None },
        (Some(_), Heirs::Successor(_)) => None,
        (None, Heirs::Successor(successor)) => Some(End::Lost(successor)),
        (None, _) => None,
    }
}

}

/// Which memo a closing seal carries. An empty one is empty whatever else it is compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> length == 0,
        out is Split <==> length != 0 && splits,
))]
pub(super) fn memo_of(length: usize, splits: bool) -> Memo {
    if length == 0 {
        Memo::Empty
    } else if splits {
        Memo::Split
    } else {
        Memo::Other
    }
}

/// How a log ended. A split or a loss whose annex names other heirs, or none, is damaged and never reads as a drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == told(memo, heirs),
        out matches Some(End::Dropped) ==> memo is Some && heirs is Nobody,
))]
pub(super) fn end_of<M, C, S>(memo: Option<(M, Memo)>, heirs: Heirs<C, S>) -> Option<End<M, C, S>> {
    match memo {
        Some((memo, kind)) => match heirs {
            Heirs::Nobody => match kind {
                Memo::Empty => Some(End::Dropped),
                Memo::Split | Memo::Other => Some(End::Decided(memo)),
            },
            Heirs::Children(children) => match kind {
                Memo::Split => Some(End::Split(children)),
                Memo::Empty | Memo::Other => None,
            },
            Heirs::Successor(_) => None,
        },
        None => match heirs {
            Heirs::Successor(successor) => Some(End::Lost(successor)),
            Heirs::Nobody | Heirs::Children(_) => None,
        },
    }
}
