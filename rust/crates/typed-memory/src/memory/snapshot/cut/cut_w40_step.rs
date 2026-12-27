//! How two ordered streams merge into one edit, and what a decoded edit starts from.
//!
//! `verification/verus/w40_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a merge of two ascending streams does with the entries at their heads.
#[derive(Clone, Copy)]
pub(super) enum Advance {
    /// The key stands only in the prior stream.
    Gone,
    /// The key stands only in the next one.
    Put,
    /// Both have it.
    Both,
    End,
}

/// The state that an edit turns. `T` is the cut before it.
pub(super) enum Basis<T> {
    Empty,
    Prior(T),
    /// The edit follows a cut that the reader does not have.
    Missing,
}

/// Where a decoded table comes from. `P` is the table that the cut before has, and `D` a definition written with the edit.
pub(super) enum TableSource<P, D> {
    Kept(P),
    Redefined(P, D),
    Fresh(D),
    /// Neither the cut before nor the edit defines it.
    Undefined,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `order` compares the head of the prior stream with that of the next one, where both have one.
pub(super) open spec fn advanced(prior: bool, next: bool, order: i8) -> Advance {
    if prior && next {
        if order < 0 { Advance::Gone } else if order > 0 { Advance::Put } else { Advance::Both }
    } else if prior {
        Advance::Gone
    } else if next {
        Advance::Put
    } else {
        Advance::End
    }
}

pub(super) open spec fn based<T>(follows: bool, prior: Option<T>) -> Basis<T> {
    if !follows { Basis::Empty } else {
        match prior { Some(prior) => Basis::Prior(prior), None => Basis::Missing }
    }
}

pub(super) open spec fn sourced<P, D>(held: Option<P>, defined: Option<D>) -> TableSource<P, D> {
    match (held, defined) {
        (Some(held), Some(defined)) => TableSource::Redefined(held, defined),
        (Some(held), None) => TableSource::Kept(held),
        (None, Some(defined)) => TableSource::Fresh(defined),
        (None, None) => TableSource::Undefined,
    }
}

/// Every slot is one of `length`, and each comes once and in order.
pub(super) open spec fn in_slots(gone: Seq<usize>, length: int) -> bool {
    &&& forall|i: int, j: int| 0 <= i < j < gone.len() ==> #[trigger] gone[i] < #[trigger] gone[j]
    &&& forall|i: int| 0 <= i < gone.len() ==> #[trigger] gone[i] < length
}

}

/// The next move of a merge. `prior` and `next` say which streams still have an entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advanced(prior, next, order)))]
pub(super) fn advance(prior: bool, next: bool, order: i8) -> Advance {
    if prior && next {
        if order < 0 {
            Advance::Gone
        } else if order > 0 {
            Advance::Put
        } else {
            Advance::Both
        }
    } else if prior {
        Advance::Gone
    } else if next {
        Advance::Put
    } else {
        Advance::End
    }
}

/// What an edit turns. `follows` is what its writer noted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == based(follows, prior)))]
pub(super) fn basis<T>(follows: bool, prior: Option<T>) -> Basis<T> {
    if !follows { return Basis::Empty; }
    match prior {
        Some(prior) => Basis::Prior(prior),
        None => Basis::Missing,
    }
}

/// Where a table comes from that the edit names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sourced(held, defined)))]
pub(super) fn table_source<P, D>(held: Option<P>, defined: Option<D>) -> TableSource<P, D> {
    match held {
        Some(held) => match defined {
            Some(defined) => TableSource::Redefined(held, defined),
            None => TableSource::Kept(held),
        },
        None => match defined {
            Some(defined) => TableSource::Fresh(defined),
            None => TableSource::Undefined,
        },
    }
}

/// Whether the places of the versions that went are places of a row with `length` versions, each named once and in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_slots(gone@, length as int)))]
pub(super) fn slots_stand(gone: &[usize], length: usize) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= gone@.len(),
            forall|i: int, j: int| 0 <= i < j < at ==> #[trigger] gone@[i] < #[trigger] gone@[j],
            forall|i: int| 0 <= i < at ==> #[trigger] gone@[i] < length,
        decreases gone@.len() - at,
    ))]
    while at < gone.len() {
        if gone[at] >= length {
            return false;
        }
        if at > 0 && gone[at - 1] >= gone[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// The first version of a row that its table indexes again. A row that only got versions keeps what the table has of the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if rewritten { 0usize } else { held }))]
pub(super) fn first_turned(rewritten: bool, held: usize) -> usize {
    if rewritten { 0 } else { held }
}
