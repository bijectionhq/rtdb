//! Which inherited erases the next mask record names, and what it tells of them.
//!
//! `verification/verus/w20_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn earliest(held: Option<i64>, next: i64) -> i64 {
    match held {
        Some(held) => if held < next { held } else { next },
        None => next,
    }
}

pub open spec fn rank_of(place: Option<usize>) -> usize {
    match place {
        Some(place) => place,
        None => usize::MAX,
    }
}
}

/// The mark that passed both the local cut and ancestor checks, retained across the refresh.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Refresh<M> {
    mark: M,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<M> Refresh<M> {
    pub(super) closed spec fn captured(self) -> M { self.mark }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires unreflected is None ==> call_requires(pending, (mark,)),
    ensures
        out matches Ok(Some(refresh)) ==> (unreflected is None && refresh.captured() == mark
            && call_ensures(pending, (mark,), Ok::<bool, E>(false))),
        out matches Ok(None) ==> (unreflected is Some || call_ensures(pending, (mark,), Ok::<bool, E>(true))),
        out matches Err(error) ==> (unreflected is None && call_ensures(pending, (mark,), Err::<bool, E>(error))),
))]
pub(super) fn begin_refresh<M: Copy, E, F: FnOnce(M) -> Result<bool, E>>(
    mark: M, unreflected: Option<u64>, pending: F,
) -> Result<Option<Refresh<M>>, E> {
    if unreflected.is_some() { return Ok(None); }
    match pending(mark) {
        Err(error) => Err(error),
        Ok(true) => Ok(None),
        Ok(false) => Ok(Some(Refresh { mark })),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<M> Refresh<M> {
    /// Losing the reading while refreshing cannot confirm a recorded cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(same, (self.captured(),)),
        ensures
            out ==> call_ensures(same, (self.captured(),), Some(true)),
            !out ==> (call_ensures(same, (self.captured(),), None::<bool>)
                || call_ensures(same, (self.captured(),), Some(false))),
    ))]
    pub(super) fn confirms<F: FnOnce(M) -> Option<bool>>(self, same: F) -> bool {
        matches!(same(self.mark), Some(true))
    }
}

/// Whether the erases of a ledger are another database's.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> database != own,
))]
pub(crate) fn is_foreign(database: u128, own: u128) -> bool {
    database != own
}

/// Where an issuer stands among the ancestors, the nearest first. One that is no ancestor comes last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rank_of(place),
))]
pub(crate) fn issuer_rank(place: Option<usize>) -> usize {
    match place {
        Some(place) => place,
        None => usize::MAX,
    }
}

/// The deadline of a record that waits for several erases: the earliest of theirs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == earliest(held, next),
))]
pub(crate) fn first_deadline(held: Option<i64>, next: i64) -> i64 {
    match held {
        Some(held) => if next < held { next } else { held },
        None => next,
    }
}

/// Whether an admitted schema is the one of the corrections that a mask record can carry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> family && schema,
))]
pub(crate) fn admits_corrections(family: bool, schema: bool) -> bool {
    family && schema
}

/// Whether a record leaves out rows of which an operator has to hear.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> gone > 0 || unread > 0,
))]
pub(crate) fn loses_counts(gone: u64, unread: u64) -> bool {
    gone != 0 || unread != 0
}

/// How many bytes of evidence a record may carry: less where its erases can be divided over several records.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if divisible { part } else { whole },
))]
pub(crate) fn evidence_room(divisible: bool, part: u64, whole: u64) -> u64 {
    if divisible { part } else { whole }
}

/// Whether the evidence of some rows did not fit, so that a shorter prefix of the erases is tried.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unread > 0,
))]
pub(crate) fn overflows(unread: u64) -> bool {
    unread > 0
}

/// Whether an erase of samples came after the cut that is restored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position < erased,
))]
pub(crate) fn erased_after(erased: u64, position: u64) -> bool {
    erased > position
}
