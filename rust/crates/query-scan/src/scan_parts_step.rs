//! Scan route projections, one-shot sources and union progress.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Part<P, F, B> {
    Local(P),
    Fragment(F),
    Resolved(Option<B>),
}

pub enum Route<U, O> {
    Union(U),
    Ordered(O),
}

pub(crate) enum Advance<B> { Emit(B), Retire }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn terminal(erased: bool, retired: bool) -> bool {
    erased || retired
}

pub open spec fn emitted<T>(batch: Option<T>) -> bool {
    batch is Some
}

pub open spec fn drained(parts: usize) -> bool {
    parts < 1
}

pub open spec fn filterable(parts: usize, all_eligible: bool) -> bool {
    !drained(parts) && all_eligible
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Part::<P, F, B>::Resolved(Some(batch)),
))]
pub(crate) fn resolved<P, F, B>(batch: B) -> Part<P, F, B> {
    Part::Resolved(Some(batch))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Part::<P, F, B>::Fragment(pending),
))]
pub(crate) fn fragment<P, F, B>(pending: F) -> Part<P, F, B> {
    Part::Fragment(pending)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> terminal(erased, retired),
))]
pub(crate) fn definite(erased: bool, retired: bool) -> bool {
    retired || erased
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> drained(parts),
))]
pub(crate) fn exhausted(parts: usize) -> bool {
    parts == 0
}

/// A fragment may still answer remotely even when it owns a local fallback.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (*part) matches Part::Local(p) ==> (out matches Some(q) && *q == p),
        (out is Some) <==> (*part) is Local,
))]
pub(crate) fn filter_target<P, F, B>(part: &Part<P, F, B>) -> Option<&P> {
    match part {
        Part::Local(partition) => Some(partition),
        Part::Fragment(_) | Part::Resolved(_) => None,
    }
}

/// The caller drops the residual only if the whole union can take the filter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> filterable(parts, all_eligible),
))]
pub(crate) fn filter_union(parts: usize, all_eligible: bool) -> bool {
    parts != 0 && all_eligible
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (*route) matches Route::Union(u) ==> (out matches Some(v) && *v == u),
        (*route) is Ordered ==> out is None,
))]
pub(crate) fn union<U, O>(route: &Route<U, O>) -> Option<&U> {
    match route {
        Route::Union(parts) => Some(parts),
        Route::Ordered(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (*route) matches Route::Ordered(o) ==> (out matches Some(v) && *v == o),
        (*route) is Union ==> out is None,
))]
pub(crate) fn ordered<U, O>(route: &Route<U, O>) -> Option<&O> {
    match route {
        Route::Ordered(merge) => Some(merge),
        Route::Union(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == *old(slot), *final(slot) == None::<T>,
))]
pub(crate) fn take_once<T>(slot: &mut Option<T>) -> Option<T> {
    slot.take()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures batch matches Some(rows) ==> out == Advance::<B>::Emit(rows),
        (out is Emit) <==> emitted(batch),
        batch is None ==> out is Retire,
))]
pub(crate) fn advance<B>(batch: Option<B>) -> Advance<B> {
    match batch {
        Some(rows) => Advance::Emit(rows),
        None => Advance::Retire,
    }
}

pub(crate) enum Reply<B, P> { Remote(B), Local(P) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        batches matches Some(rows) ==> out == Reply::<B, P>::Remote(rows),
        batches is None ==> out == Reply::<B, P>::Local(fallback),
))]
pub(crate) fn commit_reply<B, P>(batches: Option<B>, fallback: P) -> Reply<B, P> {
    match batches {
        Some(rows) => Reply::Remote(rows),
        None => Reply::Local(fallback),
    }
}

#[cfg(test)]
#[test]
fn empty_peer_result_commits_the_remote_source() {
    assert!(matches!(commit_reply(Some(0), 1), Reply::Remote(0)));
    assert!(matches!(commit_reply(None::<usize>, 1), Reply::Local(1)));
}
