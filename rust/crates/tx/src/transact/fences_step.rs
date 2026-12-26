//! Scope, enrollment and read-back of ordered fence writes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn agrees(actual: (u128, u64), expected: Option<(u128, u64)>) -> bool {
    expected is None || expected == Some(actual)
}

pub open spec fn authorized(namespace: bool, incarnation: bool) -> bool {
    incarnation && namespace
}

pub open spec fn covered(enrolling: bool, registered: bool) -> bool {
    enrolling ==> registered
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees(actual, expected),
))]
pub(crate) fn accepts_incarnation(actual: (u128, u64), expected: Option<(u128, u64)>) -> bool {
    match expected {
        None => true,
        Some(key) => actual.0 == key.0 && actual.1 == key.1,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == authorized(namespace, incarnation),
))]
pub(crate) fn authority_scope(namespace: bool, incarnation: bool) -> bool {
    namespace && incarnation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sealed == Some(true)),
))]
pub(crate) fn sealed_raise(sealed: Option<bool>) -> bool {
    matches!(sealed, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covered(enrolling, registered),
))]
pub(crate) fn enrollment_covered(enrolling: bool, registered: bool) -> bool {
    !enrolling || registered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (issuer, local) {
        (Some(one), Some(two)) => Some((one, two)),
        _ => None,
    },
))]
pub(crate) fn floor_check<I, L>(issuer: Option<I>, local: Option<L>) -> Option<(I, L)> {
    match (issuer, local) {
        (Some(i), Some(l)) => Some((i, l)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == required),
))]
pub(crate) fn committed_scope(actual: (u128, u64), required: (u128, u64)) -> bool {
    accepts_incarnation(actual, Some(required))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match folded {
        Ok(pair) => if pair.0 { None } else { Some(pair.1) },
        Err(_) => None,
    },
))]
pub(crate) fn confirmed_noop<T, E>(folded: Result<(bool, T), E>) -> Option<T> {
    match folded {
        Ok((false, states)) => Some(states),
        Ok((true, _)) | Err(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if superseded { Some(current) } else { None },
))]
pub(crate) fn lineage_detail<T>(superseded: bool, current: T) -> Option<T> {
    if superseded { Some(current) } else { None }
}
