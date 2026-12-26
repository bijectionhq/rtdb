//! Custody follows the value through reassembly, combination and refusal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Deadline<T> {
    Ready(Option<T>),
    Compare(T, T),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: answer_egress = RTDB.Read.Changes.joinedGrants
pub open spec fn combined<G>(left: Seq<G>, right: Seq<G>) -> Seq<G> {
    left + right
}

// lean-link: answer_egress = RTDB.Read.Changes.carry
pub open spec fn carried<T, G>(value: T, grants: Seq<G>) -> (T, Seq<G>) {
    (value, grants)
}

// lean-link: answer_egress = RTDB.Read.Changes.clearedResult
pub open spec fn cleared_result_spec<T, E, G>(answer: Result<T, E>, grants: Seq<G>) -> Result<(T, Seq<G>), E> {
    match answer {
        Ok(reply) => Ok((reply, grants)),
        Err(error) => Err(error),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == seq![grant],
))]
pub(crate) fn single<G>(grant: G) -> Vec<G> {
    let mut grants = Vec::new();
    grants.push(grant);
    grants
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match region { Some(r) => Some((value, r)), None => None },
))]
pub(crate) fn confirmed<T, R>(value: T, region: Option<R>) -> Option<(T, R)> {
    match region {
        Some(r) => Some((value, r)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0, out.1@) == carried(value, grants@),
))]
pub(crate) fn split<T, G>(value: T, grants: Vec<G>) -> (T, Vec<G>) {
    (value, grants)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0, out.1@) == carried(reply, grants@),
))]
pub(crate) fn over<T, G>(grants: Vec<G>, reply: T) -> (T, Vec<G>) {
    (reply, grants)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == combined(left@, right@),
))]
pub(crate) fn joined<G>(left: Vec<G>, right: Vec<G>) -> Vec<G> {
    let mut left = left;
    let mut right = right;
    left.append(&mut right);
    left
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (held, next) {
        (Some(a), Some(b)) => Deadline::Compare(a, b),
        (Some(a), None) => Deadline::Ready(Some(a)),
        (None, b) => Deadline::Ready(b),
    },
))]
pub(crate) fn deadline<T>(held: Option<T>, next: Option<T>) -> Deadline<T> {
    match (held, next) {
        (Some(a), Some(b)) => Deadline::Compare(a, b),
        (Some(a), None) => Deadline::Ready(Some(a)),
        (None, b) => Deadline::Ready(b),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (match out {
            Ok((value, kept)) => Ok((value, kept@)),
            Err(error) => Err(error),
        }) == cleared_result_spec(answer, grants@),
        match answer {
            Ok(value) => match out { Ok(pair) => (pair.0, pair.1@) == carried(value, grants@), Err(_) => false },
            Err(error) => out == Err(error),
        },
))]
pub(crate) fn transpose<T, E, G>(answer: Result<T, E>, grants: Vec<G>) -> Result<(T, Vec<G>), E> {
    match answer {
        Ok(value) => Ok((value, grants)),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0, out.1@) == carried(value, seq![grant]),
))]
pub(crate) fn clear<T, G>(value: T, grant: G) -> (T, Vec<G>) {
    (value, single(grant))
}
