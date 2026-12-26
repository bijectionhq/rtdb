//! Admission of a captured head for a fresh read on one version line.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::cmp::Ordering;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Miss { NoProbe, NoHead, Database, Incomparable, Behind }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn covers(order: Option<Ordering>) -> bool {
    order == Some(Ordering::Less) || order == Some(Ordering::Equal)
}

pub(crate) open spec fn available<T>(value: Option<T>, miss: Miss) -> Result<T, Miss> {
    match value { Some(v) => Ok(v), None => Err(miss) }
}

pub(crate) open spec fn scope(asked: u128, installed: u128) -> Result<(), Miss> {
    if asked == installed { Ok(()) } else { Err(Miss::Database) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(probe, Miss::NoProbe),
))]
pub(crate) fn fresh_probe<T>(probe: Option<T>) -> Result<T, Miss> {
    match probe { Some(p) => Ok(p), None => Err(Miss::NoProbe) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(state, Miss::NoHead),
))]
pub(crate) fn installed_head<T>(state: Option<T>) -> Result<T, Miss> {
    match state { Some(s) => Ok(s), None => Err(Miss::NoHead) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (asked == installed),
))]
pub(crate) fn same_database(asked: u128, installed: u128) -> bool {
    asked == installed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scope(asked, installed),
))]
pub(crate) fn check_database(asked: u128, installed: u128) -> Result<(), Miss> {
    if same_database(asked, installed) { Ok(()) } else { Err(Miss::Database) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(order, Miss::Incomparable),
))]
pub(crate) fn comparable(order: Option<Ordering>) -> Result<Ordering, Miss> {
    match order { Some(o) => Ok(o), None => Err(Miss::Incomparable) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers(Some(order)),
))]
pub(crate) fn reached(order: Ordering) -> bool {
    matches!(order, Ordering::Less | Ordering::Equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if covers(Some(order)) { Ok(()) } else { Err(Miss::Behind) },
))]
pub(crate) fn check_position(order: Ordering) -> Result<(), Miss> {
    if reached(order) { Ok(()) } else { Err(Miss::Behind) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> covers(order),
        out is Err ==> out == if order is None { Err(Miss::Incomparable) } else { Err(Miss::Behind) },
))]
pub(crate) fn check_basis(order: Option<Ordering>) -> Result<(), Miss> {
    match comparable(order) {
        Ok(position) => check_position(position),
        Err(miss) => Err(miss),
    }
}
