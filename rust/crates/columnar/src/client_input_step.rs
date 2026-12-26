//! Union name resolution and client values sent to the shared coercion judge.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn matched<E>(name: Result<bool, E>) -> bool { name == Ok(true) }

pub open spec fn conflict(member: bool) -> bool { !member }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == matched(name),
))]
pub(crate) fn matches_name<E>(name: Result<bool, E>) -> bool {
    match name { Ok(equal) => equal, Err(_) => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == conflict(member),
))]
pub(crate) fn is_foreign(member: bool) -> bool {
    !member
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read { Some((ty, false)) => Some(ty), _ => None },
))]
pub(crate) fn conflicting_leg<T>(read: Option<(T, bool)>) -> Option<T> {
    match read {
        Some((ty, member)) if is_foreign(member) => Some(ty),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !null,
))]
pub(crate) fn list_type(null: bool) -> bool {
    !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read { Ok(cell) => cell, Err(_) => None },
))]
pub(crate) fn read_cell<T, E>(read: Result<Option<T>, E>) -> Option<T> {
    match read { Ok(cell) => cell, Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if judged { Some(raw) } else { None },
))]
pub(crate) fn judged_cell<T>(judged: bool, raw: T) -> Option<T> {
    if judged { Some(raw) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match number { Some(n) => Some((n, width)), None => None },
))]
pub(crate) fn unsigned_cell<W>(number: Option<u64>, width: W) -> Option<(u64, W)> {
    match number { Some(n) => Some((n, width)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cause { Some(why) => Some((entering, why)), None => None },
))]
pub(crate) fn with_cause<T, E>(entering: T, cause: Option<E>) -> Option<(T, E)> {
    match cause { Some(why) => Some((entering, why)), None => None }
}
