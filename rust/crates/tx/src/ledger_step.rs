//! Projection and diagnostic fields of durable retry receipts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn visible(position: u64, projected: Option<u64>) -> u64 {
    match projected { None => position, Some(at) => at }
}

pub open spec fn represented(micros: u128) -> bool { micros <= i64::MAX }

pub open spec fn label<T>(decision: Result<bool, T>, yes: T, no: T, refused: T) -> T {
    match decision { Err(_) => refused, Ok(true) => yes, Ok(false) => no }
}

pub open spec fn code<T>(decision: Result<bool, T>) -> Option<T> {
    match decision { Ok(_) => None, Err(reason) => Some(reason) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer { Ok(key) => Some(key), Err(_) => None },
))]
pub(crate) fn decoded<T, E>(answer: Result<T, E>) -> Option<T> {
    match answer { Ok(key) => Some(key), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visible(position, projected),
))]
pub(crate) fn visible_position(position: u64, projected: Option<u64>) -> u64 {
    match projected { Some(at) => at, None => position }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (database, visible(position, projected)),
))]
pub(crate) fn receipt_basis(database: [u8; 16], position: u64, projected: Option<u64>) -> ([u8; 16], u64) {
    (database, visible_position(position, projected))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> represented(micros),
))]
pub(crate) fn window_fits(micros: u128) -> bool {
    micros <= i64::MAX as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if represented(micros) { micros as int } else { i64::MAX as int },
))]
pub(crate) fn window_micros(micros: u128) -> i64 {
    if window_fits(micros) { micros as i64 } else { i64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == label(decision, yes, no, refused),
))]
pub(crate) fn outcome_label<T>(decision: Result<bool, T>, yes: T, no: T, refused: T) -> T {
    match decision { Ok(true) => yes, Ok(false) => no, Err(_) => refused }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == code(decision),
))]
pub(crate) fn refusal_code<T>(decision: Result<bool, T>) -> Option<T> {
    match decision { Err(reason) => Some(reason), Ok(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (label(decision, yes, no, refused), code(decision)),
))]
pub(crate) fn conflict_details<T: Copy>(decision: Result<bool, T>, yes: T, no: T, refused: T) -> (T, Option<T>) {
    (outcome_label(decision, yes, no, refused), refusal_code(decision))
}
