//! Evidence held by one answer replay at one predecessor and assigned time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: predecessor_step = RTDB.Transaction.Predecessor.sameRound
pub closed spec fn same_round_spec(
    same_meta: bool, catalog: bool, mask: bool, pinned: u64, applied: u64, assigned: i64, time: i64,
) -> bool {
    same_meta && catalog && mask && pinned == applied && assigned == time
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_round_spec(same_meta, catalog, mask, pinned, applied, assigned, time),
))]
pub(super) fn same_round(
    same_meta: bool, catalog: bool, mask: bool, pinned: u64, applied: u64, assigned: i64, time: i64,
) -> bool {
    pinned == applied && assigned == time && same_meta && catalog && mask
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Read<T> {
    Requested(T),
    Compared(bool),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (*read is Requested) <==> (out is None),
        (*read) matches Read::Compared(agrees) ==> out == Some(agrees),
))]
pub(super) fn answer<T>(read: &Read<T>) -> Option<bool> {
    match read {
        Read::Requested(_) => None,
        Read::Compared(agrees) => Some(*agrees),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        result matches Ok(agrees) ==> out == Ok::<Read<T>, E>(Read::Compared(agrees)),
        result matches Err(error) ==> out == Err::<Read<T>, E>(error),
))]
pub(super) fn finish<T, E>(result: Result<bool, E>) -> Result<Read<T>, E> {
    match result {
        Ok(agrees) => Ok(Read::Compared(agrees)),
        Err(error) => Err(error),
    }
}
