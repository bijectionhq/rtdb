//! When the record of an erase may be retired, and from when one that still stands waits too long.
//!
//! The entry of an erase is what refuses a read, a decision or a captured answer from before the erase. It may be removed only
//! after the last of them is over, on the keeper's lower bound of the time. All times are in microseconds.
//!
//! Verus area `retirement_window`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Nothing from before the erase at `erased` can still be used at `lower`: no witness, no decision under its lease and no
/// answer captured until `inflight`.
pub(crate) open spec fn all_over(erased: int, lower: int, witness: int, lease: int, inflight: int) -> bool {
    lower >= erased && lower > erased + witness && lower >= erased + lease && lower > inflight
}

/// `window` after `erased`, at most the last time that can be written.
pub(crate) open spec fn latest(erased: int, window: int) -> int {
    if erased + window <= i64::MAX { erased + window } else { i64::MAX as int }
}

}

/// Whether every window of the erase at `erased` is over at `lower`. `lease` holds the allowance for skew already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == all_over(erased as int, lower as int, witness as int, lease as int, inflight as int),
))]
pub(super) fn elapsed(erased: i64, lower: i64, witness: u128, lease: u128, inflight: i64) -> bool {
    if lower < erased { return false; }
    let age = (lower as i128 - erased as i128) as u128;
    age > witness && age >= lease && lower > inflight
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= erased,
        out <= latest(erased as int, window as int),
        erased >= 0 ==> out == latest(erased as int, window as int),
))]
fn after(erased: i64, window: u128) -> i64 {
    let window = if window < i64::MAX as u128 { window as i64 } else { i64::MAX };
    if erased > i64::MAX - window { i64::MAX } else { erased + window }
}

/// From when an entry that still stands waits too long: every window is over, and so is the deadline `erase_by`, by which the
/// receipt of the erase has to settle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= erase_by && out >= inflight,
        erased >= 0 ==> out >= latest(erased as int, witness as int) && out >= latest(erased as int, lease as int),
        out == erase_by || out == inflight || out <= latest(erased as int, witness as int) || out <= latest(erased as int, lease as int),
))]
pub(super) fn due(erased: i64, witness: u128, lease: u128, inflight: i64, erase_by: i64) -> i64 {
    let mut due = after(erased, witness);
    let leased = after(erased, lease);
    if leased > due { due = leased; }
    if inflight > due { due = inflight; }
    if erase_by > due { due = erase_by; }
    due
}

/// The exclusive floor and the count of retired entries after the entry `number` at `position` is retired. `previous` is the
/// position retired last and the count until then. An entry that is missing in between keeps the count short, so it refuses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some((floor, entries)) => floor == position + 1 && entries == number && match previous {
            Some((through, retired)) => through < position && number == retired + 1,
            None => number == 1,
        },
        None => position == u64::MAX || match previous {
            Some((through, retired)) => position <= through || number != retired + 1,
            None => number != 1,
        },
    },
))]
pub(crate) fn following(previous: Option<(u64, u64)>, position: u64, number: u64) -> Option<(u64, u64)> {
    let retired = match previous {
        Some((through, retired)) => {
            if position <= through { return None; }
            retired
        }
        None => 0,
    };
    if retired == u64::MAX || number != retired + 1 || position == u64::MAX { return None; }
    Some((position + 1, number))
}
