//! What an order needs before its receipt, and what the attempts under one receipt say of it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: receipt_step = RTDB.Cell.ReceiptRace.discardConflict
pub open spec fn discard_conflict_spec(same_feed: bool, same_source: bool, preparation: Option<(bool, bool)>) -> bool {
    !(same_feed && same_source && (preparation == None || preparation == Some((true, true))))
}

/// The end of a reservation that began at `began`, as far as the clock reaches.
pub open spec fn ends_at(began: i64) -> int {
    if began + 300_000 > i64::MAX { i64::MAX as int } else { began + 300_000 }
}

}

use rtdb_value::birth::FORK_RESERVATION_MILLIS;

/// The issue time up to which receipts may be gone. A pool without a watermark deleted none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        watermark matches Some(at) ==> out == at,
        watermark is None ==> out == i64::MIN,
))]
pub(super) fn expired_through(watermark: Option<i64>) -> i64 {
    match watermark {
        Some(at) => at,
        None => i64::MIN,
    }
}

/// Whether a filtered fork lacks the exact time of its cut, by which the filter judges the rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (filtered && !timed),
))]
// lean-link: receipt_step = RTDB.Cell.ReceiptRace.missingFilterTime
pub(super) fn filter_lacks_time(filtered: bool, timed: bool) -> bool {
    filtered && !timed
}

/// Whether a discard names another fork than the one that was reserved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == discard_conflict_spec(same_feed, same_source, preparation),
        !out <==> same_feed && same_source && (preparation is None || preparation == Some((true, true))),
))]
pub(super) fn another_reservation(same_feed: bool, same_source: bool, preparation: Option<(bool, bool)>) -> bool {
    let mismatch = match preparation {
        None => false,
        Some((reservation, filtered)) => !reservation || !filtered,
    };
    !same_feed || !same_source || mismatch
}

/// When the reservation of a fork ends that a keeper's clock saw begin at `began`. It never ends before it began.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == ends_at(began),
        out >= began,
))]
pub(super) fn reservation_end(began: i64) -> i64 {
    if began > i64::MAX - FORK_RESERVATION_MILLIS { i64::MAX } else { began + FORK_RESERVATION_MILLIS }
}

/// Whether a refusal must say that an earlier attempt may have taken effect. `on_its_way` says that the database is moving or
/// resuming, and `moved` that it is served elsewhere by now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !created_fresh && (on_its_way || moved),
))]
pub(super) fn prior_use_unknown(created_fresh: bool, on_its_way: bool, moved: bool) -> bool {
    !created_fresh && (on_its_way || moved)
}

/// Whether the refusal of a restore stands as it was given: the restore may have taken effect, or it was given up already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> not_applied && !given_up,
))]
pub(super) fn refusal_stands(not_applied: bool, given_up: bool) -> bool {
    !not_applied || given_up
}
