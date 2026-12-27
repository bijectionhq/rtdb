//! When a row with an expiry is live, on the caller's clock.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.live
pub open spec fn live(expires: Option<i64>, at: i64) -> bool {
    match expires {
        None => true,
        Some(end) => at < end,
    }
}

// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.witnessHeld
pub open spec fn witness_held_spec(instant: Option<i64>, expiry: i64) -> bool {
    match instant {
        None => true,
        Some(clock) => clock < expiry,
    }
}
}

/// The system cell of a typed row that holds its expiry.
pub const EXPIRES: &str = "_expires";

/// An admitted row has already passed the cut. Only a later read clock can exclude its withdrawal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == witness_held_spec(instant, expiry)))]
pub fn witness_held(instant: Option<i64>, expiry: i64) -> bool {
    match instant {
        None => true,
        Some(clock) => expiry_live_at(Some(expiry), clock),
    }
}

/// A row projection is sufficient even in a footprint that also names index sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out == (!places && !rows)))]
pub fn expiry_by_row(places: bool, rows: bool) -> bool { places || rows }

/// Whether a row with an optional expiry is live at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == live(expires, at),
))]
pub fn expiry_live_at(expires: Option<i64>, at: i64) -> bool {
    match expires {
        Some(end) => end > at,
        None => true,
    }
}

/// The instant at which a scan judges lifetimes: the last one of its system window, or the time of the open transaction where
/// that is later. `None` where the scan asks for expired rows too, or where no row of the table can expire.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> asks_expired || !may_expire,
        out is Some ==> last <= out->0,
        out is Some && transaction is Some ==> transaction->0 <= out->0,
        out is Some ==> out->0 == last || out == transaction,
))]
pub fn judged_at(asks_expired: bool, may_expire: bool, last: i64, transaction: Option<i64>) -> Option<i64> {
    if asks_expired || !may_expire { return None; }
    match transaction {
        Some(time) if time > last => Some(time),
        _ => Some(last),
    }
}

/// Whether time alone can still end a row that is live at `at`: a guard keeps each such row, since a later commit may find
/// it expired without an edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expires is Some && live(expires, at)),
))]
pub fn ends_by_time(expires: Option<i64>, at: i64) -> bool {
    match expires {
        Some(_) => expiry_live_at(expires, at),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_read_clock_can_only_remove_withdrawals() {
        assert!(witness_held(None, i64::MIN));
        assert!(witness_held(Some(-1), 0));
        assert!(!witness_held(Some(0), 0));
        assert!(!witness_held(Some(i64::MAX), 0));
        assert!(expiry_by_row(true, false));
        assert!(expiry_by_row(false, true));
        assert!(!expiry_by_row(false, false));
    }
}
