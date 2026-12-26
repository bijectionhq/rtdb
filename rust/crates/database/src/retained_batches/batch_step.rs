//! Positions, clock lookups and charges of a retained change scan.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after == 0)))]
pub(super) fn starts_at_birth(after: u64) -> bool {
    after == 0
}

/// When there is no recorded time, only the captured head can use the minimum time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (upper != head)))]
pub(super) fn reads_batch_time(upper: u64, head: u64) -> bool {
    upper != head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    position == 0 ==> out == 0,
    position > 0 ==> out + 1 == position,
))]
pub(super) fn position_before(position: u64) -> u64 {
    position.saturating_sub(1)
}

/// If the interval ends at a restore, its marker takes precedence over one the cursor has crossed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stop is Some ==> out == stop,
    stop is None ==> out == crossed,
))]
pub(super) fn told_restore<T>(stop: Option<T>, crossed: Option<T>) -> Option<T> {
    match stop {
        Some(mark) => Some(mark),
        None => crossed,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn charged(payload: int) -> int {
    let held = if payload > usize::MAX { usize::MAX as int } else { payload };
    if held + 128 > u64::MAX { u64::MAX as int } else { held + 128 }
}
}

/// Account for the document and entity key in host bytes, then charge the fixed record overhead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == charged(document + key)))]
pub(super) fn event_charge(document: usize, key: usize) -> u64 {
    (document.saturating_add(key) as u64).saturating_add(128)
}

#[cfg(test)]
#[test]
fn the_birth_has_no_earlier_position_and_restore_stops_take_precedence() {
    assert!(starts_at_birth(0));
    assert!(!starts_at_birth(1));
    assert_eq!(position_before(0), 0);
    assert_eq!(position_before(u64::MAX), u64::MAX - 1);
    assert!(!reads_batch_time(8, 8));
    assert!(reads_batch_time(7, 8));
    assert_eq!(told_restore(Some(7), Some(4)), Some(7));
    assert_eq!(told_restore(None, Some(4)), Some(4));
    assert_eq!(event_charge(3, 5), 136);
    assert_eq!(event_charge(usize::MAX, 1), (usize::MAX as u64).saturating_add(128));
}
