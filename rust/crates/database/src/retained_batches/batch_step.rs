//! Positions, clock lookups and charges of a retained change scan.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: feed_told = RTDB.Read.FeedCopy.atBirth
pub open spec fn starts_at_birth_spec(cursor: u64) -> bool { cursor == 0 }

// lean-link: feed_told = RTDB.Read.FeedCopy.needsClock
pub open spec fn reads_batch_time_spec(upper: u64, head: u64) -> bool { head != upper }

// lean-link: feed_told = RTDB.Read.FeedCopy.adjacentCut
pub open spec fn position_before_spec(position: u64, earlier: u64) -> bool {
    if position == 0 { earlier == 0 } else { earlier + 1 == position }
}

pub(super) open spec fn prior(position: u64) -> u64 {
    if position == 0 { 0 } else { (position - 1) as u64 }
}

// lean-link: feed_told = RTDB.Read.FeedCopy.hasIdentity
pub open spec fn retain_id_spec(known: bool, decoded: Option<bool>) -> bool {
    known || decoded == Some(true)
}
}

/// A later named put supplies its own identity. No other write displaces a known name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match decoded {
        Some(Ok(name)) => Some(name),
        _ => known,
    },
    out is Some <==> retain_id_spec(known is Some, match decoded {
        Some(result) => Some(result is Ok),
        None => None,
    }),
))]
pub(super) fn retain_id<T, E>(known: Option<T>, decoded: Option<Result<T, E>>) -> Option<T> {
    match decoded {
        Some(Ok(id)) => Some(id),
        Some(Err(_)) | None => known,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == starts_at_birth_spec(after)))]
pub(super) fn starts_at_birth(after: u64) -> bool {
    after == 0
}

/// When there is no recorded time, only the captured head can use the minimum time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reads_batch_time_spec(upper, head)))]
pub(super) fn reads_batch_time(upper: u64, head: u64) -> bool {
    upper != head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == prior(position),
    position_before_spec(position, out),
    position == 0 ==> out == 0,
    position > 0 ==> out + 1 == position,
))]
pub(super) fn position_before(position: u64) -> u64 {
    position.saturating_sub(1)
}

/// An absent batch time supplies the minimum. A failed read cannot stand in for absence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match recorded {
        Err(error) => Err(error),
        Ok(None) => Ok(minimum),
        Ok(Some(time)) => Ok(time),
    },
))]
pub(super) fn batch_clock<T, E>(recorded: Result<Option<T>, E>, minimum: T) -> Result<T, E> {
    match recorded {
        Ok(Some(time)) => Ok(time),
        Ok(None) => Ok(minimum),
        Err(error) => Err(error),
    }
}

/// A failed current cut prevents the previous read. A successful pair keeps both cuts in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires current is Ok ==> call_requires(read, (prior(position),)),
    ensures
        current matches Err(error) ==> out == Err(error),
        current matches Ok(cut) ==> match out {
            Ok((now, before)) => now == cut && call_ensures(read, (prior(position),), Ok(before)),
            Err(error) => call_ensures(read, (prior(position),), Err(error)),
        },
))]
pub(super) fn cut_pair<C, E, F: FnOnce(u64) -> Result<C, E>>(
    position: u64, current: Result<C, E>, read: F,
) -> Result<(C, C), E> {
    let cut = match current { Ok(cut) => cut, Err(error) => return Err(error) };
    match read(position_before(position)) {
        Ok(before) => Ok((cut, before)),
        Err(error) => Err(error),
    }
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
fn identity_lookup_is_needed_only_until_a_named_put_survives() {
    let update = retain_id::<u64, u8>;
    assert_eq!(update(None, None), None);
    assert_eq!(update(None, Some(Err(1))), None);
    let known = update(None, Some(Ok(7)));
    assert_eq!(known, Some(7));
    assert_eq!(update(known, None), known);
    assert_eq!(update(known, Some(Err(1))), known);
    assert_eq!(update(known, Some(Ok(8))), Some(8));
}

#[cfg(test)]
#[test]
fn a_batch_keeps_cut_order_and_propagates_the_first_failure() {
    assert_eq!(batch_clock(Ok::<_, u8>(Some(4)), 0), Ok(4));
    assert_eq!(batch_clock(Ok::<_, u8>(None), 0), Ok(0));
    assert_eq!(batch_clock(Err(3), 0), Err(3));
    assert_eq!(cut_pair(0, Ok(0), |position| Ok::<_, u8>(position)), Ok((0, 0)));
    assert_eq!(cut_pair(u64::MAX, Ok(u64::MAX), |position| Ok::<_, u8>(position)), Ok((u64::MAX, u64::MAX - 1)));
    assert_eq!(cut_pair(8, Err::<u64, _>(3), |_| unreachable!()), Err(3));
    assert_eq!(cut_pair(8, Ok(8), |position| Err(position)), Err(7));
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
