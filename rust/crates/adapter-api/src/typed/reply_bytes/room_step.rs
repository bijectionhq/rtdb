//! Charge the replacement in full while the old reply is still held.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Room {
    pub(crate) total: usize,
    pub(crate) additional: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn capped(n: int) -> int {
    if n > usize::MAX { usize::MAX as int } else { n }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(left + right), out >= left,
))]
fn plus(left: usize, right: usize) -> usize {
    if left > usize::MAX - right { usize::MAX } else { left + right }
}

/// The smallest replacement and the preferred replacement, if either is needed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (capped(len + more) <= capacity),
        out matches Some((minimum, preferred)) ==> (
            minimum.total == capped(len + more)
            && minimum.total > capacity
            && preferred.total >= minimum.total
            && preferred.total >= capped(2 * capacity)
            && (preferred.total == minimum.total || preferred.total == capped(2 * capacity))
            && len + minimum.additional == minimum.total
            && len + preferred.additional == preferred.total
        ),
))]
pub(crate) fn growth(len: usize, capacity: usize, more: usize) -> Option<(Room, Room)> {
    let needed = plus(len, more);
    if needed <= capacity {
        return None;
    }
    let doubled = plus(capacity, capacity);
    let target = if doubled > needed { doubled } else { needed };
    Some((
        Room { total: needed, additional: needed - len },
        Room { total: target, additional: target - len },
    ))
}

/// A successful reservation travels with its room. Only the minimum can be retried.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Replacement<T> {
    Charged(Room, T),
    Retry(Room),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Replacement::Charged(room, charge) ==> (room == preferred && reserved == Some(charge)),
        out matches Replacement::Retry(room) ==> (room == minimum && reserved is None),
))]
pub(crate) fn replacement<T>(minimum: Room, preferred: Room, reserved: Option<T>) -> Replacement<T> {
    match reserved {
        Some(charge) => Replacement::Charged(preferred, charge),
        None => Replacement::Retry(minimum),
    }
}
