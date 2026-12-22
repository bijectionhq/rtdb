#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(test, verus_keep_ghost))]
pub type Key = (u128, i64, u64, i64);

#[cfg(any(test, verus_keep_ghost))]
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum KeyAdvance {
    Accept(Key),
    DuplicateKey(Key),
    Unsorted(Key),
}

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Disposition {
    MarkerBelow,
    Masked,
    Invisible,
    Current,
    RouteAt(i64),
}

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: compaction_step = RTDB.Repr.keyFieldsBefore
    pub open spec fn precedes(
        left_iid: nat, left_system: int, left_ordinal: nat, left_valid: int,
        right_iid: nat, right_system: int, right_ordinal: nat, right_valid: int,
    ) -> bool {
        left_iid < right_iid || (left_iid == right_iid &&
            (left_system > right_system || (left_system == right_system &&
                (left_ordinal > right_ordinal ||
                    (left_ordinal == right_ordinal && left_valid < right_valid)))))
    }

    pub open spec fn before(left: Key, right: Key) -> bool {
        precedes(left.0 as nat, left.1 as int, left.2 as nat, left.3 as int,
            right.0 as nat, right.1 as int, right.2 as nat, right.3 as int)
    }

    // lean-link: compaction_step = RTDB.Repr.Merge.markerWithinFloor
    pub open spec fn marker_may_elide(pos: nat, bound: nat) -> bool {
        pos <= bound
    }

    // lean-link: compaction_step = RTDB.Repr.Prec.before
    pub open spec fn earlier(event_time: int, event_ordinal: nat, erase_time: int, erase_ordinal: nat) -> bool {
        event_time < erase_time || (event_time == erase_time && event_ordinal < erase_ordinal)
    }

    // lean-link: compaction_step = RTDB.Repr.Exec.MergeStream.belowErasePosition
    pub open spec fn below_erase_position(position: nat, bound: nat) -> bool {
        position < bound
    }

    // lean-link: compaction_step = RTDB.Repr.Merge.canReadCell
    pub open spec fn visible_cell(lower: int, upper: int, start: int, end: int) -> bool {
        lower < upper && start < end
    }
}

#[cfg(any(test, verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match previous {
            None => KeyAdvance::Accept(current),
            Some(prior) => if before(prior, current) { KeyAdvance::Accept(current) }
                else if prior == current { KeyAdvance::DuplicateKey(prior) }
                else { KeyAdvance::Unsorted(prior) },
        },
))]
pub fn advance(previous: Option<Key>, current: Key) -> KeyAdvance {
    let Some(prior) = previous else {
        return KeyAdvance::Accept(current);
    };
    let ordered = if prior.0 != current.0 {
        prior.0 < current.0
    } else if prior.1 != current.1 {
        prior.1 > current.1
    } else if prior.2 != current.2 {
        prior.2 > current.2
    } else {
        prior.3 < current.3
    };
    if ordered {
        KeyAdvance::Accept(current)
    } else if prior == current {
        KeyAdvance::DuplicateKey(prior)
    } else {
        KeyAdvance::Unsorted(prior)
    }
}

#[cfg(any(test, verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (earlier(event.0 as int, event.1 as nat, erase.0 as int, erase.1 as nat)
            && (bound is None || below_erase_position(position as nat, bound->Some_0 as nat))),
))]
pub fn erase_masks(event: (i64, u64), erase: (i64, u64), position: u64, bound: Option<u64>) -> bool {
    let earlier = event.0 < erase.0 || (event.0 == erase.0 && event.1 < erase.1);
    earlier
        && match bound {
            Some(bound) => position < bound,
            None => true,
        }
}

#[cfg(any(test, verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visible_cell(lower as int, upper as int, start as int, end as int),
))]
pub fn retains_cell(lower: i64, upper: i64, start: i64, end: i64) -> bool {
    lower < upper && start < end
}

/// `prune_through` is a bound already authorized by the table floor and complete input coverage.
/// `visible_recency` is absent for an empty visible region, and `i64::MAX` denotes an unbounded region.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        erase ==> (out == Disposition::MarkerBelow <==>
            prune_through is Some && marker_may_elide(position as nat, prune_through->Some_0 as nat)),
        erase && out != Disposition::MarkerBelow ==> out == Disposition::Current,
        !erase && masked ==> out == Disposition::Masked,
        !erase && !masked && visible_recency is None ==> out == Disposition::Invisible,
        !erase && !masked && visible_recency is Some && visible_recency->Some_0 == i64::MAX ==> out == Disposition::Current,
        !erase && !masked && visible_recency is Some && visible_recency->Some_0 < i64::MAX ==>
            out == Disposition::RouteAt(visible_recency->Some_0),
))]
pub fn emission(
    erase: bool,
    position: u64,
    prune_through: Option<u64>,
    masked: bool,
    visible_recency: Option<i64>,
) -> Disposition {
    if erase {
        if let Some(bound) = prune_through {
            if position <= bound {
                return Disposition::MarkerBelow;
            }
        }
        return Disposition::Current;
    }
    if masked {
        return Disposition::Masked;
    }
    match visible_recency {
        None => Disposition::Invisible,
        Some(i64::MAX) => Disposition::Current,
        Some(recency) => Disposition::RouteAt(recency),
    }
}

/// Whether a historical run whose newest recency bound is `max_recency` has aged strictly past
/// `warm_window_micros` relative to `now`, making it eligible for cold Parquet graduation.
#[cfg(not(verus_keep_ghost))]
pub fn cold_eligible(max_recency: i64, now: i64, warm_window_micros: i64) -> bool {
    warm_window_micros >= 0
        && i128::from(max_recency) < i128::from(now) - i128::from(warm_window_micros)
}

/// Whether a [`Disposition`] routes to a historical run aged past `warm_window_micros` relative to `now`.
/// Current (`rc`), masked, invisible, and elided markers never graduate directly to cold Parquet.
#[cfg(not(verus_keep_ghost))]
pub fn disposition_is_cold_candidate(
    disposition: Disposition,
    now: i64,
    warm_window_micros: i64,
) -> bool {
    match disposition {
        Disposition::RouteAt(recency) => cold_eligible(recency, now, warm_window_micros),
        Disposition::Current
        | Disposition::MarkerBelow
        | Disposition::Masked
        | Disposition::Invisible => false,
    }
}

/// Whether a live historical (`r<date>`) warm Arrow IPC file at `level >= 1` whose conservative
/// recency bound is `max_recency` has aged strictly past `warm_window_micros` relative to `now`
/// and needs a cold-graduation rewrite into cold Parquet.
#[cfg(not(verus_keep_ghost))]
pub fn needs_cold_graduation(
    is_historical: bool,
    level: u32,
    max_recency: i64,
    now: i64,
    warm_window_micros: i64,
    is_warm_arrow: bool,
) -> bool {
    is_historical && level >= 1 && is_warm_arrow && cold_eligible(max_recency, now, warm_window_micros)
}

#[cfg(test)]
mod differential;

#[cfg(test)]
mod stream;
