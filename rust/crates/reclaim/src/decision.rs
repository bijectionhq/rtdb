#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (born && !reachable && !closed),
))]
pub(crate) fn grantable(born: bool, reachable: bool, closed: bool) -> bool {
    born && !reachable && !closed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current == Some(requested)),
))]
pub(crate) fn installed(current: Option<u64>, requested: u64) -> bool {
    match current {
        Some(epoch) => epoch == requested,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match current {
        Some(epoch) => epoch <= requested,
        None => true,
    }),
))]
pub(crate) fn may_install(current: Option<u64>, requested: u64) -> bool {
    match current {
        Some(epoch) => epoch <= requested,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first <= last && born <= last &&
        (match retired { Some(end) => first < end, None => true, })),
))]
pub(crate) fn interval_live(born: u64, retired: Option<u64>, first: u64, last: u64) -> bool {
    first <= last
        && born <= last
        && match retired {
            Some(end) => first < end,
            None => true,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        if first < covered_first { Some((covered_first - 1) as u128) } else { None },
        if covered_last < last { Some((covered_last + 1) as u128) } else { None },
    ),
))]
pub(crate) fn uncovered_beside(
    first: u128,
    last: u128,
    covered_first: u128,
    covered_last: u128,
) -> (Option<u128>, Option<u128>) {
    let gap_last = if first < covered_first {
        Some(covered_first - 1)
    } else {
        None
    };
    let next = if covered_last < last {
        Some(covered_last + 1)
    } else {
        None
    };
    (gap_last, next)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((published <= cut || published_exact)
        && (match pending { Some(first) => first <= cut || pending_exact, None => true, })),
))]
pub(crate) fn admit(
    cut: u64,
    published: u64,
    published_exact: bool,
    pending: Option<u64>,
    pending_exact: bool,
) -> bool {
    (published <= cut || published_exact)
        && match pending {
            Some(first) => first <= cut || pending_exact,
            None => true,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live && covers),
))]
pub(crate) fn classify_fault(live: bool, covers: bool) -> bool {
    live && covers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if old <= rotation { rotation } else { old }),
))]
pub(crate) fn clip_first(old: u64, rotation: u64) -> u64 {
    if old <= rotation { rotation } else { old }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn history_hold_due(deadline: int, history_time: int) -> bool {
    deadline <= history_time
}

pub(crate) open spec fn history_floor_refuses(
    cut: u64, floor: u64, cap: Option<int>, floor_time: int,
) -> bool {
    cut < floor || (match cap {
        Some(time) => time < floor_time,
        None => false,
    })
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == history_hold_due(deadline as int, history_time as int),
))]
pub(crate) fn feed_hold_due(deadline: i64, history_time: i64) -> bool {
    deadline <= history_time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == history_floor_refuses(cut, floor, (match cap {
        Some(time) => Some(time as int),
        None => None,
    }), floor_time as int),
))]
pub(crate) fn below_history_floor(cut: u64, floor: u64, cap: Option<i64>, floor_time: i64) -> bool {
    cut < floor
        || match cap {
            Some(time) => time < floor_time,
            None => false,
        }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match first_required {
        None => Some(resolved),
        Some(first) => if first == 0 { None }
            else if first <= resolved { Some((first - 1) as u128) }
            else { Some(resolved) },
    }),
))]
pub(crate) fn source_trim_bound(resolved: u128, first_required: Option<u128>) -> Option<u128> {
    match first_required {
        None => Some(resolved),
        Some(0) => None,
        Some(first) if first <= resolved => Some(first - 1),
        Some(_) => Some(resolved),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match suffix {
        Some(first) => through < first && first - through == 1,
        None => false,
    }),
))]
pub(crate) fn recovery_suffix(through: u64, suffix: Option<u64>) -> bool {
    match suffix {
        Some(first) => through < first && first - through == 1,
        None => false,
    }
}
