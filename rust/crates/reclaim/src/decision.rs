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
