//! Which members a take of the census accepts, and what one page of it and one disposal answer.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn follows(previous: Option<u128>, next: u128) -> bool {
    match previous { Some(last) => last < next, None => true }
}
}

/// How many members one page looks for: what was asked, from one to `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    limit < 1 || most < 1 ==> out == 1,
    1 <= limit && 1 <= most ==> out as int == if limit > most { most as int } else { limit as int },
))]
pub(super) fn page_limit(limit: usize, most: usize) -> usize {
    if limit < 1 || most < 1 { 1 } else if limit > most { most } else { limit }
}

/// Whether a take writes a member: it stands in order, and nobody began its disposal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (follows(previous, next) && pending),
))]
pub(super) fn joins_take(previous: Option<u128>, next: u128, pending: bool) -> bool {
    let ordered = match previous {
        Some(last) => last < next,
        None => true,
    };
    ordered && pending
}

/// The members of a take after one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if count == u64::MAX { count as int } else { count + 1 },
))]
pub(super) fn one_more(count: u64) -> u64 {
    if count == u64::MAX { count } else { count + 1 }
}

/// Whether a caller names the epoch at which the member is frozen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> named == Some(frozen),
))]
pub(super) fn names_epoch(named: Option<u64>, frozen: u64) -> bool {
    match named {
        Some(epoch) => epoch == frozen,
        None => false,
    }
}

/// When the Drop of a frozen member was issued: the first order keeps its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held { Some(first) => first, None => now },
))]
pub(super) fn issued_at(held: Option<i64>, now: i64) -> i64 {
    match held {
        Some(first) => first,
        None => now,
    }
}

/// Whether the register of a member holds that member.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> listed == held,
))]
pub(super) fn is_listed_member(listed: u128, held: u128) -> bool {
    listed == held
}
