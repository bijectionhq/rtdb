//! Which folded deadlines can nominate a row for the ordered expiry sweep.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::ShownEnd;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn ended_by(end: ShownEnd, at: i64) -> bool {
    match end {
        ShownEnd::At(time) => time <= at,
        ShownEnd::Never => false,
        ShownEnd::Unread => false,
    }
}

pub(super) open spec fn nominates(ends: Seq<ShownEnd>, at: i64) -> bool {
    (exists|j: int| 0 <= j < ends.len() && #[trigger] ends[j] == ShownEnd::Unread)
    || ((exists|j: int| 0 <= j < ends.len() && #[trigger] ends[j] == ShownEnd::At(at))
        && (forall|j: int| 0 <= j < ends.len() ==> ended_by(#[trigger] ends[j], at)))
}

pub(super) open spec fn eligible(at: i64, through: i64, past_cursor: bool) -> bool {
    past_cursor && at <= through
}

}

/// A readable row must end exactly at the nominated time.
/// Even a later or open-ended slice cannot settle an unreadable row outside the ordered sweep.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nominates(ends@, at)))]
pub(super) fn expires_together(ends: &[ShownEnd], at: i64) -> bool {
    let mut found = false;
    let mut blocked = false;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= ends@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] ends@[j] != ShownEnd::Unread,
            found ==> (exists|j: int| 0 <= j < ends@.len() && #[trigger] ends@[j] == ShownEnd::At(at)),
            !found ==> (forall|j: int| 0 <= j < i ==> #[trigger] ends@[j] != ShownEnd::At(at)),
            blocked ==> (exists|j: int| 0 <= j < ends@.len() && !ended_by(#[trigger] ends@[j], at)),
            !blocked ==> (forall|j: int| 0 <= j < i ==> ended_by(#[trigger] ends@[j], at)),
        decreases ends@.len() - i,
    ))]
    while i < ends.len() {
        match ends[i] {
            ShownEnd::Unread => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(ends@[i as int] == ShownEnd::Unread); }
                return true;
            }
            ShownEnd::Never => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!ended_by(ends@[i as int], at)); }
                blocked = true;
            }
            ShownEnd::At(time) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(ends@[i as int] == ShownEnd::At(time)); }
                if time == at { found = true; }
                if time > at { blocked = true; }
            }
        }
        i += 1;
    }
    found && !blocked
}

/// The clock bound is inclusive, but the previously visited deadline is excluded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> eligible(at, through, past_cursor)))]
pub(super) fn in_window(at: i64, through: i64, past_cursor: bool) -> bool {
    at <= through && past_cursor
}
