//! Admission and birth catalog probes for walks over the readers of a file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A re-read consumes no new slot, even at the family limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!known && members >= limit),
))]
pub fn may_read(known: bool, members: usize, limit: usize) -> bool {
    known || members < limit
}

/// No probe means follow unconditionally. Only a new relative with a named catalog can be ruled out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        known ==> out is None,
        !known ==> out == root,
        out is None <==> (known || root is None),
))]
pub fn sharing_probe<T>(known: bool, root: Option<T>) -> Option<T> {
    if known { None } else { root }
}

/// Newly discovered members take precedence over the pending round.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unread is Some ==> out == unread && final(due)@ == old(due)@,
        unread is None && old(due)@.len() == 0 ==> out is None && final(due)@.len() == 0,
        unread is None && old(due)@.len() > 0 ==> out == Some(old(due)@.last()) && final(due)@ == old(due)@.drop_last(),
))]
pub fn next_member<T>(unread: Option<T>, due: &mut Vec<T>) -> Option<T> {
    match unread {
        Some(member) => Some(member),
        None => due.pop(),
    }
}

pub enum ReadKind { OpenBirths, Catalog }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is OpenBirths <==> inside, out is Catalog <==> !inside,
))]
pub fn member_read(inside: bool) -> ReadKind {
    if inside { ReadKind::OpenBirths } else { ReadKind::Catalog }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> shared, shared ==> out == Some(relative),
))]
pub fn followed<T>(relative: T, shared: bool) -> Option<T> {
    if shared { Some(relative) } else { None }
}
