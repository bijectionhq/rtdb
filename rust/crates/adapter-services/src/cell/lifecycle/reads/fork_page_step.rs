//! What one page of the forks of a database tells, and where the next page begins.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the walk stands once it judged every fork that one read of the desk listed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PageEnd {
    /// No fork follows.
    Last,
    /// Others follow the last fork that this page names.
    Cursor,
    /// Others follow, and the page names none that the next one could begin after.
    Unnamed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn total(named_over: u64, trailing: u64) -> int {
    if named_over + trailing <= u64::MAX { named_over + trailing } else { u64::MAX as int }
}

} // verus!

/// Whether the page takes a newer answer about forks that can still begin. An open list is never told as a closed one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (told ==> open)))]
pub(crate) fn takes_more(told: bool, open: bool) -> bool {
    !told || open
}

/// The forks withheld before the last one named, once another one is named after `trailing` more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == total(named_over, trailing)))]
pub(crate) fn passed_over(named_over: u64, trailing: u64) -> u64 {
    if trailing <= u64::MAX - named_over { named_over + trailing } else { u64::MAX }
}

/// Keep the hidden suffix separate until a visible child supplies a new cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    named ==> out.0 == total(named_over, trailing) && out.1 == 0,
    !named ==> out.0 == named_over && out.1 == total(trailing, 1),
))]
pub(super) fn count_fork(named_over: u64, trailing: u64, named: bool) -> (u64, u64) {
    if named {
        (passed_over(named_over, trailing), 0)
    } else {
        (named_over, passed_over(trailing, 1))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Last <==> !follows,
        out is Cursor <==> follows && names,
        out is Unnamed <==> follows && !names,
))]
pub(crate) fn page_end(follows: bool, names: bool) -> PageEnd {
    if !follows {
        PageEnd::Last
    } else if names {
        PageEnd::Cursor
    } else {
        PageEnd::Unnamed
    }
}

/// How many forks a page says that it withholds, or none while the page goes on. The next page begins after the last fork
/// named and counts the `trailing` ones itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match end {
        PageEnd::Last => Some(total(named_over, trailing) as u64),
        PageEnd::Cursor => Some(named_over),
        PageEnd::Unnamed => None::<u64>,
    },
))]
pub(crate) fn withheld(end: PageEnd, named_over: u64, trailing: u64) -> Option<u64> {
    match end {
        PageEnd::Last => Some(passed_over(named_over, trailing)),
        PageEnd::Cursor => Some(named_over),
        PageEnd::Unnamed => None,
    }
}

/// Only a name already disclosed to this caller can be returned as the continuation.
/// A page without such a name keeps walking if the desk has another batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> follows && last is None,
    !follows ==> out == Some((total(named_over, trailing) as u64, None)),
    follows && last is Some ==> out == Some((named_over, last)),
))]
pub(super) fn finish_page<T>(
    follows: bool, last: Option<T>, named_over: u64, trailing: u64,
) -> Option<(u64, Option<T>)> {
    let end = page_end(follows, last.is_some());
    match withheld(end, named_over, trailing) {
        None => None,
        Some(count) => Some((count, if follows { last } else { None })),
    }
}
