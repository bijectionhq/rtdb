//! When Control may say that a pool holds no database, and how long a page of its databases is.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_PAGE: u32 = 1000;

/// Whether the index of the pool was read from its start to its end and named no database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (from_start && listed == 0 && !more),
))]
pub(crate) fn none_listed(from_start: bool, listed: usize, more: bool) -> bool {
    from_start && listed == 0 && !more
}

/// An empty listing alone does not free a pool: a timer of a database can still need it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (none_listed && !still_needed),
        still_needed ==> !out,
))]
pub(crate) fn holds_nothing(none_listed: bool, still_needed: bool) -> bool {
    none_listed && !still_needed
}

/// A limit of zero asks for the longest page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        1 <= out <= 1000,
        1 <= limit <= 1000 ==> out as int == limit as int,
        (limit == 0 || limit > 1000) ==> out == 1000,
))]
pub(crate) fn page_size(limit: u32) -> usize {
    if limit == 0 || limit > MAX_PAGE { MAX_PAGE as usize } else { limit as usize }
}
