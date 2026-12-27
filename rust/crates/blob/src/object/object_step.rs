//! Provider page limits and child names.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Seen {
    Duplicate,
    Child,
    Unreadable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires requested > 0, maximum > 0,
    ensures
        out == (requested <= maximum),
))]
pub(crate) fn requested_page_fits(requested: usize, maximum: usize) -> bool {
    requested <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit > 0,
    ensures
        out == (index >= limit),
))]
pub(crate) fn beyond_page(index: usize, limit: usize) -> bool {
    index >= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Duplicate) == twice,
        (out is Child) == (!twice && named),
        (out is Unreadable) == (!twice && !named),
))]
pub(crate) fn entry_kind(twice: bool, named: bool) -> Seen {
    if twice { Seen::Duplicate } else if named { Seen::Child } else { Seen::Unreadable }
}
