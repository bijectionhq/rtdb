//! Where the walk over the restore chain of a database goes on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How one page of the restore chain ends. `More` names the marker that the next page starts from.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PageEnd {
    More(u64),
    Birth,
    Floor,
}

/// The marker to read on from. The birth and the floor both end the chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    end matches PageEnd::More(marker) ==> out == Some(marker),
    !(end is More) ==> out is None,
))]
pub(crate) fn following(end: PageEnd) -> Option<u64> {
    match end {
        PageEnd::More(marker) => Some(marker),
        PageEnd::Birth | PageEnd::Floor => None,
    }
}
