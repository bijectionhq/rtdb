//! A retired source observation is at one exact Original physical version.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_incarnation && written > 0),
))]
pub(crate) fn retirement_presenter_cut_matches(same_incarnation: bool, written: u64) -> bool {
    same_incarnation && written > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_original && 0 < closed && closed <= observed && observed == retired),
))]
pub(super) fn retired_cut_covers(same_original: bool, closed: u64, observed: u64, retired: u64) -> bool {
    same_original && 0 < closed && closed <= observed && observed == retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_presenter && distinct_predecessor && 0 < closed && closed <= observed && retired > 0),
))]
pub(super) fn successor_close_covers(
    same_presenter: bool, distinct_predecessor: bool, closed: u64, observed: u64, retired: u64,
) -> bool {
    same_presenter && distinct_predecessor && 0 < closed && closed <= observed && retired > 0
}
