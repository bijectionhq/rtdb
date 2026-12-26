//! Gauge names and scrape budget of the erases that wait to be retired.
//! `monitoring/rtdb-alerts.yml` names the age series.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn count_series() -> Seq<char> { "rtdb_erase_retirement_pending"@ }

pub open spec fn age_series() -> Seq<char> { "rtdb_erase_retirement_pending_oldest_age_seconds"@ }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == count_series()))]
pub(super) const fn pending_name() -> &'static str {
    "rtdb_erase_retirement_pending"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == age_series()))]
pub(super) const fn oldest_age_name() -> &'static str {
    "rtdb_erase_retirement_pending_oldest_age_seconds"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1024))]
pub(super) const fn scrape_bytes() -> usize {
    1024
}
