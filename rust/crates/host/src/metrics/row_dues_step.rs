//! Gauge names, scrape budget and the order of confirmed late ages.
//! `monitoring/rtdb-alerts.yml` consumes the two age series and the `waits` label.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn age(waits: bool, oldest: i64, waiting: i64) -> i64 {
    if waits { waiting } else { oldest }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rtdb_due_shards_idle_seconds"@,
))]
pub(crate) const fn idle_name() -> &'static str {
    "rtdb_due_shards_idle_seconds"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rtdb_row_due_late_oldest_age_seconds"@,
))]
pub(crate) const fn late_name() -> &'static str {
    "rtdb_row_due_late_oldest_age_seconds"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "rtdb_due_longest_step_seconds"@,
))]
pub(crate) const fn longest_name() -> &'static str {
    "rtdb_due_longest_step_seconds"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "waits"@,
))]
pub(crate) const fn waits_key() -> &'static str {
    "waits"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "kind"@,
))]
pub(crate) const fn kind_key() -> &'static str {
    "kind"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if waits { "true"@ } else { "false"@ },
))]
pub(crate) fn waits_label(waits: bool) -> &'static str {
    if waits { "true" } else { "false" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 8192,
))]
pub(crate) const fn scrape_bytes() -> usize {
    8192
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1000,
))]
pub(crate) const fn millis_per_second() -> u32 {
    1_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == age(waits, oldest, waiting),
))]
pub(crate) fn age_millis(waits: bool, oldest: i64, waiting: i64) -> i64 {
    if waits { waiting } else { oldest }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == (false, oldest), out@[1] == (true, waiting),
))]
pub(crate) fn late_samples(oldest: i64, waiting: i64) -> [(bool, i64); 2] {
    [(false, age_millis(false, oldest, waiting)), (true, age_millis(true, oldest, waiting))]
}
