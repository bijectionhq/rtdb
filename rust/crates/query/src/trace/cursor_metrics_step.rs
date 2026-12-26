//! What a cursor counts of its pulls, and the names and numbers that its span tells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The pulls that answered, and the rows that they answered.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Pulls {
    pub(crate) rows: u64,
    pub(crate) pulls: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A sum that stays at the greatest count once it reaches it.
pub(crate) open spec fn capped(sum: int) -> int {
    if sum <= u64::MAX { sum } else { u64::MAX as int }
}

/// The counts after one more pull. A pull without an answer counts for nothing.
pub(crate) open spec fn after_pull(held: Pulls, rows: Option<usize>) -> Pulls {
    match rows {
        Some(rows) => Pulls { rows: capped(held.rows + rows) as u64, pulls: capped(held.pulls + 1) as u64 },
        None => held,
    }
}

/// The time of the first pull that answered.
pub(crate) open spec fn first_of<T>(held: Option<T>, elapsed: T, answered: bool) -> Option<T> {
    if held is None && answered { Some(elapsed) } else { held }
}

}

/// `sum` and `more`, or the greatest count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(sum + more)))]
pub(crate) fn added(sum: u64, more: u64) -> u64 {
    if more <= u64::MAX - sum { sum + more } else { u64::MAX }
}

/// The counts once a pull is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_pull(held, rows)))]
pub(crate) fn counted(held: Pulls, rows: Option<usize>) -> Pulls {
    match rows {
        Some(rows) => Pulls { rows: added(held.rows, rows as u64), pulls: added(held.pulls, 1) },
        None => held,
    }
}

/// The counts of a cursor that nobody pulled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows == 0, out.pulls == 0))]
pub(crate) fn unpulled() -> Pulls {
    Pulls { rows: 0, pulls: 0 }
}

/// The time to keep for the first pull. A later one never replaces it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_of(held, elapsed, answered)))]
pub(crate) fn first_pull<T>(held: Option<T>, elapsed: T, answered: bool) -> Option<T> {
    match held {
        Some(first) => Some(first),
        None => if answered { Some(elapsed) } else { None },
    }
}

/// The milliseconds that a span tells of a duration.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(ms as int)))]
pub(crate) fn told_millis(ms: u128) -> u64 {
    if ms <= u64::MAX as u128 { ms as u64 } else { u64::MAX }
}

/// The attribute with the time to the first answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if pages { "cursor.time_to_first_page_ms"@ } else { "cursor.time_to_first_pull_ms"@ },
))]
pub(crate) fn first_name(pages: bool) -> &'static str {
    if pages { "cursor.time_to_first_page_ms" } else { "cursor.time_to_first_pull_ms" }
}

/// The attribute with the number of answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if pages { "cursor.page_count"@ } else { "cursor.pull_count"@ },
))]
pub(crate) fn count_name(pages: bool) -> &'static str {
    if pages { "cursor.page_count" } else { "cursor.pull_count" }
}
