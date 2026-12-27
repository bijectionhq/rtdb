//! What an analytical page may ask for, and what its reply says of the cut and of custody.
//!
//! `verification/verus/w38_c09_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the custody read saw of the rows on a page.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Seen {
    /// The version that it saw.
    Base(u64),
    /// It saw none up to this position.
    NoneThrough(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes that a page may hold. A page that asks for nothing gets the whole ceiling, and none may be empty.
pub(super) open spec fn page_limit(asked: Option<u64>, ceiling: usize) -> Option<usize> {
    match asked {
        Some(bytes) => if 0 < bytes && bytes <= ceiling { Some(bytes as usize) } else { None },
        None => if 0 < ceiling { Some(ceiling) } else { None },
    }
}

pub(super) open spec fn seen(custody: Option<u64>, at: u64) -> Seen {
    match custody {
        Some(version) => Seen::Base(version),
        None => Seen::NoneThrough(at),
    }
}

/// Position 0 is before the first commit, so it has no time.
pub(super) open spec fn time_of(at: u64, micros: i64) -> Option<i64> {
    if at == 0 { None } else { Some(micros) }
}

}

/// Whether a request may be decoded at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> framed <= ceiling))]
pub(super) fn fits(framed: usize, ceiling: usize) -> bool {
    framed <= ceiling
}

/// The memory of a page, or None when the request asks for no bytes or for more than the ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == page_limit(asked, ceiling),
    out matches Some(limit) ==> 0 < limit && limit <= ceiling,
))]
pub(super) fn page_budget(asked: Option<u64>, ceiling: usize) -> Option<usize> {
    match asked {
        Some(bytes) => if bytes > 0 && bytes <= ceiling as u64 { Some(bytes as usize) } else { None },
        None => if ceiling > 0 { Some(ceiling) } else { None },
    }
}

/// Whether a request is the envelope that the analytical client writes. `same` compares every field of the request, and
/// the query may continue neither a staging nor a section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same && !staged && !continued)))]
pub(super) fn is_plain(same: bool, staged: bool, continued: bool) -> bool {
    same && !staged && !continued
}

/// Whether an answer read at `position` is of the page that was asked for at `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && position == at && same_table)))]
pub(super) fn is_of_page(same_database: bool, position: u64, at: u64, same_table: bool) -> bool {
    same_database && position == at && same_table
}

/// What the reply says of custody. That nothing was seen is said too, up to the cut of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seen(custody, at)))]
pub(super) fn observed(custody: Option<u64>, at: u64) -> Seen {
    match custody {
        Some(version) => Seen::Base(version),
        None => Seen::NoneThrough(at),
    }
}

/// The time that the reply gives its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == time_of(at, micros)))]
pub(super) fn cut_time(at: u64, micros: i64) -> Option<i64> {
    if at > 0 { Some(micros) } else { None }
}
