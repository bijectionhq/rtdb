//! Admission and page evidence for the occupancy index.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A held page always witnesses its passed interval, including on the final page.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: place_census
pub(super) enum PageEnd<H, K> {
    MissingLast,
    Held(H, Option<K>),
    Continue(K),
    Complete,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: place_census = RTDB.Read.PlaceCensus.pageEnd
pub(super) open spec fn page_end_spec<H, K>(hold: Option<H>, more: bool, last: Option<K>) -> PageEnd<H, K> {
    if more {
        match last {
            None => PageEnd::MissingLast,
            Some(key) => match hold {
                Some(h) => PageEnd::Held(h, Some(key)),
                None => PageEnd::Continue(key),
            },
        }
    } else {
        match hold {
            Some(h) => PageEnd::Held(h, None),
            None => PageEnd::Complete,
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == page_end_spec(hold, more, last)))]
pub(super) fn page_end<H, K>(hold: Option<H>, more: bool, last: Option<K>) -> PageEnd<H, K> {
    let after = if more {
        match last {
            Some(key) => Some(key),
            None => return PageEnd::MissingLast,
        }
    } else {
        None
    };
    match (hold, after) {
        (Some(h), tail) => PageEnd::Held(h, tail),
        (None, Some(key)) => PageEnd::Continue(key),
        (None, None) => PageEnd::Complete,
    }
}

/// Both views must still identify the sealed generation, with unchanged visibility.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (occupancy && same_table && same_erasure && unrestricted
        && retained == Some(sealed) && current == Some(sealed)),
))]
pub(super) fn table_admitted(
    occupancy: bool, same_table: bool, same_erasure: bool, unrestricted: bool,
    retained: Option<u64>, current: Option<u64>, sealed: u64,
) -> bool {
    match (retained, current) {
        (Some(old_generation), Some(now)) => occupancy && same_table && same_erasure && unrestricted
            && old_generation == sealed && now == sealed,
        _ => false,
    }
}

/// A range is reusable only under its original enrollment, including both boundary cuts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_hold && floor <= since <= predecessor && table_ok),
))]
// lean-link: place_census = RTDB.Read.PlaceCensus.admissible
pub(super) fn range_admitted(same_hold: bool, floor: u64, since: u64, predecessor: u64, table_ok: bool) -> bool {
    same_hold && since >= floor && since <= predecessor && table_ok
}

/// The plain cursor binds both its timed cut and its retained inventory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_cut && same_context)))]
// lean-link: place_census = RTDB.Read.PlaceCensus.retained
pub(super) fn retained_resume(same_cut: bool, same_context: bool) -> bool {
    same_context && same_cut
}

/// The hold protects the first page at its lower bound and every page after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (lower <= current)))]
// lean-link: place_census = RTDB.Read.PlaceCensus.heldCut
pub(super) fn held_cut(lower: u64, current: u64) -> bool {
    current >= lower
}

/// The held cursor can advance within a database, but cannot go backwards.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_database && previous <= current && same_context),
))]
// lean-link: place_census = RTDB.Read.PlaceCensus.held
pub(super) fn held_resume(same_database: bool, previous: u64, current: u64, same_context: bool) -> bool {
    same_database && current >= previous && same_context
}

/// A new place conflicts at the publication predecessor, regardless of the count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if count == 0 { None } else { Some(predecessor) }),
))]
pub(super) fn conflict(count: u64, predecessor: u64) -> Option<u64> {
    if count > 0 { Some(predecessor) } else { None }
}
