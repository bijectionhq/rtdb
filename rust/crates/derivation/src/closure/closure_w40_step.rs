//! When a page of closures stands, how a visit goes on, and when a prefix is proved unchanged.
//!
//! `verification/verus/w40_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a page lies to the prefix that was visited before it.
#[derive(Clone, Copy)]
pub(super) struct Follows {
    /// Both count the lineage, or neither does.
    pub(super) same_kind: bool,
    /// The page has a unit, and its first one lies past the prefix.
    pub(super) past: bool,
}

#[derive(Clone, Copy)]
pub(super) enum PageEnd {
    Next,
    Revisit,
    Complete,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only the last page may be short of `limit` units.
pub(super) open spec fn filled(units: usize, limit: usize, terminal: bool) -> bool {
    units <= limit && (terminal || units == limit)
}

pub(super) open spec fn follows(prefix: Option<Follows>) -> bool {
    match prefix { Some(prefix) => prefix.same_kind && prefix.past, None => true }
}

pub(super) open spec fn revisited(prefix: Option<bool>, unchanged: bool) -> bool {
    match prefix { Some(revisit) => revisit || !unchanged, None => false }
}

pub(super) open spec fn ended(terminal: bool, revisit: bool) -> PageEnd {
    if !terminal { PageEnd::Next } else if revisit { PageEnd::Revisit } else { PageEnd::Complete }
}

/// The insertions between two counts, where the kept suffix holds all of them and there is one.
pub(super) open spec fn between(now: u64, then: u64, kept: usize) -> Option<u64> {
    if then < now && now - then <= kept { Some((now - then) as u64) } else { None }
}

}

/// Whether the oldest insertion leaves a suffix of `held` before the next one comes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == limit))]
pub(super) fn evicts(held: usize, limit: usize) -> bool {
    held == limit
}

/// Whether a page stands: it is as full as it has to be, goes on where the prefix ended, and closes only its own units.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (follows(prefix) && filled(units, limit, terminal) && within)))]
pub(super) fn page_stands(prefix: Option<Follows>, units: usize, limit: usize, terminal: bool, within: bool) -> bool {
    let follows_on = match prefix {
        Some(prefix) => prefix.same_kind && prefix.past,
        None => true,
    };
    follows_on && units <= limit && (terminal || units == limit) && within
}

/// Whether the visit owes another pass. `prefix` says whether it did before this page, and is `None` on the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == revisited(prefix, unchanged)))]
pub(super) fn revisits(prefix: Option<bool>, unchanged: bool) -> bool {
    match prefix {
        Some(revisit) => revisit || !unchanged,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ended(terminal, revisit)))]
pub(super) fn page_end(terminal: bool, revisit: bool) -> PageEnd {
    if !terminal {
        PageEnd::Next
    } else if revisit {
        PageEnd::Revisit
    } else {
        PageEnd::Complete
    }
}

/// The ordinal of the page that a visit asks for. A cursor names the page after its prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match prefix { Some(ordinal) => ordinal, None => 0u64 }))]
pub(super) fn expected_ordinal(prefix: Option<u64>) -> u64 {
    match prefix {
        Some(ordinal) => ordinal,
        None => 0,
    }
}

/// The ordinal after `ordinal`, or none where no number is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> ordinal == u64::MAX,
    out matches Some(next) ==> next == ordinal + 1,
))]
pub(super) fn next_ordinal(ordinal: u64) -> Option<u64> {
    if ordinal == u64::MAX { None } else { Some(ordinal + 1) }
}

/// How many insertions lead back from the count `now` to the count `then`, if a suffix of `kept` insertions can hold them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == between(now, then, kept), out matches Some(left) ==> 0 < left <= kept))]
pub(super) fn owed(now: u64, then: u64, kept: usize) -> Option<u64> {
    if then >= now { return None; }
    let left = now - then;
    if left <= kept as u64 { Some(left) } else { None }
}

/// The count of an issuer before one of its insertions. None where the insertion is one that the visit had to see, or the
/// issuer had no insertion left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> selected || held == 0,
    out matches Some(before) ==> before + 1 == held,
))]
pub(super) fn undone(selected: bool, held: u64) -> Option<u64> {
    if selected || held == 0 { None } else { Some(held - 1) }
}
