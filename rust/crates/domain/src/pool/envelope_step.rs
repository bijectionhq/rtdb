//! When a pool hint or a pool envelope replaces the one held, and which figures
//! of an envelope a placement may use.
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn birth_generation_spec() -> u64 {
    0
}

pub(super) open spec fn corrects_spec(held: u64, answered: u64, names_pool: bool) -> bool {
    answered > held && names_pool
}

pub(super) open spec fn node_limit_usable_spec(max_nodes: Option<u32>) -> bool {
    match max_nodes {
        Some(max) => max > 0,
        None => true,
    }
}

pub(super) open spec fn envelope_usable_spec(names_pool: bool, finite_share: bool, max_nodes: Option<u32>) -> bool {
    names_pool && finite_share && node_limit_usable_spec(max_nodes)
}

pub(super) open spec fn summary_usable_spec(now_millis: i64, refresh_by_millis: i64, finite_share: bool) -> bool {
    now_millis < refresh_by_millis && finite_share
}

pub(super) open spec fn growth_spec(max_nodes: Option<u32>, live_nodes: u32) -> Option<u32> {
    match max_nodes {
        Some(max) => Some(if live_nodes < max { (max - live_nodes) as u32 } else { 0 }),
        None => None,
    }
}

pub(super) open spec fn replaces_spec(same_pool: bool, version: u64, prior: u64) -> bool {
    same_pool && version > prior
}

} // verus!

/// The route generation of a birth receipt, which precedes every move.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == birth_generation_spec(),
))]
pub(super) fn birth_generation() -> u64 {
    0
}

/// An answer corrects a hint when it names a pool and is newer. A late answer
/// never undoes a later move, and every move corrects the hint of a birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == corrects_spec(held, answered, names_pool),
    answered <= held ==> !out,
    held == birth_generation_spec() && answered > 0 && names_pool ==> out,
))]
pub(super) fn corrects(held: u64, answered: u64, names_pool: bool) -> bool {
    answered > held && names_pool
}

/// A pool either bounds no nodes or scales to at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == node_limit_usable_spec(max_nodes),
    max_nodes == Some(0u32) ==> !out,
))]
pub(super) fn node_limit_usable(max_nodes: Option<u32>) -> bool {
    match max_nodes {
        Some(max) => max > 0,
        None => true,
    }
}

/// Whether an envelope names a pool and states figures that a decision can use.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == envelope_usable_spec(names_pool, finite_share, max_nodes),
    !names_pool ==> !out,
    !finite_share ==> !out,
))]
pub(super) fn envelope_usable(names_pool: bool, finite_share: bool, max_nodes: Option<u32>) -> bool {
    names_pool && finite_share && node_limit_usable(max_nodes)
}

/// A summary counts until its refresh is due, so no pool is chosen on an old figure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == summary_usable_spec(now_millis, refresh_by_millis, finite_share),
    now_millis >= refresh_by_millis ==> !out,
))]
pub(super) fn summary_usable(now_millis: i64, refresh_by_millis: i64, finite_share: bool) -> bool {
    now_millis < refresh_by_millis && finite_share
}

/// The nodes that a pool may still grow by. `None` when nothing bounds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == growth_spec(max_nodes, live_nodes),
    out is None <==> max_nodes is None,
))]
#[allow(clippy::implicit_saturating_sub, reason = "Verus reads the two cases.")]
pub(super) fn growth(max_nodes: Option<u32>, live_nodes: u32) -> Option<u32> {
    match max_nodes {
        Some(max) => Some(if live_nodes < max { max - live_nodes } else { 0 }),
        None => None,
    }
}

/// An envelope replaces an older one of the same pool, never the reverse.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == replaces_spec(same_pool, version, prior),
    !same_pool ==> !out,
    version <= prior ==> !out,
))]
pub(super) fn replaces(same_pool: bool, version: u64, prior: u64) -> bool {
    same_pool && version > prior
}
