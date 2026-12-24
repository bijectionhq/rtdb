//! How the mark of one fence moves.
//!
//! A raise, a seal and the join of two registers all go through these steps, so a fence never falls and a sealed one stays
//! sealed. The Verus area is `fence_mark`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Held {
    At(u64),
    /// Above every value.
    Sealed,
}

/// Where a fence is, and the position of the last change that it took.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Mark {
    pub held: Held,
    pub raised_at: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn height(held: Held) -> int {
    match held {
        Held::At(value) => value as int,
        Held::Sealed => u64::MAX + 1,
    }
}

pub open spec fn later(one: u64, other: u64) -> u64 { if one < other { other } else { one } }

pub open spec fn join(one: Mark, other: Mark) -> Mark {
    Mark {
        held: if height(one.held) < height(other.held) { other.held } else { one.held },
        raised_at: later(one.raised_at, other.raised_at),
    }
}

/// The receipt of a seal at `at` over a lineage that was sealed at `old`.
pub open spec fn sealed(old: Option<u64>, at: u64, join: bool) -> u64 {
    match old {
        None => at,
        Some(old) => if join { later(old, at) } else { old },
    }
}

/// The mark after a raise to `held` at `at`. One that is as high already keeps its receipt.
pub open spec fn raise(current: Option<Mark>, held: Held, at: u64) -> Option<Mark> {
    match current {
        None => Some(Mark { held, raised_at: at }),
        Some(mark) => if height(held) <= height(mark.held) { None } else { Some(join(mark, Mark { held, raised_at: at })) },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (height(one) < height(other))))]
fn below(one: Held, other: Held) -> bool {
    match (one, other) {
        (Held::At(one), Held::At(other)) => one < other,
        (Held::At(_), Held::Sealed) => true,
        (Held::Sealed, _) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(one, other)))]
fn latest(one: u64, other: u64) -> u64 { if one < other { other } else { one } }

/// The receipt of a raise to `held` at `at`, or none where the fence is as high already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match raise(current, held, at) {
    None => out is None,
    Some(mark) => mark.held == held && out == Some(mark.raised_at),
}))]
pub fn raised(current: Option<Mark>, held: Held, at: u64) -> Option<u64> {
    match current {
        None => Some(at),
        Some(mark) => if below(mark.held, held) { Some(latest(mark.raised_at, at)) } else { None },
    }
}

/// Whether the join of two marks takes the height of `other`, and its receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    join(one, other) == (Mark { held: if out.0 { other.held } else { one.held }, raised_at: out.1 }),
))]
pub fn joined(one: Mark, other: Mark) -> (bool, u64) {
    (below(one.held, other.held), latest(one.raised_at, other.raised_at))
}

/// The receipt of a seal at `at` over a lineage that was sealed at `old`. A new seal keeps the old receipt, and the join of two
/// registers takes the later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sealed(old, at, join)))]
pub fn sealed_at(old: Option<u64>, at: u64, join: bool) -> u64 {
    match old {
        None => at,
        Some(old) => if join { latest(old, at) } else { old },
    }
}
