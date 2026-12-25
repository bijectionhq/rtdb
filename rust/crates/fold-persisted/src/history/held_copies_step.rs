//! The states of one preparation of held copies.
//!
//! An erase whose copies one record does not carry writes them ahead of it, in records of their own. The record that
//! closes the units is the only one that makes them final. Until then a new writer removes them, and no reader is shown one.
//!
//! The Verus area `held_copies` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a preparation stands.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeldCopies {
    /// `copies` of it stand, and the closing record may still come.
    Writing { copies: u64 },
    /// It will never close, and `parts` records of its removal are written.
    Removing { parts: u64 },
    /// The closing record names its `copies`.
    Finished { copies: u64 },
    /// Every copy of it is gone.
    Removed,
}

/// What one record does to a preparation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeldCopiesStep {
    /// Writes `copies` more.
    Written { copies: u64 },
    /// Closes the units and names all `copies`.
    Finished { copies: u64 },
    /// Takes some copies away as the part `part` of the removal. `more` are left.
    Removed { part: u64, more: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

impl HeldCopies {
    pub open spec fn stands_open(self) -> bool { self is Writing || self is Removing }
}

/// The one state a step leads to, or none where the record is false.
pub open spec fn stepped(from: Option<HeldCopies>, step: HeldCopiesStep) -> Option<HeldCopies> {
    match (from, step) {
        (None, HeldCopiesStep::Written { copies }) => Some(HeldCopies::Writing { copies }),
        (Some(HeldCopies::Writing { copies: before }), HeldCopiesStep::Written { copies }) =>
            if before + copies <= u64::MAX { Some(HeldCopies::Writing { copies: (before + copies) as u64 }) } else { None },
        (Some(HeldCopies::Writing { copies: before }), HeldCopiesStep::Finished { copies }) =>
            if before == copies { Some(HeldCopies::Finished { copies }) } else { None },
        (Some(HeldCopies::Writing { .. }), HeldCopiesStep::Removed { part, more }) => removal(0, part, more),
        (Some(HeldCopies::Removing { parts }), HeldCopiesStep::Removed { part, more }) => removal(parts, part, more),
        _ => None,
    }
}

pub open spec fn removal(parts: u64, part: u64, more: bool) -> Option<HeldCopies> {
    if part != parts || part == u64::MAX { None }
    else if more { Some(HeldCopies::Removing { parts: (part + 1) as u64 }) }
    else { Some(HeldCopies::Removed) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeldCopies {
    /// Whether a new writer has to remove it, and a reader is not shown it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.stands_open()))]
    pub fn is_open(self) -> bool {
        match self {
            HeldCopies::Writing { .. } | HeldCopies::Removing { .. } => true,
            HeldCopies::Finished { .. } | HeldCopies::Removed => false,
        }
    }

    /// The part of the removal that comes next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self matches HeldCopies::Removing { parts } ==> out == parts,
        !(self is Removing) ==> out == 0,
    ))]
    pub fn next_removal(self) -> u64 {
        match self {
            HeldCopies::Removing { parts } => parts,
            _ => 0,
        }
    }
}

/// The state after `step`, or none where the record that makes it is false.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stepped(from, change)))]
pub fn step(from: Option<HeldCopies>, change: HeldCopiesStep) -> Option<HeldCopies> {
    match (from, change) {
        (None, HeldCopiesStep::Written { copies }) => Some(HeldCopies::Writing { copies }),
        (Some(HeldCopies::Writing { copies: before }), HeldCopiesStep::Written { copies }) =>
            if copies <= u64::MAX - before { Some(HeldCopies::Writing { copies: before + copies }) } else { None },
        (Some(HeldCopies::Writing { copies: before }), HeldCopiesStep::Finished { copies }) =>
            if before == copies { Some(HeldCopies::Finished { copies }) } else { None },
        (Some(HeldCopies::Writing { .. }), HeldCopiesStep::Removed { part, more }) => remove(0, part, more),
        (Some(HeldCopies::Removing { parts }), HeldCopiesStep::Removed { part, more }) => remove(parts, part, more),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == removal(parts, part, more)))]
fn remove(parts: u64, part: u64, more: bool) -> Option<HeldCopies> {
    if part != parts || part == u64::MAX { None }
    else if more { Some(HeldCopies::Removing { parts: part + 1 }) }
    else { Some(HeldCopies::Removed) }
}

/// The state that a history holds which ends between the first record of a preparation and the head. `closed` says that
/// the record that ended it is in that history too. Without it the preparation never closes there, whatever came later
/// in the history it was cut from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if closed { state } else { HeldCopies::Removing { parts: 0 } },
))]
pub fn cut_short(state: HeldCopies, closed: bool) -> HeldCopies {
    if closed { state } else { HeldCopies::Removing { parts: 0 } }
}

/// Whether the copies became final after `cut`, which already holds some of them. `first` is the position of the first
/// record of the preparation and `ended` that of its last. A read at such a cut is not shown its copies, as no reader
/// was who stood there while they were written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (state is Finished && first <= cut && (ended matches Some(end) && end > cut)),
))]
pub fn final_later(state: HeldCopies, first: u64, ended: Option<u64>, cut: u64) -> bool {
    match (state, ended) {
        (HeldCopies::Finished { .. }, Some(end)) => first <= cut && end > cut,
        _ => false,
    }
}
