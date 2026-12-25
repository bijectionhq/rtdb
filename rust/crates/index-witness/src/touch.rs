//! Whether an image of a row touches the footprint of an answer.
//!
//! The judge of a hosted witness, the judge of an embedded one and the judge of a reservation all decide here. Of a place that
//! an index part covers, the signed entries of the commit are judged instead. The Verus area is `footprint_touch`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one part of a footprint holds of the place of the row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Part {
    /// The rows of named places, and whether this place is one.
    Rows(bool),
    /// Entries of an index, and whether a dependency is at this place.
    Entries(bool),
    /// The registry that names the places of the answer.
    Registry,
}

/// What the selection of the answer says of the row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Asked {
    /// The selection takes the row.
    pub selected: bool,
    /// The valid time of the selection takes the row.
    pub timed: bool,
    /// A new place can join the answer: the selection names families, or takes every place.
    pub grows: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn misses(part: Part) -> bool { part == Part::Rows(false) || part == Part::Entries(false) }

pub open spec fn named(parts: Seq<Part>) -> bool { exists|i: int| 0 <= i < parts.len() && #[trigger] parts[i] == Part::Rows(true) }

pub open spec fn by_registry(parts: Seq<Part>) -> bool { exists|i: int| 0 <= i < parts.len() && #[trigger] parts[i] == Part::Registry }

pub open spec fn uncovered(parts: Seq<Part>) -> bool { exists|i: int| 0 <= i < parts.len() && misses(#[trigger] parts[i]) }

pub open spec fn touched(parts: Seq<Part>, asked: Asked) -> bool {
    ||| parts.len() == 0 && asked.selected
    ||| named(parts) && asked.timed
    ||| uncovered(parts) && !by_registry(parts) && asked.selected && asked.grows
}

}

/// Whether an image of a row touches the answer whose footprint holds `parts` at the place of the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == touched(parts@, asked)))]
pub fn touches(parts: &[Part], asked: Asked) -> bool {
    let mut rows = false;
    let mut registry = false;
    let mut missed = false;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= parts@.len(),
            rows == (exists|i: int| 0 <= i < next && #[trigger] parts@[i] == Part::Rows(true)),
            registry == (exists|i: int| 0 <= i < next && #[trigger] parts@[i] == Part::Registry),
            missed == (exists|i: int| 0 <= i < next && misses(#[trigger] parts@[i])),
        decreases parts@.len() - next,
    ))]
    while next < parts.len() {
        match parts[next] {
            Part::Rows(true) => rows = true,
            Part::Rows(false) | Part::Entries(false) => missed = true,
            Part::Entries(true) => {}
            Part::Registry => registry = true,
        }
        next += 1;
    }
    parts.is_empty() && asked.selected || rows && asked.timed || missed && !registry && asked.selected && asked.grows
}
