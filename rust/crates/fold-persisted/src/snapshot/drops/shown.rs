//! The rows of a table that a read shows by the definition at its instant. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::time::EventHeader;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::generation_step;
use crate::{census::commit_version, history::DefinitionLine};
#[cfg(verus_keep_ghost)]
use crate::census::commit_of;

/// The rows of one table that a read at one instant shows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ShownRows(pub(super) Option<(DefinitionLine, Timestamp)>);

#[cfg(verus_keep_ghost)]
verus! {
impl ShownRows {
    pub closed spec fn visible_generation(self) -> Option<u64> {
        match self.0 {
            None => Some(0),
            Some((line, _)) => if line.dropped { None } else { Some(line.generation) },
        }
    }

    /// The version that decides whether a row is shown. A row without one is as late as the open transaction that wrote it, or
    /// older than every drop.
    pub closed spec fn placed(self, header: EventHeader) -> u64 {
        match commit_of(header.position) {
            Some(version) => version,
            None => if self.0 matches Some((_, cut)) && header.system_from.0 > cut.0 { u64::MAX } else { 0 },
        }
    }

    pub closed spec fn holds(self, header: EventHeader) -> bool {
        self.0 matches Some((line, _)) ==> !line.dropped && line.generation <= self.placed(header)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ShownRows {
    /// The version of the drop that the shown table follows, zero without one. `None` while the table is dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.visible_generation(),
        forall|header: EventHeader| #[trigger] self.holds(header) <==>
            (out matches Some(first) && first <= self.placed(header)),
    ))]
    pub fn generation(&self) -> Option<u64> {
        let definition = match self.0 {
            Some((line, _)) => Some((line.dropped, line.generation)),
            None => None,
        };
        generation_step::shown_generation(definition)
    }

    /// Whether the row of `header` is of the table that the read names. A row without a position is a write of the
    /// reader's own open transaction, which is later than its cut, or it is older than every drop.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(*header)))]
    pub fn admits(&self, header: &EventHeader) -> bool {
        match self.0 {
            None => true,
            Some((line, cut)) => match commit_version(header.position) {
                Some(version) => line.shows(version),
                None => line.shows(if header.system_from.0 > cut.0 { u64::MAX } else { 0 }),
            },
        }
    }

    /// Whether the read shows only rows of the table that began at version `generation`. An index of that table holds no
    /// older row, so it answers no other read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.visible_generation() { None => true, Some(first) => generation <= first },
        generation == 0 ==> out,
        out ==> forall|header: EventHeader| #[trigger] self.holds(header) ==> generation <= self.placed(header),
    ))]
    pub fn all_since(&self, generation: u64) -> bool {
        match self.0 {
            None => generation == 0,
            Some((line, _)) => line.dropped || generation <= line.generation,
        }
    }
}
