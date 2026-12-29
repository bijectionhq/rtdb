//! What the erases of a ledger cost the memory of whoever reads under it, counted in subjects of about the same size.
//!
//! A new erase is refused for want of room by this count (`rtdb_erase_ledger::erase_ledger::LedgerRoom`). The readers of a
//! ledger and the judgement of a new erase both count here, so an erase that was let in takes no more than was counted for it.
//! A kind of record that is held and not counted makes the limit say that there is room where the memory is gone.
//!
//! Verus area `ledger_held`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many records of each kind are held, or how many an erase adds. A record of any kind costs a subject at the most, on
/// average over the kinds that always come together (`erase_ledger::SUBJECT_BYTES`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Held {
    /// Masks of rows and of versions, the boundaries that name them, and the versions that a boundary names.
    pub rows: usize,
    /// Entries: the position of each, twice, and until when work from before it is served.
    pub entries: usize,
    /// Closed units, each with both of its deadlines.
    pub closed: usize,
    /// Erases that closed a unit, each with its legal deadline.
    pub erases: usize,
    /// The units of those erases, each counted for every erase that closed it.
    pub erase_units: usize,
    /// Erases of the family that an entry resolves.
    pub resolutions: usize,
    /// Erases that name their rows in several entries, and what is known of them.
    pub parts: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Held {
    /// All records together, without a bound.
    pub open spec fn total(self) -> nat {
        self.rows as nat + self.entries as nat + self.closed as nat + self.erases as nat
            + self.erase_units as nat + self.resolutions as nat + self.parts as nat
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Held {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.total() == 0))]
    fn default() -> Self {
        Self { rows: 0, entries: 0, closed: 0, erases: 0, erase_units: 0, resolutions: 0, parts: 0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Held {
    /// How many subjects that is. A count past the greatest number is the greatest number, for which no ledger has room.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.total() <= usize::MAX ==> out == self.total(),
            self.total() > usize::MAX ==> out == usize::MAX,
    ))]
    pub fn subjects(self) -> usize {
        self.rows.saturating_add(self.entries).saturating_add(self.closed).saturating_add(self.erases)
            .saturating_add(self.erase_units).saturating_add(self.resolutions).saturating_add(self.parts)
    }
}
