//! What one entry of a committed record advances, and how far.
//!
//! The persisted fold and the embedded engine each say what their own writes are ([`Entry`]) and take the rest from here,
//! so one rule decides it for both. An entry that changes a row of a table advances the version of that table, and no table
//! has to ask for it. Lean `RTDB.Read.EpochSlice` proves what a reader may conclude from a version that stood still.
//! `verification/verus/epoch_step` mounts this file; the link area of the same name binds `advances_table`,
//! `advances_erasure`, `advances_catalog` and `raise`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one entry of a committed record does to its table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: epoch_step
pub enum Entry {
    /// Defines or drops the table.
    Defines,
    /// Fixes how the table is placed.
    Places,
    /// Puts or deletes the row of one key.
    Row,
    /// Puts an image that names no readable key.
    Unnamed,
    /// Erases the row of one key, or some of its versions.
    Erases,
    /// Closes units, and names no row that carried one.
    Closes,
    /// Changes no row: a count, a binding, an index entry, or expired events folded into a kept total.
    Keeps,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: epoch_step = RTDB.Read.EpochSlice.advancesCatalog
pub open spec fn advances_catalog(entry: Entry) -> bool {
    match entry {
        Entry::Defines => true,
        Entry::Places => true,
        Entry::Row => false,
        Entry::Unnamed => false,
        Entry::Erases => false,
        Entry::Closes => false,
        Entry::Keeps => false,
    }
}

/// `gates` says that the rows of the table decide what an erase reaches.
// lean-link: epoch_step = RTDB.Read.EpochSlice.advancesErasure
pub open spec fn advances_erasure(entry: Entry, gates: bool) -> bool {
    match entry {
        Entry::Defines => false,
        Entry::Places => false,
        Entry::Row => gates,
        Entry::Unnamed => gates,
        Entry::Erases => true,
        Entry::Closes => true,
        Entry::Keeps => false,
    }
}

/// Whether the entry advances the version of the table that it names.
// lean-link: epoch_step = RTDB.Read.EpochSlice.advancesTable
pub open spec fn advances_table(entry: Entry) -> bool {
    match entry {
        Entry::Defines => true,
        Entry::Places => false,
        Entry::Row => true,
        Entry::Unnamed => true,
        Entry::Erases => true,
        Entry::Closes => false,
        Entry::Keeps => false,
    }
}

/// The version after a record. It stays where it cannot rise.
// lean-link: epoch_step = RTDB.Read.EpochSlice.raise
pub open spec fn raise(version: nat, moved: bool) -> nat {
    if moved && version < u64::MAX { version + 1 } else { version }
}

} // verus!

/// Whether the entry advances the version of the catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advances_catalog(entry)))]
pub fn moves_catalog(entry: Entry) -> bool { matches!(entry, Entry::Defines | Entry::Places) }

/// Whether the entry advances the version of the erases. `gates` says that the rows of its table decide what an erase reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advances_erasure(entry, gates)))]
pub fn moves_erasure(entry: Entry, gates: bool) -> bool {
    match entry {
        Entry::Erases | Entry::Closes => true,
        Entry::Row | Entry::Unnamed => gates,
        Entry::Defines | Entry::Places | Entry::Keeps => false,
    }
}

/// Whether the entry advances the version of the table that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == advances_table(entry)))]
pub fn moves_table(entry: Entry) -> bool {
    match entry {
        Entry::Defines | Entry::Row | Entry::Unnamed | Entry::Erases => true,
        Entry::Places | Entry::Closes | Entry::Keeps => false,
    }
}

/// The version after a record that moved it, or did not.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as nat == raise(version as nat, moved)))]
pub fn next_version(version: u64, moved: bool) -> u64 { if moved && version < u64::MAX { version + 1 } else { version } }
