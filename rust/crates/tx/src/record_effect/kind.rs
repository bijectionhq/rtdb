//! What an effect of a record is, apart from the rows and values that it carries.
//!
//! Each question about an effect that its kind alone answers is one total match here, so a new effect needs an answer to
//! each. [`super::Effect::kind`] gives the kind. The Verus area `effect_kind` mounts this file, and the link area `epoch_step`
//! binds what an effect tells the structural epochs to Lean `RTDB.Read.EpochFold`, beside what it does to the rows.

#![allow(unexpected_cfgs)]

use rtdb_value::epochs::Entry;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: epoch_step
pub enum EffectKind {
    Put,
    Delete,
    DeletePlaced,
    Erase,
    EraseIid,
    EraseVersions,
    FamilyErase,
    RowsOwed,
    CountGroup,
    CensusIndex,
    FoldExpired,
    Place,
    HeldCopies,
    BindingPremise,
    LineageAttach,
}

/// How an effect changes the one row that it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: epoch_step
pub enum RowChange {
    /// What the row shows over one interval. It stages one event, whose address the commit signs.
    Slice,
    /// The whole row. It stages one event that no address is signed of, so a typed row is never changed this way.
    Row,
    /// Named versions of the row. It stages no event, and the commit signs the address of its ledger entry.
    Versions,
}

/// The one thing that staging an effect may change beside rows. The other parts stay as they were.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: epoch_step
pub enum LedgerPart {
    Keeps,
    /// The units that an erase closed.
    Closes,
    /// The versions erased of the table that the effect names.
    Versions,
    /// The placement of the table that the effect names.
    Places,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: epoch_step = RTDB.Read.EpochFold.changeOf
pub open spec fn change_of(kind: EffectKind) -> Option<RowChange> {
    if kind is Put || kind is Delete || kind is DeletePlaced {
        Some(RowChange::Slice)
    } else if kind is Erase || kind is EraseIid {
        Some(RowChange::Row)
    } else if kind is EraseVersions {
        Some(RowChange::Versions)
    } else {
        None
    }
}

/// The erases that leave the rows they end to other records.
// lean-link: epoch_step = RTDB.Read.EpochFold.unnamed
pub open spec fn unnamed(kind: EffectKind) -> bool { kind is FamilyErase || kind is RowsOwed }

/// The effects that stage one row each. A group count stages its own in the table of the counts, every other one in the
/// table that it names.
// lean-link: epoch_step = RTDB.Read.EpochFold.stagesRow
pub open spec fn stages(kind: EffectKind) -> bool {
    kind is Put || kind is Delete || kind is DeletePlaced || kind is Erase || kind is EraseIid || kind is CountGroup
}

/// What staging it may change beside rows. `marks` says that a put writes the marker of a closed unit.
// lean-link: epoch_step = RTDB.Read.EpochFold.ledgerPart
pub open spec fn ledger_of(kind: EffectKind, marks: bool) -> LedgerPart {
    match kind {
        EffectKind::Put => if marks { LedgerPart::Closes } else { LedgerPart::Keeps },
        EffectKind::Delete => LedgerPart::Keeps,
        EffectKind::DeletePlaced => LedgerPart::Keeps,
        EffectKind::Erase => LedgerPart::Keeps,
        EffectKind::EraseIid => LedgerPart::Keeps,
        EffectKind::EraseVersions => LedgerPart::Versions,
        EffectKind::FamilyErase => LedgerPart::Closes,
        EffectKind::RowsOwed => LedgerPart::Closes,
        EffectKind::CountGroup => LedgerPart::Keeps,
        EffectKind::CensusIndex => LedgerPart::Keeps,
        EffectKind::FoldExpired => LedgerPart::Keeps,
        EffectKind::Place => LedgerPart::Places,
        EffectKind::HeldCopies => LedgerPart::Keeps,
        EffectKind::BindingPremise => LedgerPart::Keeps,
        EffectKind::LineageAttach => LedgerPart::Keeps,
    }
}

/// What the structural epochs hear of it. `marks` says that a put writes the marker of a closed unit, `keyed` that a key of
/// its row can be read.
// lean-link: epoch_step = RTDB.Read.EpochFold.entryOf
pub open spec fn entry_of(kind: EffectKind, marks: bool, keyed: bool) -> Entry {
    match kind {
        EffectKind::Put => if marks { Entry::Closes } else if keyed { Entry::Row } else { Entry::Unnamed },
        EffectKind::Delete => Entry::Row,
        EffectKind::DeletePlaced => Entry::Row,
        EffectKind::Erase => Entry::Erases,
        EffectKind::EraseIid => Entry::Erases,
        EffectKind::EraseVersions => Entry::Erases,
        EffectKind::FamilyErase => Entry::Closes,
        EffectKind::RowsOwed => Entry::Closes,
        EffectKind::CountGroup => Entry::Keeps,
        EffectKind::CensusIndex => Entry::Keeps,
        EffectKind::FoldExpired => Entry::Keeps,
        EffectKind::Place => Entry::Places,
        EffectKind::HeldCopies => Entry::Keeps,
        EffectKind::BindingPremise => Entry::Keeps,
        EffectKind::LineageAttach => Entry::Keeps,
    }
}

pub open spec fn erasing(kind: EffectKind) -> bool {
    kind is Erase || kind is EraseIid || kind is EraseVersions || unnamed(kind)
}

pub open spec fn tally(kind: EffectKind) -> bool {
    kind is CountGroup || kind is CensusIndex || kind is FoldExpired
}

/// What a suspended database may record: an erase, the copies that a hold keeps of it, and the counts that it moves. A
/// census recount follows a declaration, which is none of these.
pub open spec fn passes_a_suspension(kind: EffectKind) -> bool {
    erasing(kind) || kind is HeldCopies || kind is CountGroup || kind is FoldExpired
}

pub open spec fn has_event(change: RowChange) -> bool { !(change is Versions) }

pub open spec fn unsigned(change: RowChange, typed: bool) -> bool { typed && change is Row }

pub open spec fn owed(change: RowChange, typed: bool, keyed: bool) -> bool { has_event(change) && typed && keyed }

} // verus!

impl EffectKind {
    /// How it changes the row that it names, or `None` where it names none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == change_of(self)))]
    pub fn row_change(self) -> Option<RowChange> {
        match self {
            Self::Put | Self::Delete | Self::DeletePlaced => Some(RowChange::Slice),
            Self::Erase | Self::EraseIid => Some(RowChange::Row),
            Self::EraseVersions => Some(RowChange::Versions),
            Self::FamilyErase | Self::RowsOwed | Self::CountGroup | Self::CensusIndex | Self::FoldExpired
            | Self::Place | Self::HeldCopies | Self::BindingPremise | Self::LineageAttach => None,
        }
    }

    /// What the structural epochs hear of it. `marks` says that a put writes the marker of a closed unit, and `keyed` that a
    /// key of its row can be read.
    ///
    /// Expired events that fold into a kept total change no row: each one had ended with its own time. A marker is the closure
    /// of its unit, and so is a family's erase, whose reached rows the record names beside it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entry_of(self, marks, keyed)))]
    pub fn epoch_entry(self, marks: bool, keyed: bool) -> Entry {
        match self {
            Self::Put => if marks { Entry::Closes } else if keyed { Entry::Row } else { Entry::Unnamed },
            Self::Delete | Self::DeletePlaced => Entry::Row,
            Self::Erase | Self::EraseIid | Self::EraseVersions => Entry::Erases,
            Self::FamilyErase | Self::RowsOwed => Entry::Closes,
            Self::Place => Entry::Places,
            Self::CountGroup | Self::CensusIndex | Self::FoldExpired | Self::HeldCopies | Self::BindingPremise
            | Self::LineageAttach => Entry::Keeps,
        }
    }

    /// What staging it may change beside rows. `marks` says that a put writes the marker of a closed unit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ledger_of(self, marks)))]
    pub fn ledger_part(self, marks: bool) -> LedgerPart {
        match self {
            Self::Put => if marks { LedgerPart::Closes } else { LedgerPart::Keeps },
            Self::EraseVersions => LedgerPart::Versions,
            Self::FamilyErase | Self::RowsOwed => LedgerPart::Closes,
            Self::Place => LedgerPart::Places,
            Self::Delete | Self::DeletePlaced | Self::Erase | Self::EraseIid | Self::CountGroup | Self::CensusIndex
            | Self::FoldExpired | Self::HeldCopies | Self::BindingPremise | Self::LineageAttach => LedgerPart::Keeps,
        }
    }

    /// Whether staging it stages one row. Every other effect stages none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stages(self)))]
    pub fn stages_row(self) -> bool {
        match self {
            Self::Put | Self::Delete | Self::DeletePlaced | Self::Erase | Self::EraseIid | Self::CountGroup => true,
            Self::EraseVersions | Self::FamilyErase | Self::RowsOwed | Self::CensusIndex | Self::FoldExpired
            | Self::Place | Self::HeldCopies | Self::BindingPremise | Self::LineageAttach => false,
        }
    }

    /// Whether it erases, which is also whether it hides from an older cut what that cut read before.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == erasing(self)))]
    pub fn erases(self) -> bool {
        match self {
            Self::Erase | Self::EraseIid | Self::EraseVersions | Self::FamilyErase | Self::RowsOwed => true,
            Self::Put | Self::Delete | Self::DeletePlaced | Self::CountGroup | Self::CensusIndex | Self::FoldExpired
            | Self::Place | Self::HeldCopies | Self::BindingPremise | Self::LineageAttach => false,
        }
    }

    /// Whether it ends rows that it does not name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unnamed(self)))]
    pub fn ends_unnamed_rows(self) -> bool {
        match self {
            Self::FamilyErase | Self::RowsOwed => true,
            Self::Put | Self::Delete | Self::DeletePlaced | Self::Erase | Self::EraseIid | Self::EraseVersions
            | Self::CountGroup | Self::CensusIndex | Self::FoldExpired | Self::Place | Self::HeldCopies
            | Self::BindingPremise | Self::LineageAttach => false,
        }
    }

    /// Whether it is fold state that its record's row writes moved, rather than a change of its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tally(self)))]
    pub fn is_tally(self) -> bool {
        match self {
            Self::CountGroup | Self::CensusIndex | Self::FoldExpired => true,
            Self::Put | Self::Delete | Self::DeletePlaced | Self::Erase | Self::EraseIid | Self::EraseVersions
            | Self::FamilyErase | Self::RowsOwed | Self::Place | Self::HeldCopies | Self::BindingPremise
            | Self::LineageAttach => false,
        }
    }

    /// Whether it commits anything beyond erasure, which no record of a suspended database may.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !passes_a_suspension(self)))]
    pub fn commits_beyond_erasure(self) -> bool {
        match self {
            Self::Erase | Self::EraseIid | Self::EraseVersions | Self::FamilyErase | Self::RowsOwed
            | Self::HeldCopies | Self::CountGroup | Self::FoldExpired => false,
            Self::Put | Self::Delete | Self::DeletePlaced | Self::CensusIndex | Self::Place | Self::BindingPremise
            | Self::LineageAttach => true,
        }
    }
}

impl RowChange {
    /// Whether it stages an event of the row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_event(self)))]
    pub fn stages_event(self) -> bool {
        match self {
            Self::Slice | Self::Row => true,
            Self::Versions => false,
        }
    }

    /// Whether a record may not change a row this way, where the table is `typed`: nothing would name the change to a
    /// reaction, which is judged from the signed addresses alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == unsigned(self, typed)))]
    pub fn is_unsigned(self, typed: bool) -> bool {
        match self {
            Self::Row => typed,
            Self::Slice | Self::Versions => false,
        }
    }

    /// Whether the event that it stages has to sign the address of its row. `keyed` says that the row's key has a place.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owed(self, typed, keyed)))]
    pub fn owes_an_address(self, typed: bool, keyed: bool) -> bool {
        match self {
            Self::Slice | Self::Row => typed && keyed,
            Self::Versions => false,
        }
    }
}
