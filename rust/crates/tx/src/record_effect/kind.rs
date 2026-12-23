//! What an effect of a record is, apart from the rows and values that it carries.
//!
//! Each question about an effect that its kind alone answers is one total match here, so a new effect needs an answer to
//! each. [`super::Effect::kind`] gives the kind. The Verus area `effect_kind` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum RowChange {
    /// What the row shows over one interval. It stages one event, whose address the commit signs.
    Slice,
    /// The whole row. It stages one event that no address is signed of, so a typed row is never changed this way.
    Row,
    /// Named versions of the row. It stages no event, and the commit signs the address of its ledger entry.
    Versions,
}

#[cfg(verus_keep_ghost)]
verus! {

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
pub open spec fn unnamed(kind: EffectKind) -> bool { kind is FamilyErase || kind is RowsOwed }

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

    /// Whether staging it stages one row. Every other effect stages none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self is CountGroup || (change_of(self) is Some && has_event(change_of(self)->0))),
    ))]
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
