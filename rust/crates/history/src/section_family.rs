//! The families of the sections that a log entry carries, as one closed type.
//!
//! What replay does with a section depends on its family, and the match is exhaustive: a new family cannot be added without
//! an answer in each decision here and at every reader. The persisted names stand in [`names`] alone. A name that is not
//! there has no family, and its reader says so itself.
//!
//! The Verus area `section_family` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
mod names;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SectionFamily {
    SchemaAdmitted,
    ForkPinned,
    ForkReleased,
    ForkMaterialized,
    Restored,
    HistoryPin,
    HistoryPinReleased,
    HistoryPinRequestRefused,
    HistoryPinRejected,
    HistoryWindow,
    HistoryFloorRaised,
    Punctured,
    CensusRegisterEdit,
    CensusSnapshot,
    CatalogPublish,
    RootPublish,
    RootCovered,
    Removed,
    FlushCut,
    SketchesDropped,
    TxBatch,
    RowAddresses,
    TextWriteUpdates,
    TextEraseCorrections,
    EventAdmission,
    DecisionBinding,
    TableDefinitions,
    ScopedHoldEdit,
    StagingRootEdit,
    TextSamplePublished,
    SetGlobals,
    OwnerCounterEdit,
    FenceEdits,
    FencesEnrolled,
    InstantSeriesDelta,
    ReactionRetirements,
    LineageMask,
    CustodyEdep,
    EdepHeadRestore,
}

/// What the writer owes the keepers' log with a record outside any transaction.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LogWork {
    /// A publication or a cut, which lets the keepers release retained log.
    Flush,
    /// The release of a hold.
    Settlement,
    /// A setting that can be changed later.
    Deferrable,
    Control,
}

/// A section that the binding of a staged batch may hold ahead of the batch, in the order that a record writes them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BoundSection {
    StagingRootEdit,
    RowAddresses,
    EventAdmission,
    DecisionBinding,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn controls(family: SectionFamily) -> bool {
    family is ForkPinned || family is ForkReleased || family is ForkMaterialized || family is HistoryPin
        || family is HistoryPinReleased || family is HistoryPinRequestRefused || family is HistoryPinRejected || family is HistoryWindow
        || family is HistoryFloorRaised || family is StagingRootEdit || family is TextSamplePublished
        || family is FencesEnrolled
}

pub open spec fn keeps(family: SectionFamily) -> bool {
    family is RootPublish || family is RootCovered || family is FlushCut || family is CatalogPublish
        || family is SketchesDropped || family is Removed || family is Punctured
        || family is HistoryFloorRaised
}

pub open spec fn masks(family: SectionFamily) -> bool {
    family is Punctured || family is LineageMask || family is Restored
}

pub open spec fn commits(family: SectionFamily) -> bool {
    family is HistoryWindow || family is CensusRegisterEdit || family is Restored
}

/// A family that a record outside any transaction can carry without changing what a read of the database answers.
pub open spec fn silent(family: SectionFamily) -> bool {
    family is SchemaAdmitted || family is ForkPinned || family is ForkReleased || family is ForkMaterialized
        || family is HistoryPin || family is HistoryPinReleased || family is HistoryPinRequestRefused || family is HistoryPinRejected
        || family is Punctured || family is CensusSnapshot || family is CatalogPublish || family is RootPublish
        || family is RootCovered || family is Removed || family is FlushCut || family is SketchesDropped
        || family is StagingRootEdit || family is FencesEnrolled
}

/// A family that a record can carry without deciding a transaction or a restore. A record of such sections alone leaves
/// every row and every batch time as the last decision left them, but for what an inherited erase hides.
pub open spec fn undecided(family: SectionFamily) -> bool {
    silent(family) || controls(family) || family is CensusRegisterEdit || family is LineageMask
        || family is TextEraseCorrections || family is CustodyEdep
}

pub open spec fn qualifies(family: SectionFamily) -> bool {
    family is SchemaAdmitted || family is CustodyEdep || family is EdepHeadRestore || family is CensusSnapshot
}

pub open spec fn beside(family: SectionFamily) -> bool {
    family is CustodyEdep || family is EventAdmission || family is DecisionBinding
        || family is ReactionRetirements
}

pub open spec fn stored(family: SectionFamily) -> bool {
    family is CatalogPublish || family is RootPublish
}

pub open spec fn owed(family: SectionFamily) -> LogWork {
    if family is CatalogPublish || family is RootPublish || family is RootCovered || family is Removed
        || family is FlushCut || family is SketchesDropped {
        LogWork::Flush
    } else if family is HistoryPinReleased || family is LineageMask {
        LogWork::Settlement
    } else if family is HistoryWindow || family is CensusRegisterEdit {
        LogWork::Deferrable
    } else {
        LogWork::Control
    }
}

pub open spec fn typed_only(family: SectionFamily) -> bool {
    family is TxBatch || family is EventAdmission || family is DecisionBinding || family is SetGlobals
        || family is OwnerCounterEdit || family is FenceEdits || family is InstantSeriesDelta
        || family is ReactionRetirements
}

pub open spec fn rereads(family: SectionFamily) -> bool {
    family is SchemaAdmitted || family is Restored || family is CensusRegisterEdit || family is LineageMask
}

pub open spec fn bound_as(family: SectionFamily) -> Option<BoundSection> {
    if family is StagingRootEdit {
        Some(BoundSection::StagingRootEdit)
    } else if family is RowAddresses {
        Some(BoundSection::RowAddresses)
    } else if family is EventAdmission {
        Some(BoundSection::EventAdmission)
    } else if family is DecisionBinding {
        Some(BoundSection::DecisionBinding)
    } else {
        None
    }
}

pub open spec fn number(section: BoundSection) -> u8 {
    if section is StagingRootEdit {
        1
    } else if section is RowAddresses {
        2
    } else if section is EventAdmission {
        3
    } else {
        4
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SectionFamily {
    /// Whether a log entry carries it outside any transaction, and the head folds it at its own cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == controls(self)))]
    pub fn is_control(self) -> bool {
        match self {
            Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized | Self::HistoryPin
            | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected | Self::HistoryWindow
            | Self::HistoryFloorRaised | Self::StagingRootEdit | Self::TextSamplePublished
            | Self::FencesEnrolled => true,
            Self::SchemaAdmitted | Self::Restored | Self::Punctured | Self::CensusRegisterEdit
            | Self::CensusSnapshot | Self::CatalogPublish | Self::RootPublish | Self::RootCovered
            | Self::Removed | Self::FlushCut | Self::SketchesDropped | Self::TxBatch | Self::RowAddresses
            | Self::TextWriteUpdates | Self::TextEraseCorrections | Self::EventAdmission
            | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit | Self::SetGlobals
            | Self::OwnerCounterEdit | Self::FenceEdits | Self::InstantSeriesDelta | Self::ReactionRetirements
            | Self::LineageMask | Self::CustodyEdep | Self::EdepHeadRestore => false,
        }
    }

    /// Whether it leaves the head's metadata as the newest root holds them. Every other family makes a new root owed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == keeps(self)))]
    pub fn keeps_metadata(self) -> bool {
        match self {
            Self::HistoryFloorRaised | Self::Punctured | Self::CatalogPublish | Self::RootPublish
            | Self::RootCovered | Self::Removed | Self::FlushCut | Self::SketchesDropped => true,
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::Restored | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryWindow | Self::CensusRegisterEdit | Self::CensusSnapshot | Self::TxBatch
            | Self::RowAddresses | Self::TextWriteUpdates | Self::TextEraseCorrections | Self::EventAdmission
            | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit | Self::StagingRootEdit
            | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit | Self::FenceEdits
            | Self::FencesEnrolled | Self::InstantSeriesDelta | Self::ReactionRetirements | Self::LineageMask
            | Self::CustodyEdep | Self::EdepHeadRestore => false,
        }
    }

    /// Whether it can hide from an older cut what that cut read before.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == masks(self)))]
    pub fn masks_older_cuts(self) -> bool {
        match self {
            Self::Restored | Self::Punctured | Self::LineageMask => true,
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryWindow | Self::HistoryFloorRaised | Self::CensusRegisterEdit | Self::CensusSnapshot
            | Self::CatalogPublish | Self::RootPublish | Self::RootCovered | Self::Removed | Self::FlushCut
            | Self::SketchesDropped | Self::TxBatch | Self::RowAddresses | Self::TextWriteUpdates
            | Self::TextEraseCorrections | Self::EventAdmission | Self::DecisionBinding
            | Self::TableDefinitions | Self::ScopedHoldEdit | Self::StagingRootEdit | Self::TextSamplePublished
            | Self::SetGlobals | Self::OwnerCounterEdit | Self::FenceEdits | Self::FencesEnrolled
            | Self::InstantSeriesDelta | Self::ReactionRetirements | Self::CustodyEdep | Self::EdepHeadRestore => false,
        }
    }

    /// Whether it commits more than an erase, whatever else its entry holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == commits(self)))]
    pub fn commits_beyond_erasure(self) -> bool {
        match self {
            Self::Restored | Self::HistoryWindow | Self::CensusRegisterEdit => true,
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryFloorRaised | Self::Punctured | Self::CensusSnapshot | Self::CatalogPublish
            | Self::RootPublish | Self::RootCovered | Self::Removed | Self::FlushCut | Self::SketchesDropped
            | Self::TxBatch | Self::RowAddresses | Self::TextWriteUpdates | Self::TextEraseCorrections
            | Self::EventAdmission | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit
            | Self::StagingRootEdit | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit
            | Self::FenceEdits | Self::FencesEnrolled | Self::InstantSeriesDelta | Self::ReactionRetirements
            | Self::LineageMask | Self::CustodyEdep | Self::EdepHeadRestore => false,
        }
    }

    /// Whether a record that carries it can change what a read of the database answers: its rows, the cuts it reads or its
    /// counts. The others are RTDB's own work on files, roots, pins, forks and staged pages. What a transaction carries
    /// always counts here, and only the transaction itself can say that it was an expiry sweep.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !silent(self)))]
    pub fn changes_answers(self) -> bool {
        match self {
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected | Self::Punctured
            | Self::CensusSnapshot | Self::CatalogPublish | Self::RootPublish | Self::RootCovered
            | Self::Removed | Self::FlushCut | Self::SketchesDropped | Self::StagingRootEdit
            | Self::FencesEnrolled => false,
            Self::Restored | Self::HistoryWindow | Self::HistoryFloorRaised | Self::CensusRegisterEdit
            | Self::TxBatch | Self::RowAddresses | Self::TextWriteUpdates | Self::TextEraseCorrections
            | Self::EventAdmission | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit
            | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit | Self::FenceEdits
            | Self::InstantSeriesDelta | Self::ReactionRetirements | Self::LineageMask | Self::CustodyEdep
            | Self::EdepHeadRestore => true,
        }
    }

    /// Whether a record can carry it without deciding a transaction or a restore. Erase evidence of text statistics and a
    /// custody dependency stand beside a record that decides, beside an inherited mask or beside a birth, and the section
    /// that decides says so itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == undecided(self)))]
    pub fn decides_nothing(self) -> bool {
        match self {
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryWindow | Self::HistoryFloorRaised | Self::Punctured | Self::CensusRegisterEdit
            | Self::CensusSnapshot | Self::CatalogPublish | Self::RootPublish | Self::RootCovered
            | Self::Removed | Self::FlushCut | Self::SketchesDropped | Self::TextEraseCorrections
            | Self::StagingRootEdit | Self::TextSamplePublished | Self::FencesEnrolled | Self::LineageMask
            | Self::CustodyEdep => true,
            Self::Restored | Self::TxBatch | Self::RowAddresses | Self::TextWriteUpdates | Self::EventAdmission
            | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit | Self::SetGlobals
            | Self::OwnerCounterEdit | Self::FenceEdits | Self::InstantSeriesDelta | Self::ReactionRetirements
            | Self::EdepHeadRestore => false,
        }
    }

    /// Whether the first entry of a database may carry it beside its birth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == qualifies(self)))]
    pub fn qualifies_genesis(self) -> bool {
        match self {
            Self::SchemaAdmitted | Self::CensusSnapshot | Self::CustodyEdep | Self::EdepHeadRestore => true,
            Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized | Self::Restored | Self::HistoryPin
            | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected | Self::HistoryWindow
            | Self::HistoryFloorRaised | Self::Punctured | Self::CensusRegisterEdit | Self::CatalogPublish
            | Self::RootPublish | Self::RootCovered | Self::Removed | Self::FlushCut | Self::SketchesDropped
            | Self::TxBatch | Self::RowAddresses | Self::TextWriteUpdates | Self::TextEraseCorrections
            | Self::EventAdmission | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit
            | Self::StagingRootEdit | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit
            | Self::FenceEdits | Self::FencesEnrolled | Self::InstantSeriesDelta | Self::ReactionRetirements
            | Self::LineageMask => false,
        }
    }

    /// Whether a transaction that a record carries as a payload keeps it as a section beside that payload.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == beside(self)))]
    pub fn stands_beside_payload(self) -> bool {
        match self {
            Self::EventAdmission | Self::DecisionBinding | Self::ReactionRetirements | Self::CustodyEdep => true,
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::Restored | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryWindow | Self::HistoryFloorRaised | Self::Punctured | Self::CensusRegisterEdit
            | Self::CensusSnapshot | Self::CatalogPublish | Self::RootPublish | Self::RootCovered
            | Self::Removed | Self::FlushCut | Self::SketchesDropped | Self::TxBatch | Self::RowAddresses
            | Self::TextWriteUpdates | Self::TextEraseCorrections | Self::TableDefinitions
            | Self::ScopedHoldEdit | Self::StagingRootEdit | Self::TextSamplePublished | Self::SetGlobals
            | Self::OwnerCounterEdit | Self::FenceEdits | Self::FencesEnrolled | Self::InstantSeriesDelta
            | Self::LineageMask | Self::EdepHeadRestore => false,
        }
    }

    /// Whether it names objects, so its record is appended only with the evidence that they are stored.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stored(self)))]
    pub fn names_stored_objects(self) -> bool {
        match self {
            Self::CatalogPublish | Self::RootPublish => true,
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::Restored | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryWindow | Self::HistoryFloorRaised | Self::Punctured | Self::CensusRegisterEdit
            | Self::CensusSnapshot | Self::RootCovered | Self::Removed | Self::FlushCut | Self::SketchesDropped
            | Self::TxBatch | Self::RowAddresses | Self::TextWriteUpdates | Self::TextEraseCorrections
            | Self::EventAdmission | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit
            | Self::StagingRootEdit | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit
            | Self::FenceEdits | Self::FencesEnrolled | Self::InstantSeriesDelta | Self::ReactionRetirements
            | Self::LineageMask | Self::CustodyEdep | Self::EdepHeadRestore => false,
        }
    }

    /// The work that a record of this family is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owed(self)))]
    pub fn log_work(self) -> LogWork {
        match self {
            Self::CatalogPublish | Self::RootPublish | Self::RootCovered | Self::Removed | Self::FlushCut
            | Self::SketchesDropped => LogWork::Flush,
            Self::HistoryPinReleased | Self::LineageMask => LogWork::Settlement,
            Self::HistoryWindow | Self::CensusRegisterEdit => LogWork::Deferrable,
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::Restored | Self::HistoryPin | Self::HistoryPinRequestRefused | Self::HistoryPinRejected | Self::HistoryFloorRaised
            | Self::Punctured | Self::CensusSnapshot | Self::TxBatch | Self::RowAddresses
            | Self::TextWriteUpdates | Self::TextEraseCorrections | Self::EventAdmission
            | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit | Self::StagingRootEdit
            | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit | Self::FenceEdits
            | Self::FencesEnrolled | Self::InstantSeriesDelta | Self::ReactionRetirements | Self::CustodyEdep
            | Self::EdepHeadRestore => LogWork::Control,
        }
    }

    /// Whether only the owner of transactions can fold it. The fold of an index alone refuses an entry that carries it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == typed_only(self)))]
    pub fn needs_transaction(self) -> bool {
        match self {
            Self::TxBatch | Self::EventAdmission | Self::DecisionBinding | Self::SetGlobals
            | Self::OwnerCounterEdit | Self::FenceEdits | Self::InstantSeriesDelta | Self::ReactionRetirements => true,
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::Restored | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryWindow | Self::HistoryFloorRaised | Self::Punctured | Self::CensusRegisterEdit
            | Self::CensusSnapshot | Self::CatalogPublish | Self::RootPublish | Self::RootCovered
            | Self::Removed | Self::FlushCut | Self::SketchesDropped | Self::RowAddresses
            | Self::TextWriteUpdates | Self::TextEraseCorrections | Self::TableDefinitions
            | Self::ScopedHoldEdit | Self::StagingRootEdit | Self::TextSamplePublished | Self::FencesEnrolled
            | Self::LineageMask | Self::CustodyEdep | Self::EdepHeadRestore => false,
        }
    }

    /// Whether the writer reads its fold again after a record that carries it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rereads(self)))]
    pub fn rereads_fold(self) -> bool {
        match self {
            Self::SchemaAdmitted | Self::Restored | Self::CensusRegisterEdit | Self::LineageMask => true,
            Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized | Self::HistoryPin
            | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected | Self::HistoryWindow
            | Self::HistoryFloorRaised | Self::Punctured | Self::CensusSnapshot | Self::CatalogPublish
            | Self::RootPublish | Self::RootCovered | Self::Removed | Self::FlushCut | Self::SketchesDropped
            | Self::TxBatch | Self::RowAddresses | Self::TextWriteUpdates | Self::TextEraseCorrections
            | Self::EventAdmission | Self::DecisionBinding | Self::TableDefinitions | Self::ScopedHoldEdit
            | Self::StagingRootEdit | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit
            | Self::FenceEdits | Self::FencesEnrolled | Self::InstantSeriesDelta | Self::ReactionRetirements
            | Self::CustodyEdep | Self::EdepHeadRestore => false,
        }
    }

    /// The section it is in the binding of a staged batch, or `None` where a binding takes none of this family.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bound_as(self)))]
    pub fn bound(self) -> Option<BoundSection> {
        match self {
            Self::StagingRootEdit => Some(BoundSection::StagingRootEdit),
            Self::RowAddresses => Some(BoundSection::RowAddresses),
            Self::EventAdmission => Some(BoundSection::EventAdmission),
            Self::DecisionBinding => Some(BoundSection::DecisionBinding),
            Self::SchemaAdmitted | Self::ForkPinned | Self::ForkReleased | Self::ForkMaterialized
            | Self::Restored | Self::HistoryPin | Self::HistoryPinReleased | Self::HistoryPinRequestRefused | Self::HistoryPinRejected
            | Self::HistoryWindow | Self::HistoryFloorRaised | Self::Punctured | Self::CensusRegisterEdit
            | Self::CensusSnapshot | Self::CatalogPublish | Self::RootPublish | Self::RootCovered
            | Self::Removed | Self::FlushCut | Self::SketchesDropped | Self::TxBatch | Self::TextWriteUpdates
            | Self::TextEraseCorrections | Self::TableDefinitions | Self::ScopedHoldEdit
            | Self::TextSamplePublished | Self::SetGlobals | Self::OwnerCounterEdit | Self::FenceEdits
            | Self::FencesEnrolled | Self::InstantSeriesDelta | Self::ReactionRetirements | Self::LineageMask
            | Self::CustodyEdep | Self::EdepHeadRestore => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BoundSection {
    /// Its number in the digest of a staged batch, when it stands after the section numbered `last`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (if number(self) > last { Some(number(self)) } else { None::<u8> }),
    ))]
    pub fn after(self, last: u8) -> Option<u8> {
        let own = match self {
            Self::StagingRootEdit => 1u8,
            Self::RowAddresses => 2u8,
            Self::EventAdmission => 3u8,
            Self::DecisionBinding => 4u8,
        };
        if own > last { Some(own) } else { None }
    }
}
