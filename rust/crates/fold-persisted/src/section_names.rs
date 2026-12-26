//! Each section type carries the name of its family. Checked at compile time, for every family.

use rtdb_history::SectionFamily;
use rtdb_value::schema::Schema;

macro_rules! carried_by {
    ($($family:ident => $section:ty,)+) => {
        const _: fn(SectionFamily) = |family| match family { $(SectionFamily::$family => {})+ };
        $(const _: () = assert!(
            SectionFamily::$family.is_named(<$section as Schema>::NAME),
            concat!("The section type of ", stringify!($family), " carries another name"),
        );)+
    };
}

carried_by! {
    SchemaAdmitted => rtdb_history::admission::SchemaAdmitted,
    ForkPinned => rtdb_history::lineage::ForkPinned,
    ForkReleased => rtdb_history::lineage::ForkReleased,
    ForkMaterialized => rtdb_history::lineage::ForkMaterialized,
    Restored => rtdb_history::lineage::Restored,
    HistoryPin => crate::sections::HistoryPin,
    HistoryPinReleased => crate::sections::HistoryPinReleased,
    HistoryPinRequestRefused => crate::sections::HistoryPinRequestRefused,
    HistoryPinRejected => crate::sections::HistoryPinRejected,
    HistoryWindow => crate::sections::HistoryWindow,
    HistoryFloorRaised => crate::sections::HistoryFloorRaised,
    Punctured => crate::sections::Punctured,
    CensusRegisterEdit => crate::sections::CensusRegisterEdit,
    CensusSnapshot => crate::sections::CensusSnapshot,
    CatalogPublish => crate::sections::CatalogPublish,
    RootPublish => crate::sections::RootPublish,
    RootCovered => crate::sections::RootCovered,
    Removed => crate::sections::Removed,
    FlushCut => crate::sections::FlushCut,
    SketchesDropped => crate::sections::SketchesDropped,
    TxBatch => crate::sections::TxBatch,
    RowAddresses => crate::sections::RowAddresses,
    TextWriteUpdates => crate::sections::TextWriteUpdates,
    TextEraseCorrections => crate::sections::TextEraseCorrections,
    EventAdmission => rtdb_format::event::EventAdmission,
    DecisionBinding => rtdb_format::event::DecisionBinding,
    TableDefinitions => crate::history::TableDefinitions,
    ScopedHoldEdit => crate::history::ScopedHoldEdit,
    StagingRootEdit => crate::history::StagingRootEdit,
    TextSamplePublished => crate::history::TextSamplePublished,
    SetGlobals => crate::history::SetGlobals,
    OwnerCounterEdit => crate::history::OwnerCounterEdit,
    FenceEdits => crate::history::FenceEdits,
    FencesEnrolled => crate::history::FencesEnrolled,
    InstantSeriesDelta => crate::history::InstantSeriesDelta,
    ReactionRetirements => crate::history::ReactionRetirements,
    LineageMask => crate::history::lineage_mask::LineageMask,
    CustodyEdep => crate::history::custody_edep::CustodyEdep,
    EdepHeadRestore => crate::history::custody_edep::EdepHeadRestore,
}
