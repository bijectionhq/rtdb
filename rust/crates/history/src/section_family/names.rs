//! The one table between a section family and its persisted name.

use super::SectionFamily;

/// A row that is missing leaves `name` without an arm, so the table names every family.
macro_rules! names {
    ($($family:ident => $name:literal,)+) => {
        impl SectionFamily {
            /// The name that the stored section carries.
            pub const fn name(self) -> &'static str {
                match self { $(Self::$family => $name,)+ }
            }

            /// The family of a stored name, or `None` where this build has none of that name.
            pub fn of(name: &str) -> Option<Self> {
                match name {
                    $($name => Some(Self::$family),)+
                    _ => None,
                }
            }
        }

        #[cfg(test)]
        const EVERY: &[SectionFamily] = &[$(SectionFamily::$family,)+];
    };
}

names! {
    SchemaAdmitted => "rtdb.history.SchemaAdmitted",
    ForkPinned => "rtdb.history.ForkPinned",
    ForkReleased => "rtdb.history.ForkReleased",
    ForkMaterialized => "rtdb.history.ForkMaterialized",
    Restored => "rtdb.history.Restored",
    HistoryPin => "rtdb.fold.HistoryPin",
    HistoryPinReleased => "rtdb.fold.HistoryPinReleased",
    HistoryPinRequestRefused => "rtdb.fold.HistoryPinRequestRefused",
    HistoryPinRejected => "rtdb.fold.HistoryPinRejected",
    HistoryWindow => "rtdb.fold.HistoryWindow",
    HistoryFloorRaised => "rtdb.fold.HistoryFloorRaised",
    Punctured => "rtdb.fold.Punctured",
    CensusRegisterEdit => "rtdb.fold.CensusRegisterEdit",
    CensusSnapshot => "rtdb.fold.CensusSnapshot",
    CatalogPublish => "rtdb.fold.CatalogPublish",
    RootPublish => "rtdb.fold.RootPublish",
    RootCovered => "rtdb.fold.RootCovered",
    Removed => "rtdb.fold.Removed",
    FlushCut => "rtdb.fold.FlushCut",
    SketchesDropped => "rtdb.fold.SketchesDropped",
    TxBatch => "rtdb.fold.TxBatch",
    RowAddresses => "rtdb.fold.RowAddresses",
    TextWriteUpdates => "rtdb.fold.TextWriteUpdates",
    TextEraseCorrections => "rtdb.fold.TextEraseCorrections",
    EventAdmission => "rtdb.format.WriteAdmission",
    DecisionBinding => "rtdb.format.DecisionBinding",
    TableDefinitions => "rtdb.fold.TableDefinitions",
    ScopedHoldEdit => "rtdb.fold.ScopedHoldEdit",
    StagingRootEdit => "rtdb.fold.StagingRootEdit",
    TextSamplePublished => "rtdb.fold.TextSamplePublished",
    SetGlobals => "rtdb.fold.SetGlobals",
    OwnerCounterEdit => "rtdb.fold.OwnerCounterEdit",
    FenceEdits => "rtdb.fold.FenceEdits",
    FencesEnrolled => "rtdb.fold.FencesEnrolled",
    InstantSeriesDelta => "rtdb.fold.InstantSeriesDelta",
    ReactionRetirements => "rtdb.fold.ReactionRetirements",
    LineageMask => "rtdb.fold.LineageMask",
    CustodyEdep => "rtdb.fold.CustodyEdep",
    EdepHeadRestore => "rtdb.fold.EdepHeadRestore",
}

impl SectionFamily {
    /// Whether this family's name is `name`, for the owner of a section type to check at compile time.
    #[allow(clippy::indexing_slicing, reason = "Both indices are below the common length, and no iterator runs at compile time.")]
    pub const fn is_named(self, name: &str) -> bool {
        let (held, asked) = (self.name().as_bytes(), name.as_bytes());
        if held.len() != asked.len() { return false; }
        let mut at = 0;
        while at < held.len() {
            if held[at] != asked[at] { return false; }
            at += 1;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_name_gives_its_own_family_back_and_no_other_name_has_one() {
        for &family in EVERY {
            assert_eq!(SectionFamily::of(family.name()), Some(family));
            assert_eq!(EVERY.iter().filter(|other| other.is_named(family.name())).count(), 1, "{family:?}");
        }
        for unknown in ["", "rtdb.fold.HistoryPin ", "rtdb.fold.PurgeLogged", "rtdb.fold.TxBatchSnapshot"] {
            assert_eq!(SectionFamily::of(unknown), None);
        }
    }
}
