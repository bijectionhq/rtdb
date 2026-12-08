//! Which frames of home's shared log are control frames (SHARD-v1 §8 "Trim, stage 1"), by what they hold and never by their
//! shape: the trim ledger counts a control frame and never refuses it, since a round needs it to make progress, and checks
//! every other frame like any shard's.
//!
//! - Control: every shard record (a slot, its ending, a share, a place, an adoption, a prepare, a stream, a lease); a
//!   `Beacon` with no section (the park, the tip-seal and the lease beacons); and a `Beacon` whose sections are all of
//!   a family home writes in a round: the idle marker, the root group (`Publish`, `SketchesDropped`, `RootPublish`),
//!   the global and lineage records, and a transaction batch that ships to the shards (a global record).
//! - Data: a transaction batch that ships to no shard, and any section family this table does not name.
//!
//! The match over [`Record`] and [`ShardRecord`] names every variant and has no wildcard arm, so a new variant does not
//! compile until it is classified. Section families are strings, so [`SECTIONS`] lists each one, and a test checks it
//! against the families the index folds; a family the table does not name is data, never exempt, and fails a
//! `debug_assert` so a build that checks assertions finds it at once.

use rtdb_format::log_record::{Record, shard::ShardRecord};
use rtdb_format::schema::Schema;
use rtdb_fold_persisted::history::{ScopedHoldEdit, TableDefinitions};
use rtdb_fold_persisted::sections::{
    CatalogPublish, CensusRegisterEdit, CensusSnapshot, FlushCut, HistoryPin, HistoryPinReleased, HistoryWindow, IdleMarker, LineageMask,
    Punctured, Removed, RootPublish, SketchesDropped, TxBatch,
};
use rtdb_history::admission::SchemaAdmitted;
use rtdb_history::lineage::{ForkMaterialized, ForkPinned, ForkReleased, Restored};

use super::home::ships_to_shards;

/// How a section family decides whether its frame is a control frame.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SectionClass {
    /// A family home writes only as a control frame.
    Control,
    /// A transaction batch: a control frame when it ships to the shards ([`ships_to_shards`]), data otherwise.
    ByContent,
}

/// Every section family a frame of home's log may carry, and how it is classified.
pub(super) const SECTIONS: &[(&str, SectionClass)] = &[
    (IdleMarker::NAME, SectionClass::Control),
    (SketchesDropped::NAME, SectionClass::Control),
    (RootPublish::NAME, SectionClass::Control),
    (CatalogPublish::NAME, SectionClass::Control),
    (FlushCut::NAME, SectionClass::Control),
    (Removed::NAME, SectionClass::Control),
    (SchemaAdmitted::NAME, SectionClass::Control),
    (TableDefinitions::NAME, SectionClass::Control),
    (ScopedHoldEdit::NAME, SectionClass::Control),
    (HistoryPin::NAME, SectionClass::Control),
    (HistoryPinReleased::NAME, SectionClass::Control),
    (HistoryWindow::NAME, SectionClass::Control),
    (Punctured::NAME, SectionClass::Control),
    (LineageMask::NAME, SectionClass::Control),
    (ForkPinned::NAME, SectionClass::Control),
    (ForkReleased::NAME, SectionClass::Control),
    (ForkMaterialized::NAME, SectionClass::Control),
    (Restored::NAME, SectionClass::Control),
    (CensusRegisterEdit::NAME, SectionClass::Control),
    (CensusSnapshot::NAME, SectionClass::Control),
    (rtdb_source_state::SOURCE_SECTION_FAMILY, SectionClass::Control),
    (TxBatch::NAME, SectionClass::ByContent),
];

/// How `family` is classified, or `None` for a family [`SECTIONS`] does not name.
pub(super) fn section_class(family: &str) -> Option<SectionClass> {
    SECTIONS.iter().find(|(named, _)| *named == family).map(|(_, class)| *class)
}

/// Whether every section of a `Beacon` frame is of a control family: a frame with no section is the bare beacon.
fn sections_are_control(record: &Record, sections: &rtdb_history::Entry) -> bool {
    sections.sections().iter().all(|section| match section_class(section.family()) {
        Some(SectionClass::Control) => true,
        Some(SectionClass::ByContent) => ships_to_shards(record, sections),
        None => {
            debug_assert!(false, "the section family {} is not classified in SECTIONS", section.family());
            false
        }
    })
}

/// Whether a frame of `record` and `sections` on home's log is one of home's control frames, which the trim ledger
/// counts and never refuses ([`super::TrimLedger::control_appended`]). The count at the append
/// (`Home::count_appended`) and the trim gate's reading of a batch ([`super::flush::is_control_batch`]) are this one
/// definition.
pub(super) fn is_control_frame(record: &Record, sections: &rtdb_history::Entry) -> bool {
    match record {
        Record::Beacon => sections_are_control(record, sections),
        Record::Shard(
            ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. }
            | ShardRecord::Place { .. } | ShardRecord::Adopted { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
            | ShardRecord::VersionLease { .. },
        ) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The families host registers fold from a log entry beside the index's: the census's and the source register's.
    const HOST_FAMILIES: &[&str] = &[CensusRegisterEdit::NAME, CensusSnapshot::NAME, rtdb_source_state::SOURCE_SECTION_FAMILY];

    /// [`SECTIONS`] and the families a frame of home's log may carry are the same set: every family a register folds is
    /// classified, so a new one fails here until it is named, and every classified family is one a register folds, so a
    /// family dropped from the fold leaves no stale entry.
    #[test]
    fn every_folded_family_is_classified_and_every_classified_family_is_folded() {
        use std::collections::BTreeSet;
        let folded: BTreeSet<&str> = rtdb_fold_persisted::history::IndexHead::families().iter().copied().chain(HOST_FAMILIES.iter().copied()).collect();
        let named: BTreeSet<&str> = SECTIONS.iter().map(|(family, _)| *family).collect();
        for family in &folded {
            assert!(named.contains(family), "the section family {family} is folded but not classified in SECTIONS");
        }
        for family in &named {
            assert!(folded.contains(family), "the section family {family} is classified in SECTIONS but no register folds it");
        }
        let mut named: Vec<&str> = SECTIONS.iter().map(|(family, _)| *family).collect();
        named.sort_unstable();
        named.dedup();
        assert_eq!(named.len(), SECTIONS.len(), "a family is classified once");
    }

    #[test]
    fn a_frame_is_classified_by_what_it_holds() {
        let beacon = Record::Beacon;
        assert!(is_control_frame(&beacon, &rtdb_history::Entry::default()), "the bare park, tip-seal and lease beacons are control");
        assert!(is_control_frame(&beacon, &rtdb_fold_persisted::sections::idle_marker()), "an idle marker is control");
        assert!(is_control_frame(&Record::Shard(ShardRecord::Void { slot: 1 }), &rtdb_history::Entry::default()), "an ending is control");
        assert_eq!(section_class(TxBatch::NAME), Some(SectionClass::ByContent), "a transaction batch is classified by its content");
        assert_eq!(section_class("rtdb.test.Unnamed"), None, "an unnamed family is data");
    }

    /// A frame of a family no table names fails loudly where assertions are checked, and is data where they are not.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "is not classified in SECTIONS")]
    fn an_unclassified_section_family_fails_loudly() {
        let unnamed = rtdb_history::Entry::new(vec![
            rtdb_history::Section::from_parts("rtdb.test.Unnamed".into(), rtdb_format::schema::SchemaId([1; 32]), Vec::new()),
        ]).unwrap();
        is_control_frame(&Record::Beacon, &unnamed);
    }
}
