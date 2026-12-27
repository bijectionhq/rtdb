//! The database generation produced by folding owner records in one history entry.
//!
//! The registers the head folds live beside it: the index registers (lineage, definitions, schema, erasure) and the
//! host registers (census and shard placement).

mod address_history;
mod cold_archive;
mod cold_summary_fields;
#[cfg(any(test, feature = "test-support"))]
mod compared;
use rtdb_value::coord::HOME_OWNER;
use rtdb_format::event::{DecisionBinding, EventAdmission};
use named_cut::Place;
pub(crate) use named_cut::goes_on;
mod addresses;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod declared_line;
mod definitions;
pub mod custody_edep;
use custody_edep::{CustodyEdep, CustodyEdepHistory};
mod edits;
mod erasure;
pub mod evidence;
mod decided_through;
mod expiry_carries;
mod fence_edits;
mod fence_floors;
mod fences_enrolled;
mod filtered;
pub(crate) mod folded_fields;
mod fork_child;
mod generation_floors;
mod global_generations;
mod index_rows;
mod owner_counters;
mod group_counts;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_steps;
mod held_copies;
mod hold_and_mask_fields;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod held_copies_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod history_step;
pub use held_copies::HeldPreparation;
mod lineage;
pub mod lineage_mask;
mod missing_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod named_cut;
mod named_line;
mod pins;
mod principal_revocations;
mod reaction_retirement;
mod rebuilt;
pub use reaction_retirement::{KeyedRetirement, ReactionRetirements, RecordedRevision, RetirementObservation};
pub use principal_revocations::{PrincipalRevocationCheckpoint, TrustRevocations};
mod reservation;
pub mod restore;
mod retention;
mod schema;
pub mod settlement;
mod scoped_hold;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod signed_line;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod signers;
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod test_admission;
mod placement_values;
pub use placement_values::PlacedRange;
pub(crate) mod snapshots;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshots_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness;
mod staging;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stepped_line;
pub mod structural_epochs;
mod text_epochs;
mod text_sample;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod value_line;

pub(crate) use {definitions::{Definitions, line::{Line as DefinitionLine, shown as shown_definition}}, erasure::Erasure, lineage::Lineage, retention::Retention, scoped_hold::HeldScope};
pub use retention::RaisedFloor;
pub(crate) use retention::floor_passes;
pub use erasure::{KeptCarries, MaskedGroup, MaskedRow};
pub use staging::{StagedFoldSet, StagedUnchangedPrefix, StagingDisposition, StagingRelease, StagingPageReader, StagingPartRef,
    StagingRoot, StagingRootEdit, unit_custody_address, unit_custody_key, staging_range};
pub use text_epochs::{
    CorrectionKey, InheritedEraseMarks, InheritedTextErase, MaskedTextSubjects, masked_text_subjects, record_masked_text_subjects,
};
pub use text_sample::{HistoryCorrection, TextSamplePublished, published_digest};
pub use structural_epochs::{
    DomainAdvance, DomainEpoch, DomainExpectation, EpochChange, EpochExpectation, EpochMismatch, EpochRefusal, ObservedEpochs,
    StructuralEpochHistory, StructuralEpochView, StructuralEpochs, StructuralMask,
};
pub use cold_archive::ColdArchiveIndex;
pub use crate::persisted::timeseries_store::{InstantSeriesDelta, InstantSeriesManifest};
pub use decided_through::DecidedThrough;
pub use generation_floors::GenerationFloorSection;
pub use global_generations::{GlobalGenerations, SetGlobals};
pub use index_rows::IndexRows;
pub use owner_counters::{CounterDecision, CounterPage, OwnerCounterEdit, OwnerCounterSnapshot, decode_owner_counter_add,
    decode_owner_counter_settlement, encode_owner_counter_add, encode_owner_counter_settlement};
pub use fence_floors::FenceFloors;
pub use fence_edits::{FenceEdits, FoldedFences, decode_fence_operation, encode_fence_operation};
pub use fences_enrolled::FencesEnrolled;
pub(crate) use text_epochs::TextEpochs;
pub(crate) use address_history::RowAddressHistory;
pub(crate) use expiry_carries::GroupedExpiryCarries;
pub use edits::{HoldChange, ScopedHoldEdit, TableDefinitions};
pub use addresses::Addresses;
pub use signed_line::Coverage as AddressCoverage;
pub use named_line::{Misstated, NamedLine};
pub use fork_child::{BirthRoot, fork_depth_overflow};
use rtdb_history::{SectionFamily, history_pin::HistoryPinState};
pub use scoped_hold::scoped_publication_version;
pub use group_counts::{CountedGroup, GROUP_COUNT_COLUMNS, GroupCount, MAX_GROUP_COUNT_STEPS, group_counts_table, keeps_group_counts};
pub use missing_key::{Absence, UNIT_UNREADABLE, explain_missing_key, unit_unreadable};
pub use reservation::{LiveReservation, RedemptionState, ReservationRedemption, ReservationRegister, ReservationSnapshot};
pub use restore::{KeptFork, MAX_RESTORES, Restore, RestoreCoverage, RestoreRecord};
pub use schema::{DeclaredSchema, TEMPORAL_COLUMNS, TableSchema};
pub use snapshots::{CatalogHead, HeadCut, logical_fields, logical_fields_of};
pub use witness::{HeadWitness, inherited_bound};


use std::sync::Arc;

use rtdb_value::schema::{Framed, Schema};
use rtdb_history::{
    Entry, Register, RegisterSet, Section,
    admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory},
    lineage::{ForkMaterialized, ForkPinned, ForkReleased, Restored, fork_pins::ForkPins},
};
use crate::{
    census::{CensusFold, CensusHostRegister, LiveRows},
    sections::{
        CatalogPublish, FlushCut, HistoryFloorRaised, HistoryPin, HistoryPinReleased, HistoryPinRequestRefused, HistoryPinRejected, HistoryWindow, Punctured, Removed,
        KeyedRowAddress, RootCovered, RootPublish, RowAddresses, SketchesDropped, TxBatch,
    },
};
use rtdb_format::log_record::{ContinuingRecord as Record, reservation::ReservationRecord};
use rtdb_value::{
    coord::{Cut, TimedCut, Version},
    error::{Anomaly, Result},
    id::TableRef,
    lapse::WitnessedLower,
    timestamp::Timestamp,
};
use crate::meta::BranchTable;
use lineage_mask::LineageMask;
use event_listener::Event;
use parking_lot::RwLock;

/// The read-relevant registers of a database's head, folded first in every entry (Pass B §3.4): the head cut and
/// witness, lineage, definitions, retention, admitted schemas, erasure and catalog, and the live rows its census
/// counts.
/// Each register is the one the writer's fold installs, folded by the same register operations, and snapshots as its
/// own protobuf section.
///
/// The head holds registers only: the rows an installed head reads ([`crate::IndexRows`]) sit beside it in
/// [`crate::HeadState`], so a holder whose registers run ahead of the installed rows holds a rowless head at its own cut.
#[derive(Clone, Debug)]
pub struct IndexHead {
    pub(crate) cut: TimedCut,
    pub(crate) witness: HeadWitness,
    pub(crate) lineage: Lineage,
    pub(crate) definitions: Definitions,
    pub(crate) retention: Retention,
    pub(crate) admitted: AdmittedSchemas,
    pub(crate) erasure: Erasure,
    pub(crate) grouped_expiry_carries: GroupedExpiryCarries,
    pub(crate) text_epochs: TextEpochs,
    pub(crate) row_addresses: RowAddressHistory,
    pub(crate) staging: StagingRoot,
    pub(crate) catalog: CatalogHead,
    /// The purge frontier of each closed unit this owner logged a K11 completion of (R60 RE5(a)); empty at N = 1.
    pub(crate) generation_floors: GenerationFloorSection,
    pub(crate) global_generations: GlobalGenerations,
    owner_counters: OwnerCounterSnapshot,
    custody_edep: CustodyEdepHistory,
    pub(crate) revocations: PrincipalRevocationCheckpoint,
    pub(crate) fence_floors: FenceFloors,
    /// The versioning of this owner's kept-count carries (SHARD-v2 R60 P1 K2); empty at N = 1.
    pub(crate) live: LiveRows,
    pub(crate) limits: crate::meta::HeadLimits,
    /// The monotonic structural epochs and the bounded history of their advances (spec/writer.allium).
    pub(crate) structural_epochs: StructuralEpochHistory,
    /// The newest version whose record can have changed an answer, RTDB's own expiry sweeps aside.
    pub(crate) decided_through: DecidedThrough,
    /// Whether the index tables hold an entry for every inherited row.
    pub(crate) index_rows: IndexRows,
    /// Compact per-table hierarchical cold manifest summaries (spec/catalog.allium).
    pub(crate) cold_index: ColdArchiveIndex,
    /// Durable MVCC manifest of native `RTDBTS04` instant-series blocks and roaring retraction deltas.
    pub(crate) instant_series: InstantSeriesManifest,
}

#[derive(Clone, Debug)]
pub struct Head<R: RegisterSet<IndexHead>> {
    pub(crate) index: Arc<IndexHead>,
    pub(crate) rest: R,
}

enum IndexFamily {
    SchemaAdmitted(SchemaAdmitted),
    ForkPinned(ForkPinned),
    ForkReleased(ForkReleased),
    ForkMaterialized(ForkMaterialized),
    Restored(Restored),
    HistoryPin(HistoryPin),
    HistoryPinReleased(HistoryPinReleased),
    HistoryPinRequestRefused(HistoryPinRequestRefused),
    HistoryPinRejected(HistoryPinRejected),
    HistoryWindow(HistoryWindow),
    HistoryFloorRaised(HistoryFloorRaised),
    Punctured(Punctured),
    LineageMask(LineageMask),
    CatalogPublish(CatalogPublish),
    RootPublish(RootPublish),
    RootCovered,
    Removed(Removed),
    FlushCut(FlushCut),
    SketchesDropped(SketchesDropped),
    WriteAdmission,
    DecisionBinding,
    RowAddresses(RowAddresses),
    TableDefinitions(TableDefinitions),
    ScopedHoldEdit(ScopedHoldEdit),
    StagingRootEdit(StagingRootEdit),
    TextSamplePublished(TextSamplePublished),
    SetGlobals(SetGlobals),
    OwnerCounterEdit(OwnerCounterEdit),
    CustodyEdep(CustodyEdep),
    FenceEdits(FenceEdits),
    FencesEnrolled(FencesEnrolled),
    InstantSeriesDelta(InstantSeriesDelta),
    }

impl IndexFamily {
    fn decode_lineage_retention(family: SectionFamily, section: &Section) -> Result<Option<Self>> {
        match family {
            SectionFamily::SchemaAdmitted => Ok(Some(Self::SchemaAdmitted(section.decode()?))),
            SectionFamily::ForkPinned => Ok(Some(Self::ForkPinned(section.decode()?))),
            SectionFamily::ForkReleased => Ok(Some(Self::ForkReleased(section.decode()?))),
            SectionFamily::ForkMaterialized => Ok(Some(Self::ForkMaterialized(section.decode()?))),
            SectionFamily::Restored => Ok(Some(Self::Restored(section.decode()?))),
            SectionFamily::HistoryPin => Ok(Some(Self::HistoryPin(section.decode()?))),
            SectionFamily::HistoryPinReleased => Ok(Some(Self::HistoryPinReleased(section.decode()?))),
            _ => Ok(None),
        }
    }

    fn decode_history_catalog(family: SectionFamily, section: &Section) -> Result<Option<Self>> {
        match family {
            SectionFamily::HistoryPinRequestRefused => Ok(Some(Self::HistoryPinRequestRefused(section.decode()?))),
            SectionFamily::HistoryPinRejected => Ok(Some(Self::HistoryPinRejected(section.decode()?))),
            SectionFamily::HistoryWindow => Ok(Some(Self::HistoryWindow(section.decode()?))),
            SectionFamily::HistoryFloorRaised => Ok(Some(Self::HistoryFloorRaised(section.decode()?))),
            SectionFamily::Punctured => Ok(Some(Self::Punctured(section.decode()?))),
            SectionFamily::LineageMask => Ok(Some(Self::LineageMask(section.decode()?))),
            SectionFamily::CatalogPublish => Ok(Some(Self::CatalogPublish(section.decode()?))),
            SectionFamily::RootPublish => Ok(Some(Self::RootPublish(section.decode()?))),
            _ => Ok(None),
        }
    }

    fn decode_evidence_definitions(family: SectionFamily, section: &Section) -> Result<Option<Self>> {
        match family {
            SectionFamily::RootCovered => { section.decode::<RootCovered>()?; Ok(Some(Self::RootCovered)) }
            SectionFamily::Removed => Ok(Some(Self::Removed(section.decode()?))),
            SectionFamily::FlushCut => Ok(Some(Self::FlushCut(section.decode()?))),
            SectionFamily::SketchesDropped => Ok(Some(Self::SketchesDropped(section.decode()?))),
            SectionFamily::EventAdmission => { section.decode::<EventAdmission>()?; Ok(Some(Self::WriteAdmission)) }
            SectionFamily::DecisionBinding => { section.decode::<DecisionBinding>()?; Ok(Some(Self::DecisionBinding)) }
            SectionFamily::RowAddresses => Ok(Some(Self::RowAddresses(section.decode()?))),
            _ => Ok(None),
        }
    }

    fn decode_staging_state(family: SectionFamily, section: &Section) -> Result<Option<Self>> {
        match family {
            SectionFamily::TableDefinitions => Ok(Some(Self::TableDefinitions(section.decode()?))),
            SectionFamily::ScopedHoldEdit => Ok(Some(Self::ScopedHoldEdit(section.decode()?))),
            SectionFamily::StagingRootEdit => Ok(Some(Self::StagingRootEdit(section.decode()?))),
            SectionFamily::TextSamplePublished => Ok(Some(Self::TextSamplePublished(section.decode()?))),
            SectionFamily::SetGlobals => Ok(Some(Self::SetGlobals(section.decode()?))),
            SectionFamily::OwnerCounterEdit => Ok(Some(Self::OwnerCounterEdit(section.decode()?))),
            _ => Ok(None),
        }
    }

    fn decode_custody_series(family: SectionFamily, section: &Section) -> Result<Option<Self>> {
        match family {
            SectionFamily::CustodyEdep => Ok(Some(Self::CustodyEdep(section.decode()?))),
            SectionFamily::FenceEdits => Ok(Some(Self::FenceEdits(section.decode()?))),
            SectionFamily::FencesEnrolled => Ok(Some(Self::FencesEnrolled(section.decode()?))),
            SectionFamily::InstantSeriesDelta => Ok(Some(Self::InstantSeriesDelta(section.decode()?))),
            _ => Ok(None),
        }
    }

    fn decode(section: &Section) -> Result<Option<Self>> {
        let Some(family) = SectionFamily::of(section.family()) else { return Ok(None) };
        if let Some(record) = Self::decode_lineage_retention(family, section)? { return Ok(Some(record)); }
        if let Some(record) = Self::decode_history_catalog(family, section)? { return Ok(Some(record)); }
        if let Some(record) = Self::decode_evidence_definitions(family, section)? { return Ok(Some(record)); }
        if let Some(record) = Self::decode_staging_state(family, section)? { return Ok(Some(record)); }
        Self::decode_custody_series(family, section)
    }
}

fn foreign_basis() -> Anomaly {
    Anomaly::from_code(crate::errors::FOREIGN_BASIS, "The basis belongs to another database id")
}

/// Checks that `basis` lies on the line of `database`, for a caller that holds no head of it.
pub fn require_database(database: [u8; 16], basis: Cut) -> Result<()> {
    match named_cut::place(Cut::new(database, 0), basis) {
        Place::Foreign => Err(foreign_basis()),
        Place::Ahead | Place::Folded => Ok(()),
    }
}

impl IndexHead {
    const FAMILIES: &[&str] = &[
        SchemaAdmitted::NAME,
        ForkPinned::NAME,
        ForkReleased::NAME,
        ForkMaterialized::NAME,
        Restored::NAME,
        HistoryPin::NAME,
        HistoryPinReleased::NAME,
        HistoryPinRequestRefused::NAME,
        HistoryPinRejected::NAME,
        HistoryWindow::NAME,
        HistoryFloorRaised::NAME,
        Punctured::NAME,
        LineageMask::NAME,
        CatalogPublish::NAME,
        RootPublish::NAME,
        RootCovered::NAME,
        Removed::NAME,
        FlushCut::NAME,
        SketchesDropped::NAME,
        TxBatch::NAME,
        EventAdmission::NAME,
        DecisionBinding::NAME,
        RowAddresses::NAME,
        TableDefinitions::NAME,
        ScopedHoldEdit::NAME,
        StagingRootEdit::NAME,
        TextSamplePublished::NAME,
        SetGlobals::NAME,
        OwnerCounterEdit::NAME,
        FenceEdits::NAME,
        FencesEnrolled::NAME,
        InstantSeriesDelta::NAME,
    ];
    /// The section families the index folds from a log entry.
    pub fn families() -> &'static [&'static str] { Self::FAMILIES }

    const SNAPSHOTS: &[&str] = &[
        HeadCut::NAME,
        <AdmittedSchemas as Register<SchemaInventory>>::SNAPSHOT,
        HeadWitness::NAME,
        Lineage::NAME,
        Definitions::NAME,
        Retention::NAME,
        Erasure::NAME,
        GroupedExpiryCarries::NAME,
        TextEpochs::NAME,
        RowAddressHistory::NAME,
        CatalogHead::NAME,
        LiveRows::NAME,
        StagingRoot::NAME,
        GenerationFloorSection::NAME,
        FenceFloors::NAME,
        PrincipalRevocationCheckpoint::NAME,
        GlobalGenerations::NAME,
        OwnerCounterSnapshot::NAME,
        CustodyEdepHistory::NAME,
        StructuralEpochHistory::NAME,
        DecidedThrough::NAME,
        IndexRows::NAME,
        ColdArchiveIndex::NAME,
        InstantSeriesManifest::NAME,
    ];

    /// The register snapshots that carry names (table and index names, table definitions, history pin names and the
    /// names of kept forks): a root image keeps them on its schema page, the one catalog page that holds names, and
    /// every other snapshot on its top page.
    pub(crate) const NAMED_SNAPSHOTS: &[&str] = &[
        Lineage::NAME,
        Definitions::NAME,
        Retention::NAME,
        RowAddressHistory::NAME,
        GroupedExpiryCarries::NAME,
        ColdArchiveIndex::NAME,
        InstantSeriesManifest::NAME,
    ];

    /// Whether the snapshot section `family` carries names, so a root image keeps it on its schema page.
    #[cfg(test)]
    pub fn is_named_snapshot(family: &str) -> bool { Self::NAMED_SNAPSHOTS.contains(&family) }

    /// The head of a database that has folded nothing.
    pub(crate) fn genesis(cut: TimedCut) -> Self {
        Self {
            cut,
            witness: HeadWitness::default(),
            lineage: Lineage::genesis(cut.basis.database_id()),
            definitions: Definitions::default(),
            retention: Retention::default(),
            admitted: AdmittedSchemas::default(),
            erasure: Erasure::default(),
            grouped_expiry_carries: GroupedExpiryCarries::default(),
            text_epochs: TextEpochs::default(),
            row_addresses: RowAddressHistory::default(),
            staging: StagingRoot::EMPTY,
            catalog: CatalogHead::default(),
            generation_floors: GenerationFloorSection::default(),
            global_generations: GlobalGenerations::default(),
            owner_counters: OwnerCounterSnapshot::default(),
            custody_edep: CustodyEdepHistory::default(),
            fence_floors: FenceFloors::default(),
            revocations: PrincipalRevocationCheckpoint::default(),
            live: LiveRows::default(),
            limits: crate::meta::HeadLimits::default(),
            structural_epochs: StructuralEpochHistory::default(),
            decided_through: DecidedThrough::at(cut.basis.version()),
            index_rows: IndexRows::default(),
            cold_index: ColdArchiveIndex::default(),
            instant_series: InstantSeriesManifest::default(),
        }
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    /// Compact per-table hierarchical cold manifest summaries carried by this head.
    pub fn cold_index(&self) -> &ColdArchiveIndex { &self.cold_index }

    /// Durable MVCC manifest of native `RTDBTS04` instant-series blocks and cut-stamped retraction deltas.
    pub fn instant_series(&self) -> &InstantSeriesManifest { &self.instant_series }

    /// The cold archive root for `table`, if it has any offloaded cold manifests.
    pub fn cold_archive(&self, table: &TableRef) -> Option<&rtdb_catalog::ColdArchiveRoot> {
        self.cold_index.get(table)
    }

    /// The structural epochs at this head.
    pub fn structural_epochs(&self) -> &StructuralEpochs { self.structural_epochs.head() }

    /// The structural epochs in force at `version`, which the caller's head has applied: those at the head for the
    /// head's own version or a later control record's, and those its bounded history kept for an earlier one, refused
    /// `CutRetired` once the history no longer reaches back to it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn structural_epochs_at(&self, version: Version) -> Result<StructuralEpochs> {
        Ok(self.structural_epochs.require_at(version)?.into_owned())
    }

    /// The epochs this head answers a read for, at its own cut and at the earlier ones its history reaches.
    pub fn structural_epoch_view(&self) -> StructuralEpochView {
        StructuralEpochView::new(self.structural_epochs.clone(), self.ancestors().is_empty())
    }

    /// Checks `expected` against the structural epochs at this head ([`StructuralEpochs::check`]). Only an independent
    /// root has a complete local erasure epoch, since an ancestor's mask can change it without a local commit: on a
    /// database with ancestors an expectation of erasure is refused Unsupported, and a hit observes no erasure epoch.
    pub fn check_structural_epochs(&self, expected: &EpochExpectation) -> std::result::Result<(), EpochRefusal> {
        self.structural_epochs.head().require(expected, self.ancestors().is_empty())
    }

    /// Advances the structural epochs `mask` names, by a change committed at this head's version.
    pub(crate) fn advance_structural_epochs(&mut self, mask: StructuralMask) {
        self.structural_epochs.advance(self.cut.basis.version(), mask);
    }

    pub fn row_addresses(&self, versions: std::ops::RangeInclusive<rtdb_value::coord::Version>)
        -> impl Iterator<Item = &RowAddresses>
    {
        self.row_addresses.range(versions)
    }

    /// Ordered point routes in a certified owner window, before reader authorization or image materialization.
    pub fn keyed_row_addresses(
        &self, table: &TableRef, place: rtdb_value::id::Iid, range: rtdb_domain::cell::KeyHashRange,
        key: &rtdb_typed::changes::KeySelector,
        first: std::ops::Bound<(Version, [u8; 32])>, through: Version,
    ) -> impl Iterator<Item = (Version, &KeyedRowAddress)> {
        self.row_addresses.keyed(table, place, key, range, first, through)
    }

    /// Ordered point routes after each constituent frontier, through the exact final receipt or complete cut.
    pub fn keyed_lane_row_addresses(
        &self, table: &TableRef, place: rtdb_value::id::Iid,
        key: &rtdb_typed::changes::KeySelector,
        windows: impl IntoIterator<Item = (rtdb_domain::cell::KeyHashRange, std::ops::Bound<(Version, [u8; 32])>)>,
        through: rtdb_typed::changes::WriterChangeCursor,
    ) -> impl Iterator<Item = (Version, &KeyedRowAddress)> {
        self.row_addresses.keyed_windows(table, place, key, windows, through)
    }

    /// An exact event bound must still be owed in its own window, and a complete cut must cover owed work.
    pub fn contains_keyed_firing_cursor(
        &self, table: &TableRef, place: rtdb_value::id::Iid, key: &rtdb_typed::changes::KeySelector,
        lane: &rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>,
        through: rtdb_typed::changes::WriterChangeCursor,
    ) -> bool {
        self.row_addresses.contains_firing_cursor(table, place, key, lane, through)
    }

    /// One owner receipt proving a successor lane has work after its own frontiers: the newest owed posting the lane
    /// has not retired.
    pub fn newest_keyed_lane_row_address(
        &self, table: &TableRef, place: rtdb_value::id::Iid,
        key: &rtdb_typed::changes::KeySelector,
        lane: &rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>,
        through: Version,
    ) -> Option<(Version, &KeyedRowAddress)> {
        use rtdb_typed::changes::WriterChangeCursor;
        let windows = lane.windows().map(|(range, after)| (range, after.unconsumed()));
        self.row_addresses.newest_keyed(table, place, key, windows, through,
            |at, receipt| lane.is_retired(WriterChangeCursor::event(at, receipt)))
    }

    /// The newest commit in `(after, through]` with an erase of a row of `place` that names no lane of `key`.
    ///
    /// The row's route leaves the column out where the images that the erase took held more than one value. The record that
    /// reflects an ancestor's erase signs nothing, so it counts for each place.
    pub fn newest_unnamed_erase(
        &self, table: &TableRef, place: rtdb_value::id::Iid, key: &rtdb_typed::changes::KeySelector, after: Version, through: Version,
    ) -> Option<Version> {
        let reflected = self.erasure.last_reflection().filter(|at| history_step::reflection_in_window(at.0, after.0, through.0));
        self.row_addresses.newest_unnamed_erase(table, place, key, after, through).max(reflected)
    }

    /// What a lane has to do after its frontier: the newest change it owes, or else an erase that names no lane. `observed` is
    /// the newest commit that the lane's wake has observed. An erase wakes every lane that it can end, so none is owed above it.
    pub fn newest_lane_work(
        &self, table: &TableRef, place: rtdb_value::id::Iid, key: &rtdb_typed::changes::KeySelector,
        lane: &rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>, observed: Version, through: Version,
    ) -> Result<Option<rtdb_typed::changes::lanes::LaneWork<rtdb_typed::changes::WriterChangeCursor>>> {
        use rtdb_typed::changes::{WriterChangeCursor, lanes::LaneWork};
        use rtdb_value::error::{IncorrectKind, Kind};

        let Some((version, posting)) = self.newest_keyed_lane_row_address(table, place, key, lane, through) else {
            let after = lane.retained_after().version();
            return Ok(self.newest_unnamed_erase(table, place, key, after, through.min(observed)).map(LaneWork::Erase));
        };
        let hash = posting.coordinate(key).ok_or_else(|| Anomaly::from_code(Kind::Incorrect(IncorrectKind::UnindexedTx).code(),
            "A keyed posting lacks its enrolled coordinate"))?;
        Ok(Some(LaneWork::Change(hash, WriterChangeCursor::event(version, posting.writer_receipt))))
    }

    /// The first version from which every commit of this line signed the addresses of its rows, once the schema is admitted.
    pub fn addresses_signed_from(&self) -> Option<Version> { self.row_addresses.signed_from() }

    /// What the signed addresses at or after `first` say about the rows that changed there. Each commit of a transaction
    /// signs its rows, an own erase among them. The record that reflects an ancestor's erase does not, and the erasure
    /// register names its version. A new kind of record that changes rows signs their addresses or is named here.
    pub fn address_coverage(&self, first: Version) -> AddressCoverage {
        signed_line::coverage(
            self.row_addresses.signed_from().map(|from| from.0), self.erasure.last_reflection().map(|at| at.0), first.0,
        )
    }

    fn admits_row_addresses(&self) -> bool {
        self.admitted.schemas().any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID)
    }

    /// Admits `admission` after the transaction at `head`. The writer signs the addresses of every later commit once their
    /// schema is admitted, and signed none before, so this is where the signed line starts.
    pub(crate) fn admit_schemas(&mut self, admission: SchemaAdmitted, inventory: &SchemaInventory, head: Version) -> Result<()> {
        let signs = self.admits_row_addresses();
        self.admitted = self.admitted.apply(admission, inventory)?;
        if !signs && self.admits_row_addresses() {
            self.row_addresses = RowAddressHistory::begun(head, self.inherited_version())?;
        }
        Ok(())
    }

    /// The version of the parent's line that this one inherits, zero for a line of its own.
    fn inherited_version(&self) -> Version {
        self.lineage.ancestors().first().map_or(Version(0), |parent| Version(parent.forked_at))
    }

    fn record_row_addresses(&mut self, record: RowAddresses) -> Result<()> {
        if record.version().0 != self.cut.basis.position() || record.database() != self.cut.basis.database_id() {
            return Err(invalid("A row addresses section names another commit than its own"));
        }
        if !self.row_addresses.covers(record.version()) {
            return Err(invalid("A commit signs its row addresses before their schema is admitted"));
        }
        self.row_addresses.record(record);
        Ok(())
    }

    /// The live rows this head's census counts, as its fold driver last installed them.
    pub fn live(&self) -> &LiveRows { &self.live }

    /// The newest keeper-witnessed lower bound on now this head has folded.
    pub fn witnessed_lo(&self) -> Option<Timestamp> { self.witness.0 }

    /// [`Self::witnessed_lo`] as the bound that ends a claim. It was widened once before it was folded.
    pub fn witnessed_lower(&self) -> Option<WitnessedLower> { self.witness.0.map(WitnessedLower::from_persisted_widened) }

    pub fn admitted(&self) -> &AdmittedSchemas { &self.admitted }

    pub fn fork_pins(&self) -> &ForkPins { &self.lineage.fork_pins }

    pub fn fork_caps(&self) -> &[rtdb_catalog::ForkCap] { self.lineage.fork_caps() }

    pub fn fork_depth(&self) -> u32 { self.lineage.fork_depth() }

    pub fn restores(&self) -> &[Restore] { self.lineage.restores() }

    pub fn last_restore_marker(&self) -> Option<u64> { self.lineage.last_restore_marker() }

    pub fn history_window(&self) -> std::time::Duration { self.retention.history_window() }

    pub fn history_pin(&self, name: &str) -> Option<HistoryPinState> { self.retention.pins.get(name).copied() }

    pub fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64> { self.erasure.applied_erase_mask(ancestor) }

    pub fn catalog(&self) -> &CatalogHead { &self.catalog }


    /// The cut that a definition lookup at `basis` reads at.
    pub(crate) fn lookup_basis(&self, basis: Cut) -> Cut { named_cut::reads_at(self.cut.basis, basis) }

    /// Checks that `basis` lies on the line of this database, at any version.
    pub fn require_database_id(&self, basis: Cut) -> Result<()> { require_database(self.cut.basis.database_id(), basis) }

    /// Checks that `basis` names an applied version of this database; batch times live in `rtdb$batches`.
    pub fn require_applied(&self, basis: Cut) -> Result<()> {
        match named_cut::place(self.cut.basis, basis) {
            Place::Foreign => Err(foreign_basis()),
            Place::Ahead =>
                Err(Anomaly::from_code(crate::errors::UNKNOWN_BASIS, "The database has no transaction at this basis")),
            Place::Folded => Ok(()),
        }
    }

    /// The live definition of `table` at the head.
    pub fn table(&self, table: &TableRef) -> Option<&BranchTable> {
        self.definitions.definition(table, self.lookup_basis(self.cut.basis)).filter(|definition| !definition.dropped)
    }

    /// The definition of `table` as of `basis`.
    pub fn definition(&self, table: &TableRef, basis: Cut) -> Option<&BranchTable> {
        self.definitions.definition(table, self.lookup_basis(basis))
    }

    /// Presence identifies a member-coordinate definition at the selected cut.
    pub fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> { self.definitions.definition_at(table, time) }

    pub fn tables(&self, basis: Cut) -> impl Iterator<Item = (&TableRef, &BranchTable)> { self.definitions.tables(self.lookup_basis(basis)) }

    pub fn defined_at(&self, table: &TableRef) -> Option<Cut> { self.definitions.defined_at(table) }

    pub fn changed_tables_after(&self, after: rtdb_value::coord::Version) -> impl Iterator<Item = &TableRef> {
        let definitions = history_step::changed_tables_eligible(self.changed_catalog().map(|cut| cut.version().0), after.0);
        definitions.then_some(&self.definitions.tables).into_iter().flat_map(|tables| tables.iter())
            .filter_map(move |(table, history)| history.last().is_some_and(|entry| entry.basis.version() > after).then_some(table))
    }

    /// The held definitions of `table`, oldest first, each with the commit that set it. A drop sets one too.
    pub fn definition_history(&self, table: &TableRef) -> impl Iterator<Item = (rtdb_value::coord::Version, &BranchTable)> {
        self.definitions.tables.get(table).into_iter().flat_map(|history| history.iter())
            .map(|defined| (defined.basis.version(), &defined.definition))
    }

    pub fn changed_catalog(&self) -> Option<Cut> { self.definitions.changed_catalog() }

    pub fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64> {
        self.definitions.group_count_epoch(table, constraint)
    }

    pub fn has_visibility_history(&self) -> bool { self.definitions.has_visibility_history() }

    /// Whether the live definition of `table` at the head declares an index an accelerator answers from: an ordered
    /// index, or a ranked one (search, spatial or vector).
    pub fn declares_accelerators(&self, table: &TableRef) -> bool {
        self.table(table).is_some_and(|definition| {
            history_step::declares_any_accelerator(definition.indexes.is_empty(), definition.side_indexes.is_empty())
        })
    }

    pub fn lineage_id(&self) -> rtdb_keys::names::LineageId { self.lineage.id() }

    pub fn ancestors(&self) -> &[rtdb_fold_core::ancestry::Ancestor] { self.lineage.ancestors() }

    pub fn birth_edge(&self) -> Option<rtdb_catalog::publish::ForkEdge> { self.lineage.birth_edge() }

    pub fn fork_edge(&self) -> Option<rtdb_catalog::publish::ForkEdge> { self.lineage.edge() }

    pub fn succeeds_loss(&self) -> Option<[u8; 16]> { self.lineage.succeeds_loss() }

    pub fn inherited_cap(&self, capped_at: rtdb_value::coord::Version) -> Option<rtdb_catalog::ForkCap> { self.lineage.inherited_cap(capped_at) }

    #[cfg(test)]
    pub fn kept_name(&self, child: &[u8; 16]) -> Option<&str> { self.lineage.kept_name(child) }

    pub fn restore_coverage(&self, floor: u64) -> RestoreCoverage { self.lineage.restore_coverage(floor) }

    pub fn check_feed_resume(&self, after: u64) -> Result<()> { self.lineage.check_feed_resume(after) }

    pub fn feed_bound(&self, after: u64, upper: u64) -> Result<restore::FeedBound> { self.lineage.feed_bound(after, upper) }

    pub fn feed_restore(&self, after: u64) -> Option<rtdb_history::lineage::RestoreMark> { self.lineage.feed_restore(after) }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fork_pin(&self, child: &[u8; 16]) -> Option<rtdb_history::lineage::fork_pins::PinnedRoot> { self.lineage.fork_pins.fork_pin(child) }

    pub fn readable_window(&self) -> std::time::Duration { self.retention.readable_window() }

    pub fn live_scoped_hold_floor(&self, witnessed: Option<WitnessedLower>) -> Option<Timestamp> {
        self.retention.live_scoped_hold_floor(witnessed)
    }

    pub fn oldest_scoped_hold_basis(&self) -> Option<u64> { self.retention.oldest_scoped_hold_basis() }

    pub fn oldest_scoped_hold_floor(&self) -> Option<Timestamp> { self.retention.oldest_scoped_hold_floor() }

    pub fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&crate::scoped_hold::ScopedHold> { self.retention.scoped_hold(id, owner) }

    pub fn earliest_erase_by(&self, position: u64) -> Option<Timestamp> { self.erasure.earliest_erase_by(position) }

    pub fn erase_by(&self, position: u64) -> rtdb_value::coord::EraseBy { self.erasure.erase_by(position) }

    /// Folds the keeper witness of the entry's header: the bound never falls, and the pins it passes expire.
    fn witness(&mut self, lo: Timestamp) {
        self.witness.witness(lo);
        self.retention.expire_pins(self.witnessed_lower());
    }

    fn fold_lineage_and_window(&mut self, record: IndexFamily) -> Result<Option<IndexFamily>> {
        match record {
            IndexFamily::ForkPinned(record) => {
                self.lineage.fork_pins.pin_fork(record.child.0, record.pin)?;
            }
            IndexFamily::ForkReleased(record) => self.lineage.fork_pins.release_fork(&record.child.0),
            IndexFamily::ForkMaterialized(record) => self.lineage.materialize(record.at.0),
            IndexFamily::HistoryPinReleased(record) => self.retention.release_pin(&record.name, self.witnessed_lower()),
            IndexFamily::HistoryPinRequestRefused(record) => self.retention.refuse_request(&record.request, self.witnessed_lower()),
            IndexFamily::HistoryPinRejected(record) => self.retention.reject_pin(record.0, self.witnessed_lower())?,
            IndexFamily::HistoryWindow(record) => self.retention.set_window(record.micros)?,
            other => return Ok(Some(other)),
        }
        Ok(None)
    }

    fn fold_pin_or_floor(&mut self, record: IndexFamily) -> Result<Option<IndexFamily>> {
        match record {
            IndexFamily::HistoryPin(record) => {
                let position = self.cut.basis.position();
                let (after, original_at) = (record.after.map(|after| after.0), record.original_at.map(|at| at.0));
                let held_from = retention::pin_origin(position, original_at, after, record.cursor_started.is_some())
                    .map_err(invalid_origin)?;
                let pin = HistoryPinState {
                    time: Timestamp(record.time),
                    expires: Timestamp(record.expires),
                    at: Some(held_from),
                    after,
                    cursor_started: record.cursor_started.map(Timestamp),
                    class: record.class,
                    settling: record.settling,
                    account: record.account,
                };
                if pin.cursor_started.is_some() {
                    self.retention.apply_cursor_pin(record.name, pin, position, self.witnessed_lower(), self.limits.pins)?;
                } else {
                    self.retention.apply_pin(record.name, pin, self.witnessed_lower(), self.limits.pins)?;
                }
            }
            IndexFamily::HistoryFloorRaised(record) => {
                self.retention.raise_floor(retention::RaisedFloor {
                    position: record.position.0, time: Timestamp(record.time),
                })?;
                self.row_addresses.trim_below(record.position);
                self.custody_edep.trim_below(record.position);
                self.owner_counters.trim_below(record.position);
                self.erasure.compact_reflections(record.position);
                self.erasure.held_copies.compact(record.position);
                // The read floor can have settled the series above this position already.
                if history_step::series_floor_needs_compact(record.position.0, self.instant_series.retained_floor().0) {
                    self.instant_series.compact_through(record.position)?;
                }
            }
            other => return Ok(Some(other)),
        }
        Ok(None)
    }

    fn fold_lineage_mask(&mut self, record: LineageMask) -> Result<()> {
        // The index-only fold has no ledger reader. It cannot certify a
        // reflected prefix over inline rows without the prepared census.
        if history_step::series_lineage_mask_blocked(self.instant_series.series.is_empty(), self.instant_series.events.is_empty()) {
            return Err(invalid("A series lineage mask requires its opened issuer prefixes"));
        }
        let erases = record.erases.iter().map(|(ancestor, position)| (ancestor.0, position.0)).collect::<Vec<_>>();
        self.erasure.record_lineage_masks(self.cut.basis.version(), &erases);
        self.text_epochs = TextEpochs::default();
        if !erases.is_empty() {
            self.advance_structural_epochs(StructuralMask::ERASURE_ONLY);
        }
        Ok(())
    }

    fn fold_catalog_and_masks(&mut self, record: IndexFamily, previous: TimedCut, inventory: &SchemaInventory) -> Result<Option<IndexFamily>> {
        match record {
            IndexFamily::SchemaAdmitted(record) => self.admit_schemas(record, inventory, previous.basis.version())?,
            IndexFamily::Restored(record) => self.restore(record, previous)?,
            IndexFamily::Punctured(record) => self.catalog.puncture(record),
            IndexFamily::LineageMask(record) => self.fold_lineage_mask(record)?,
            IndexFamily::RowAddresses(record) => self.record_row_addresses(record)?,
            IndexFamily::FlushCut(cut) => self.catalog.flush_cut(cut),
            other => return Ok(Some(other)),
        }
        Ok(None)
    }

    fn fold_text_sample(&mut self, sample: TextSamplePublished) -> Result<()> {
        // The anchor's sample of a shared place (SHARD-v2 R57 §3.1): its history advanced exactly as the anchor published it.
        let visibility = rtdb_value::scope::ScopeTagColumn::builtin(&sample.key.table)
            .or_else(|| self.table(&sample.key.table)?.visibility.as_ref()).map(|visibility| visibility.column.clone());
        self.text_epochs.publish_sample(&sample, visibility.as_deref())
    }

    fn fold_staging_and_text(&mut self, record: IndexFamily, previous: TimedCut) -> Result<Option<IndexFamily>> {
        match record {
            IndexFamily::StagingRootEdit(edit) => {
                let at = edit.decision_time();
                if at.is_some_and(|at| at < self.live.moment_time().max(previous.system_time)) {
                    return Err(invalid("The staged-publication decision time regressed"));
                }
                self.staging = edit.apply(&self.staging)?;
                if let Some(at) = at {
                    self.live.census_mut().advance_moment_time(at);
                }
            }
            IndexFamily::TextSamplePublished(sample) => self.fold_text_sample(sample)?,
            other => return Ok(Some(other)),
        }
        Ok(None)
    }

    fn fold_definitions_and_staging(&mut self, record: IndexFamily) -> Result<Option<IndexFamily>> {
        match record {
            IndexFamily::CatalogPublish(_) | IndexFamily::Removed(_) | IndexFamily::SketchesDropped(_)
            | IndexFamily::WriteAdmission | IndexFamily::DecisionBinding | IndexFamily::RootCovered => {}
            IndexFamily::RootPublish(root) => self.catalog.root_published(root),
            IndexFamily::TableDefinitions(TableDefinitions { floor, defines }) => {
                self.fold_table_definitions(defines, floor)?;
            }
            IndexFamily::ScopedHoldEdit(edit) => self.retention.hold_scoped(&edit),
            other => return Ok(Some(other)),
        }
        Ok(None)
    }

    fn fold_counters_and_series(&mut self, record: IndexFamily, inventory: &SchemaInventory) -> Result<()> {
        match record {
            // An owner's log of a K11 completion (R60 RE5(a)): each unit it names is purged through the version it landed at.
            IndexFamily::SetGlobals(change) => {
                self.admitted = change.admit(&self.admitted, inventory)?;
                self.global_generations.fold(&change, self.cut.basis.version())?;
            }
            IndexFamily::OwnerCounterEdit(edit) => {
                self.admitted = edit.admit(&self.admitted, inventory)?;
                self.owner_counters.fold(&edit, self.cut.system_time, self.cut.basis.version())?;
            }
            IndexFamily::CustodyEdep(stamp) => self.fold_custody_edep(&stamp, inventory)?,
            IndexFamily::FenceEdits(edits) => {
                self.fence_floors.0 = edits.fold(&self.fence_floors.0, self.cut.basis.version())?.register;
            }
            IndexFamily::FencesEnrolled(enrolled) => {
                let incarnation = rtdb_typed::fence::FenceIncarnation {
                    database: self.cut.basis.database,
                    marker: rtdb_value::coord::Version(self.lineage.newest_incarnation()),
                };
                self.fence_floors.0 = enrolled.fold(&self.fence_floors.0, incarnation)?;
            }
            IndexFamily::InstantSeriesDelta(delta) => {
                delta.require_cut(self.cut)?;
                self.admitted = delta.admit(&self.admitted, inventory)?;
                self.instant_series.apply_delta(&delta)?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Routes one read-relevant section to the register that owns it. `previous` is the cut the entry folds over, at
    /// which a restore's lineage check and definition rollback are judged.
    fn fold(&mut self, record: IndexFamily, previous: TimedCut, inventory: &SchemaInventory) -> Result<()> {
        let Some(record) = self.fold_lineage_and_window(record)? else { return Ok(()); };
        let Some(record) = self.fold_pin_or_floor(record)? else { return Ok(()); };
        let Some(record) = self.fold_catalog_and_masks(record, previous, inventory)? else { return Ok(()); };
        let Some(record) = self.fold_definitions_and_staging(record)? else { return Ok(()); };
        let Some(record) = self.fold_staging_and_text(record, previous)? else { return Ok(()); };
        self.fold_counters_and_series(record, inventory)
    }

    fn fold_table_definitions(
        &mut self, defines: impl IntoIterator<Item = (TableRef, BranchTable)>, floor: Timestamp,
    ) -> Result<()> {
        for (table, definition) in defines {
            self.fold_table_definition(table, definition, floor)?;
        }
        Ok(())
    }

    pub(crate) fn fold_table_definition(
        &mut self, table: TableRef, definition: BranchTable, floor: Timestamp,
    ) -> Result<()> {
        let ended = crate::index::sql::ended_text_sections(self.table(&table), &definition);
        let begun = crate::index::sql::begun_text_sections(self.table(&table), &definition, self.cut.system_time.0);
        self.definitions.define(table, definition, self.cut, floor, self.limits.definitions_per_table)?;
        for key in &begun { self.text_epochs.begin(key); }
        for key in &ended { self.text_epochs.begin(key); }
        Ok(())
    }

    /// Home's restore folded into the index registers through the one carry policy [`IndexHead::restore_in_place`] that
    /// [`crate::history::DbHead::restored`] applies, over the head `previous` the entry folds over.
    fn restore(&mut self, record: Restored, previous: TimedCut) -> Result<()> {
        let Restored { cap, marker_commit_micros, position, at, root, kept, scope_change, previous_marker } = record;
        let restore = RestoreRecord {
            position: position.0,
            cap: Timestamp(cap),
            marker_commit: Some(Timestamp(marker_commit_micros)),
            at: self.cut.basis.position(),
            through: at.0,
            root,
            kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
            scope_change,
            previous_marker: previous_marker.map(|marker| marker.0),
        };
        restore.require_goes_back(previous, &self.lineage)?;
        self.restore_in_place(restore, previous.basis)
    }

    fn require_limits(&self) -> Result<()> {
        crate::meta::require_limits(&self.limits, &self.definitions, &self.retention)
    }

    fn push_optional_snapshots_a(&self, sections: &mut Vec<Section>) -> Result<()> {
        let Self { staging, row_addresses, grouped_expiry_carries, global_generations, owner_counters, .. } = self;
        if *staging != StagingRoot::EMPTY {
            sections.push(Framed::encode(staging)?);
        }
        if row_addresses.signed_from().is_some() {
            sections.push(Framed::encode(row_addresses)?);
        }
        if !grouped_expiry_carries.is_empty() {
            sections.push(Framed::encode(grouped_expiry_carries)?);
        }
        if !global_generations.is_empty() {
            sections.push(Framed::encode(global_generations)?);
        }
        if !owner_counters.is_empty() {
            sections.push(Framed::encode(owner_counters)?);
        }
        Ok(())
    }

    fn push_optional_snapshots_b(&self, sections: &mut Vec<Section>) -> Result<()> {
        let Self { custody_edep, generation_floors, revocations, fence_floors, .. } = self;
        if !custody_edep.is_empty() {
            sections.push(Framed::encode(custody_edep)?);
        }
        if !generation_floors.0.is_empty() {
            sections.push(Framed::encode(generation_floors)?);
        }
        if !revocations.is_empty() {
            sections.push(Framed::encode(revocations)?);
        }
        if !fence_floors.0.is_empty() {
            sections.push(Framed::encode(fence_floors)?);
        }
        Ok(())
    }

    fn push_optional_snapshots_c(&self, sections: &mut Vec<Section>) -> Result<()> {
        let Self { structural_epochs, decided_through, index_rows, cold_index, instant_series, .. } = self;
        if *structural_epochs != StructuralEpochHistory::default() {
            sections.push(Framed::encode(structural_epochs)?);
        }
        if decided_through.is_known() {
            sections.push(Framed::encode(decided_through)?);
        }
        if index_rows.is_known() {
            sections.push(Framed::encode(index_rows)?);
        }
        if !cold_index.is_empty() {
            sections.push(Framed::encode(cold_index)?);
        }
        if !instant_series.is_empty() {
            sections.push(Framed::encode(instant_series)?);
        }
        Ok(())
    }

    /// Every register but the limits, which are this process's. A replay is compared with a writer by these sections, so a
    /// register that is missing here would differ unseen.
    fn snapshots(&self) -> Result<Vec<Section>> {
        let Self {
            cut, witness, lineage, definitions, retention, admitted, erasure, grouped_expiry_carries: _, text_epochs,
            row_addresses: _, staging: _, catalog, generation_floors: _, global_generations: _, owner_counters: _,
            custody_edep: _, revocations: _, fence_floors: _, live, limits: _, structural_epochs: _,
            decided_through: _, index_rows: _, cold_index: _, instant_series: _,
        } = self;
        let witness = Framed::encode(witness)?;
        let lineage = Framed::encode(lineage)?;
        let erasure = Framed::encode(erasure)?;
        let mut sections = vec![
            Framed::encode(&HeadCut::anchored(*cut, witness.bytes(), lineage.bytes(), erasure.bytes()))?,
            admitted.section()?,
            witness,
            lineage,
            Framed::encode(definitions)?,
            Framed::encode(retention)?,
            erasure,
            Framed::encode(text_epochs)?,
            Framed::encode(catalog)?,
            Framed::encode(live)?,
        ];
        self.push_optional_snapshots_a(&mut sections)?;
        self.push_optional_snapshots_b(&mut sections)?;
        self.push_optional_snapshots_c(&mut sections)?;
        Ok(sections)
    }

    /// Reads the checkpoint's schema admissions before interpreting its other sections.
    pub(crate) fn checkpoint_admissions(snapshots: &Entry, inventory: &SchemaInventory) -> Result<AdmittedSchemas> {
        let name = <AdmittedSchemas as Register<SchemaInventory>>::SNAPSHOT;
        let admitted_snapshot = snapshots.section(name).ok_or_else(|| invalid("The admitted-schema snapshot is absent"))?;
        AdmittedSchemas::restore(admitted_snapshot, inventory)
    }

    fn restore_anchored_sections(
        snapshots: &Entry,
        admitted: &AdmittedSchemas,
    ) -> Result<(TimedCut, Erasure, TextEpochs)> {
        let anchor: HeadCut = snapshot(snapshots)?;
        let cut = anchor.0;
        let witness = snapshots.section(HeadWitness::NAME).ok_or_else(|| invalid("Missing head witness snapshot"))?;
        let section = snapshots.section(Lineage::NAME).ok_or_else(|| invalid("Missing lineage snapshot"))?;
        let erase_section = snapshots.section(Erasure::NAME).ok_or_else(|| invalid("Missing erasure snapshot"))?;
        if HeadCut::anchored(cut, witness.bytes(), section.bytes(), erase_section.bytes()) != anchor {
            return Err(invalid("The witness, lineage or erasure snapshot differs from the history bound to the head cut"));
        }
        let erasure: Erasure = snapshot(snapshots)?;
        if erasure.last_erase() > cut.basis.position() {
            return Err(invalid("The erasure snapshot extends beyond the recorded head"));
        }
        let text_epochs: TextEpochs = match snapshots.decode_section()? {
            Some(epochs) => epochs,
            None if admitted.schemas().all(|(family, _)| family != TextEpochs::NAME) => TextEpochs::default(),
            None => return Err(invalid("The admitted text statistics snapshot is absent")),
        };
        text_epochs.validate(cut.basis.version())?;
        Ok((cut, erasure, text_epochs))
    }

    fn restore_admitted_registers(
        snapshots: &Entry,
        cut: TimedCut,
        admitted: &AdmittedSchemas,
    ) -> Result<(GroupedExpiryCarries, CustodyEdepHistory, OwnerCounterSnapshot, GlobalGenerations)> {
        let grouped_expiry_carries = match snapshots.decode_section::<GroupedExpiryCarries>()? {
            Some(carries) => {
                carries.validate(cut)?;
                carries
            }
            None => GroupedExpiryCarries::default(),
        };
        let custody_edep: CustodyEdepHistory = optional_snapshot(snapshots)?;
        if !custody_edep.is_empty() {
            require_admitted_family::<CustodyEdepHistory>(admitted)?;
            require_admitted_family::<CustodyEdep>(admitted)?;
        }
        let owner_counters: OwnerCounterSnapshot = optional_snapshot(snapshots)?;
        owner_counters.require_through(cut.basis.version())?;
        if !owner_counters.is_empty() {
            require_admitted_family::<OwnerCounterSnapshot>(admitted)?;
        }
        let global_generations: GlobalGenerations = optional_snapshot(snapshots)?;
        global_generations.require_through(cut.basis.version())?;
        Ok((grouped_expiry_carries, custody_edep, owner_counters, global_generations))
    }

    fn restore_snapshots(snapshots: &Entry, inventory: &SchemaInventory) -> Result<Self> {
        // The admitted schemas first: a head admitting a schema this build cannot read is refused as behind it, before
        // any snapshot written under that schema is decoded.
        let admitted = Self::checkpoint_admissions(snapshots, inventory)?;
        let (cut, erasure, text_epochs) = Self::restore_anchored_sections(snapshots, &admitted)?;
        let staging = StagingRoot::restore_snapshot(snapshots)?;
        let retention: Retention = snapshot(snapshots)?;
        // An absent section stands for a line that never signed. `validate_checkpoint_history` refuses it on one that did.
        let row_addresses: RowAddressHistory = optional_snapshot(snapshots)?;
        let (grouped_expiry_carries, custody_edep, owner_counters, global_generations) =
            Self::restore_admitted_registers(snapshots, cut, &admitted)?;
        let lineage: Lineage = snapshot(snapshots)?;
        let definitions: Definitions = snapshot(snapshots)?;
        let structural_epochs: StructuralEpochHistory = optional_snapshot(snapshots)?;
        let cold_index: ColdArchiveIndex = optional_snapshot(snapshots)?;
        let instant_series: InstantSeriesManifest = optional_snapshot(snapshots)?;
        instant_series.require_history(
            cut.basis.version(),
            retention.floor_version().0,
            lineage.heritable_undone().into_iter(),
        )?;
        Ok(Self {
            cut,
            witness: snapshot(snapshots)?,
            lineage,
            definitions,
            retention,
            admitted,
            erasure,
            grouped_expiry_carries,
            text_epochs,
            row_addresses,
            staging,
            catalog: snapshot(snapshots)?,
            generation_floors: optional_snapshot(snapshots)?,
            global_generations,
            owner_counters,
            custody_edep,
            fence_floors: optional_snapshot(snapshots)?,
            revocations: optional_snapshot(snapshots)?,
            live: snapshot(snapshots)?,
            limits: crate::meta::HeadLimits::default(),
            structural_epochs,
            decided_through: optional_snapshot(snapshots)?,
            index_rows: optional_snapshot(snapshots)?,
            cold_index,
            instant_series,
        })
    }

    fn validate_checkpoint_history(&self, owner_frontier: Version, routing_generation: Option<u64>) -> Result<()> {
        if !history_step::erasure_within_head(self.erasure.last_erase(), self.cut.basis.position()) {
            return Err(invalid("The erasure snapshot extends beyond the recorded head"));
        }
        let placement = Version(routing_generation.unwrap_or(0));
        let inherited = self.inherited_version();
        let floor = self.retention.floor_version();
        self.row_addresses.validate(self.cut.basis, inherited, floor, placement, self.admits_row_addresses())?;
        if !self.custody_edep.is_empty() {
            let ceiling = history_step::checkpoint_edep_ceiling(
                self.cut.basis.version().0, placement.0, owner_frontier.0, inherited.0,
            );
            self.custody_edep.require_through(Version(ceiling))?;
        }
        Ok(())
    }

}

/// `record` as the section a log entry carries it in, for tests that fold control sections.
#[cfg(test)]
pub(crate) fn control_section<T: Schema>(record: &T) -> Section {
    Framed::encode(record).expect("a test record encodes")
}

/// One register's snapshot section, which a restored head requires.
fn invalid_origin(_: retention::BadOrigin) -> Anomaly { invalid("A history pin renewal names an invalid original position") }

fn snapshot<T: Schema>(snapshots: &Entry) -> Result<T> {
    snapshots.decode_section()?.ok_or_else(|| invalid(format!("The {} snapshot is absent", T::NAME)))
}

fn optional_snapshot<T: Schema + Default>(snapshots: &Entry) -> Result<T> {
    Ok(match snapshots.decode_section()? {
        Some(value) => value,
        None => T::default(),
    })
}

fn require_admitted_family<T: Schema>(admitted: &AdmittedSchemas) -> Result<()> {
    if admitted.schemas().any(|entry| entry == (T::NAME, T::ID)) {
        Ok(())
    } else {
        Err(rtdb_value::schema::behind_schema(T::NAME, T::ID))
    }
}

/// The host-root tuple of control registers folded outside [`IndexHead`] (Pass B §3.4, TB-30): the census (pass D), the SHARD-v1 placement map and the base reservation journal.
#[derive(Clone, Debug, Default)]
pub struct HostRegisters(CensusHostRegister, ReservationRegister);

impl PartialEq for HostRegisters {
    fn eq(&self, other: &Self) -> bool {
        history_step::host_registers_equal(self.0 == other.0, self.1 == other.1)
    }
}

impl Eq for HostRegisters {}

impl RegisterSet<IndexHead> for HostRegisters {
    fn families() -> Result<std::collections::BTreeSet<&'static str>> {
        <(CensusHostRegister,) as RegisterSet<IndexHead>>::families()
    }

    fn snapshot_families() -> Result<std::collections::BTreeSet<&'static str>> {
        let mut families = <(CensusHostRegister,) as RegisterSet<IndexHead>>::snapshot_families()?;
        families.insert(ReservationSnapshot::NAME);
        Ok(families)
    }

    fn fold(&self, section: &Section, index: &IndexHead) -> Result<Option<Self>> {
        if CensusHostRegister::FAMILIES.contains(&section.family()) {
            Ok(Some(Self(self.0.fold(section, index)?, self.1.clone())))
        } else {
            Ok(None)
        }
    }

    fn snapshots(&self, index: &IndexHead) -> Result<Vec<Section>> {
        self.base_snapshots(index)
    }

    fn restore(snapshots: &Entry, index: &IndexHead) -> Result<Self> {
        Self::open(snapshots, index)
    }
}

impl HostRegisters {
    fn base_snapshots(&self, index: &IndexHead) -> Result<Vec<Section>> {
        let mut sections = vec![self.0.snapshot(index)?];
        sections.extend(self.1.snapshot()?);
        Ok(sections)
    }

    fn open(
        snapshots: &Entry, index: &IndexHead,
    ) -> Result<Self> {
        let (census,) = <(CensusHostRegister,) as RegisterSet<IndexHead>>::restore(snapshots, index)?;
        let reservations = ReservationRegister::restore(snapshots)?;
        // No commit of the parent signed for this line. A filtered birth signs only what follows the version of its root.
        if let Some(edge) = index.lineage.birth_edge() {
            let born = if census.filtered_birth().is_some() { edge.frontier.0 } else { index.inherited_version().0 };
            if index.addresses_signed_from().is_some_and(|from| from.0 <= born) {
                return Err(invalid("The row address checkpoint counts inherited commits as signed"));
            }
        }
        Ok(Self(census, reservations))
    }
}

/// The full folded head generation of a database (Pass B §3.4, TB-30).
pub type DbHead = Head<HostRegisters>;

impl DbHead {
    /// The newest work of a lane in this captured, restored history.
    pub fn newest_lane_work(
        &self, table: &rtdb_value::id::TableRef, place: rtdb_value::id::Iid,
        key: &rtdb_typed::changes::KeySelector,
        lane: &rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>, observed: Version, at: Version,
    ) -> Result<Option<rtdb_typed::changes::lanes::LaneWork<rtdb_typed::changes::WriterChangeCursor>>> {
        let work = self.index().newest_lane_work(table, place, key, lane, observed, at)?;
        if let Some(work) = work { self.check_not_undone(work.version().0)?; }
        Ok(work.or_else(|| self.named_line().lost_work(lane, observed.min(at))))
    }
}

impl Head<HostRegisters> {
    /// The common register sections of a root at this head.
    pub fn base_checkpoint_sections(&self) -> Result<Vec<Section>> {
        let mut sections = self.index.snapshots()?;
        sections.extend(self.rest.base_snapshots(&self.index)?);
        Ok(sections)
    }

    pub(crate) fn open_checkpoint(snapshots: &Entry, inventory: &SchemaInventory, frontier: Version) -> Result<Self> {
        Self::restore_with(snapshots, inventory, frontier, |_| false, |snapshots, index| {
            Ok((HostRegisters::open(snapshots, index)?, None))
        })
    }

    /// The registers that these checkpoint sections record. It lacks the counted rows, which only the reader of a root
    /// image installs, so it counts a later write of such a row twice.
    #[cfg(test)]
    pub(crate) fn restore(snapshots: &Entry, inventory: &SchemaInventory) -> Result<Self> {
        crate::HeadExtension::open(&crate::BaseHead, snapshots, inventory, Version(0))?.with_limits(crate::meta::HeadLimits::default())
    }

    /// Repeats the lazy families the birth root carries in the new log's genesis.
    pub fn inherited_birth_admission(&self) -> Result<Option<SchemaAdmitted>> {
        let mut families = Vec::new();
        if !self.index.custody_edep.is_empty() {
            families.extend([CustodyEdep::NAME, CustodyEdepHistory::NAME]);
        }
        if families.is_empty() {
            return Ok(None);
        }
        self.index.admitted.repeat_for_birth(&families).map(Some)
    }

    /// This head with the structural epochs `mask` names advanced by the record committed at its cut. The leader's
    /// resolve and every replica's apply stage each record through the same call, so leaders and followers advance
    /// alike.
    pub fn with_structural_change(mut self, mask: StructuralMask) -> Self {
        if !mask.is_empty() {
            self.index_mut().advance_structural_epochs(mask);
        }
        self
    }

    /// Applies the same signed address section to the transaction's staged or replayed head.
    pub fn record_row_addresses(&mut self, record: RowAddresses) -> Result<()> {
        Arc::make_mut(&mut self.index).record_row_addresses(record)
    }

    pub fn staging_root(&self) -> &StagingRoot { &self.index.staging }




    pub fn census(&self) -> &CensusHostRegister { &self.rest.0 }

    pub(crate) fn census_mut(&mut self) -> &mut CensusHostRegister { &mut self.rest.0 }

    /// The durable journal of reservation turns, redemptions and restore fences.
    pub fn reservation_register(&self) -> &ReservationRegister { &self.rest.1 }






    /// The census recount hook: this head counting `census`, the live rows its fold driver recounted from the
    /// persisted census pages an entry names (a declaration edit, a lineage mask, a restore) or carried through a
    /// transaction. Refuses a census counted under another declaration than the one in force at the head.
    pub fn with_live(mut self, census: CensusFold) -> Result<Self> {
        if census.aggregate().register() != self.census().register() {
            return Err(crate::census::register_mismatch());
        }
        Arc::make_mut(&mut self.index).live = LiveRows::new(census);
        Ok(self)
    }

    /// Folds the durable reservation event without changing the cut or placement. A conflict decided below the raised floor
    /// or under an incarnation that a restore ended is refused before the book is asked, so the book may drop its receipt.
    pub fn fold_reservation(&self, record: &ReservationRecord) -> Result<Self> {
        let closed = self.floor_version().0.max(self.newest_incarnation());
        let mut next = self.clone();
        next.rest.1 = self.rest.1.folded(record, closed)?;
        Ok(next)
    }






    /// Folds a keeper witness whose lower bound on now is `lo`, carried by a frame the head folds at its cut: the bound
    /// never falls, and the pins it passes expire.
    pub fn witnessed(&self, lo: Timestamp) -> Self {
        let mut next = self.clone();
        Arc::make_mut(&mut next.index).witness(lo);
        next
    }

    /// This head with the keeper bound `held` folded, `None` where it already holds one at least as high.
    pub fn keeping_witness_of(&self, held: &Self) -> Option<Self> {
        self.index.witness.owes(held.index.witness).map(|lo| self.witnessed(lo))
    }

    /// Whether this head refuses every retry key the head `held` refuses as expired.
    pub fn covers_witness_of(&self, held: &Self) -> bool { self.index.witness.covers(held.index.witness) }

    /// Folds one control section, which no transaction carries ([`SectionFamily::is_control`]), logged at `version`. It
    /// routes through the same register operations [`Head::fold`] does, stamped at `version` so a pin records the
    /// version it was logged at, while the head's cut stays at the last transaction it folded: a control entry never
    /// advances the head (spec/history.allium `ControlEntryFoldsAtTheHead`). A refusal, a register cap exceeded
    /// included, leaves this head standing.
    pub fn fold_control(&self, section: &Section, version: u64) -> Result<Self> {
        if !SectionFamily::of(section.family()).is_some_and(SectionFamily::is_control) {
            return Err(invalid(format!("Section family {} is not a control section", section.family())));
        }
        let record = IndexFamily::decode(section)?.ok_or_else(|| invalid("A control section decodes to no index family"))?;
        let mut next = self.clone();
        let index = Arc::make_mut(&mut next.index);
        let cut = index.cut;
        index.cut = TimedCut { basis: Cut::new(cut.basis.database_id(), version), system_time: cut.system_time };
        index.fold(record, cut, &SchemaInventory::default())?;
        index.fold_decided(section.family());
        index.cut = cut;
        index.require_limits()?;
        Ok(next)
    }
}

impl<R: RegisterSet<IndexHead>> Head<R> {
    /// The head at `cut` of a database that has folded nothing into its registers.
    pub fn new(cut: TimedCut, rest: R) -> Result<Self> {
        Self::validate_claims()?;
        Ok(Self { index: Arc::new(IndexHead::genesis(cut)), rest })
    }

    /// This head with the register caps `limits` (G20), which a host sets from its configuration.
    pub fn with_limits(mut self, limits: crate::meta::HeadLimits) -> Result<Self> {
        crate::meta::require_limits(&limits, &self.index.definitions, &self.index.retention)?;
        Arc::make_mut(&mut self.index).limits = limits;
        Ok(self)
    }

    pub fn index(&self) -> &Arc<IndexHead> { &self.index }

    pub fn rest(&self) -> &R { &self.rest }

    fn validate_fold_entry(current: TimedCut, cut: Cut, system_time: Option<Timestamp>, entry: &Entry) -> Result<Timestamp> {
        if !history_step::fold_cut_advances(current.basis.database == cut.database, current.basis.version.0, cut.version.0) {
            return Err(invalid("The entry must advance the version of the same database"));
        }
        // A raw fold cannot interpret the canonical request and branch inside an opaque batch.
        // Application replay must go through the transaction owner before taking a snapshot.
        if entry.any_in(SectionFamily::needs_transaction) || entry.section(GenerationFloorSection::NAME).is_some() {
            return Err(invalid("Transaction edits require typed replay and generation snapshots require restore"));
        }
        if !history_step::fold_edep_valid(entry.section(CustodyEdep::NAME).is_some(), entry.section(Restored::NAME).is_some()) {
            return Err(invalid("An erasure dependency stamp requires one transaction or restore"));
        }
        let system_time = match system_time {
            Some(time) => time,
            None => current.system_time,
        };
        if !history_step::fold_time_nondecreasing(current.system_time.0, system_time.0) {
            return Err(invalid("The entry's system time regressed"));
        }
        Ok(system_time)
    }

    fn fold_entry_sections<'a>(
        index: &mut IndexHead,
        current: TimedCut,
        entry: &'a Entry,
        inventory: &SchemaInventory,
    ) -> Result<Vec<&'a Section>> {
        let mut remaining = Vec::new();
        for section in entry.sections() {
            index.fold_decided(section.family());
            match IndexFamily::decode(section)? {
                Some(record) => index.fold(record, current, inventory)?,
                None => remaining.push(section),
            }
        }
        index.require_limits()?;
        Ok(remaining)
    }

    /// Folds one entry at `cut`: its header's committed `system_time` and keeper `witness` first, then every
    /// read-relevant section into the index registers, then every other section into `rest`, which reads the entry's
    /// index fold as context. A refusal anywhere, a register cap exceeded included, leaves this head standing.
    pub fn fold(
        &self, cut: Cut, system_time: Option<Timestamp>, witness: Option<Timestamp>, entry: &Entry, inventory: &SchemaInventory,
    ) -> Result<Self>
    where R: Clone {
        let current = self.index.cut;
        let system_time = Self::validate_fold_entry(current, cut, system_time, entry)?;
        let mut index = (*self.index).clone();
        index.cut = TimedCut { basis: cut, system_time };
        if let Some(lo) = witness {
            index.witness(lo);
        }
        let remaining = Self::fold_entry_sections(&mut index, current, entry, inventory)?;
        let mut rest = self.rest.clone();
        for section in remaining {
            rest = rest.fold(section, &index)?.ok_or_else(|| invalid(format!(
                "No register claims section family {}", section.family(),
            )))?;
        }
        Ok(Self { index: Arc::new(index), rest })
    }

    pub fn snapshots(&self) -> Result<Entry> {
        let mut sections = self.index.snapshots()?;
        sections.extend(self.rest.snapshots(&self.index)?);
        Entry::new(sections)
    }

    #[cfg(test)]
    fn restore_base(snapshots: &Entry, inventory: &SchemaInventory) -> Result<Self> {
        Self::restore_with(snapshots, inventory, Version(0), |_| false, |snapshots, index| Ok((R::restore(snapshots, index)?, None)))
    }

    fn restore_with(
        snapshots: &Entry, inventory: &SchemaInventory, owner_frontier: Version,
        claims_extension: impl Fn(&str) -> bool,
        restore: impl FnOnce(&Entry, &IndexHead) -> Result<(R, Option<u64>)>,
    ) -> Result<Self> {
        Self::validate_claims()?;
        let rest_families = R::snapshot_families()?;
        ReservationRegister::refuse_retired_snapshot(snapshots)?;
        for section in snapshots.sections() {
            let claimed = history_step::snapshot_family_claimed(
                IndexHead::SNAPSHOTS.contains(&section.family()),
                rest_families.contains(section.family()),
                claims_extension(section.family()),
            );
            if !claimed {
                return Err(rtdb_value::schema::behind_schema(section.family(), section.schema()));
            }
        }
        let index = IndexHead::restore_snapshots(snapshots, inventory)?;
        let (rest, epoch) = restore(snapshots, &index)?;
        index.validate_checkpoint_history(owner_frontier, epoch)?;
        Ok(Self { index: Arc::new(index), rest })
    }

    fn validate_claims() -> Result<()> {
        let families = R::families()?;
        let snapshots = R::snapshot_families()?;
        let dup_families = IndexHead::FAMILIES.iter().any(|family| families.contains(family));
        let dup_snapshots = IndexHead::SNAPSHOTS.iter().any(|family| snapshots.contains(family));
        if !history_step::claims_disjoint(dup_families, dup_snapshots) {
            return Err(invalid("A host register duplicates a claim made by the index"));
        }
        Ok(())
    }
}

pub struct HeadWatch<R: RegisterSet<IndexHead>> {
    publication: Arc<Publication<R>>,
}

pub struct HeadReader<R: RegisterSet<IndexHead>> {
    publication: Arc<Publication<R>>,
}

struct Publication<R: RegisterSet<IndexHead>> {
    state: RwLock<PublishedHead<R>>,
    changed: Event,
}

struct PublishedHead<R: RegisterSet<IndexHead>> {
    head: Arc<Head<R>>,
    closed: bool,
}

impl<R: RegisterSet<IndexHead>> HeadWatch<R> {
    pub fn new(initial: Head<R>) -> Self {
        let state = PublishedHead { head: Arc::new(initial), closed: false };
        let publication = Arc::new(Publication { state: RwLock::new(state), changed: Event::new() });
        Self { publication }
    }

    pub fn head(&self) -> Arc<Head<R>> { Arc::clone(&self.publication.state.read().head) }

    pub fn reader(&self) -> HeadReader<R> { HeadReader { publication: Arc::clone(&self.publication) } }

    pub fn publish(&mut self, head: Head<R>) -> Result<()> {
        {
            let mut state = self.publication.state.write();
            let previous = state.head.index.cut.basis;
            let next = head.index.cut.basis;
            if !history_step::fold_cut_advances(previous.database == next.database, previous.version.0, next.version.0) {
                return Err(invalid("A head publication must advance the version of the same database"));
            }
            state.head = Arc::new(head);
        }
        self.publication.changed.notify(usize::MAX);
        Ok(())
    }
}

impl<R: RegisterSet<IndexHead>> Drop for HeadWatch<R> {
    fn drop(&mut self) {
        self.publication.state.write().closed = true;
        self.publication.changed.notify(usize::MAX);
    }
}

impl<R: RegisterSet<IndexHead>> HeadReader<R> {
    pub fn capture(&self) -> (TimedCut, Arc<IndexHead>) {
        let state = self.publication.state.read();
        let index = &state.head.index;
        (index.cut, Arc::clone(index))
    }

    pub async fn wait_for_cut(&self, cut: Cut) -> Result<(TimedCut, Arc<IndexHead>)> {
        loop {
            let changed = self.publication.changed.listen();
            {
                let state = self.publication.state.read();
                let index = &state.head.index;
                match history_step::wait_cut_verdict(
                    index.cut.basis.database == cut.database,
                    index.cut.basis.version.0,
                    cut.version.0,
                    state.closed,
                ) {
                    history_step::WaitCutVerdict::ForeignDatabase => {
                        return Err(invalid("The requested cut belongs to another database"));
                    }
                    history_step::WaitCutVerdict::Ready => return Ok((index.cut, Arc::clone(index))),
                    history_step::WaitCutVerdict::Closed => {
                        return Err(Anomaly::from_code(crate::errors::WATCH_CLOSED, "The database head publisher closed"));
                    }
                    history_step::WaitCutVerdict::Wait => {}
                }
            }
            changed.await;
        }
    }
}

impl<R: RegisterSet<IndexHead>> Clone for HeadReader<R> {
    fn clone(&self) -> Self { Self { publication: Arc::clone(&self.publication) } }
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_FOLD, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::lineage::fork_pins::PinnedRoot;
    use rtdb_value::schema::{Framed, SchemaId};
    use rtdb_value::coord::DatabaseId;

    fn initial<R: RegisterSet<IndexHead>>(rest: R) -> Head<R> {
        Head::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, rest).unwrap()
    }

    #[test]
    fn an_unclaimed_section_refuses_the_whole_generation() {
        let head = initial(());
        let mut inventory = SchemaInventory::default();
        inventory.add::<Entry>().unwrap();
        let admission = head.index.admitted().admissions(&inventory).unwrap().unwrap();
        let entry = Entry::new(vec![
            Framed::encode(&admission).unwrap(),
            Section::from_parts("rtdb.test.Unclaimed".into(), SchemaId([1; 32]), Vec::new()),
        ]).unwrap();
        assert_eq!(head.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
        assert!(head.index.admitted().schemas().next().is_none());
        assert_eq!(head.index.cut().basis, Cut::new([1; 16], 0));
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct SeesAdmission(bool);

    impl Register<IndexHead> for SeesAdmission {
        const FAMILIES: &'static [&'static str] = &[Entry::NAME];
        const SNAPSHOT: &'static str = "rtdb.test.SeenAdmission";

        fn fold(&self, _: &Section, index: &IndexHead) -> Result<Self> {
            Ok(Self(index.admitted().schemas().any(|(family, id)| family == Entry::NAME && id == Entry::ID)))
        }

        fn snapshot(&self, _: &IndexHead) -> Result<Section> {
            Ok(Section::from_parts(Self::SNAPSHOT.into(), Entry::ID, vec![u8::from(self.0)]))
        }

        fn restore(snapshot: &Section, _: &IndexHead) -> Result<Self> {
            match snapshot.bytes() {
                [0] => Ok(Self(false)),
                [1] => Ok(Self(true)),
                _ => Err(invalid("Invalid test snapshot")),
            }
        }
    }

    #[test]
    fn host_registers_see_the_index_folds_of_the_same_entry() {
        let head = initial((SeesAdmission(false),));
        let mut inventory = SchemaInventory::default();
        inventory.add::<Entry>().unwrap();
        let admission = head.index.admitted().admissions(&inventory).unwrap().unwrap();
        let entry = Entry::new(vec![
            Framed::encode(&Entry::default()).unwrap(),
            Framed::encode(&admission).unwrap(),
        ]).unwrap();
        let folded = head.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap();
        assert_eq!(folded.rest(), &(SeesAdmission(true),));
        assert_eq!(head.rest(), &(SeesAdmission(false),));
        let snapshots = folded.snapshots().unwrap();
        let restored = Head::<(SeesAdmission,)>::restore_base(&snapshots, &inventory).unwrap();
        assert_eq!(restored.rest(), folded.rest());
    }

    #[tokio::test]
    async fn a_beacon_advances_the_reader_generation_without_advancing_time() {
        let mut watch = HeadWatch::new(initial(()));
        let reader = watch.reader();
        let cut = Cut::new([1; 16], 1);
        let folded = watch.head().fold(cut, None, None, &Entry::default(), &SchemaInventory::default()).unwrap();
        let waiting = reader.wait_for_cut(cut);
        futures::pin_mut!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        watch.publish(folded).unwrap();
        let (reached, index) = waiting.await.unwrap();
        assert_eq!(reached, TimedCut { basis: cut, system_time: Timestamp(10) });
        assert_eq!(index.cut(), reached);
    }

    #[test]
    fn index_head_folds_lineage_pin_release_and_materialized_sections() {
        let head = initial(());
        let inventory = crate::catalog::roots::base_inventory();
        let child = rtdb_value::coord::DatabaseId([2; 16]);
        let pinned = Entry::new(vec![
            Framed::encode(&ForkPinned::new(child, rtdb_value::coord::Lsn(5), [3; 32])).unwrap(),
        ]).unwrap();
        let after_pin = head.fold(Cut::new([1; 16], 1), None, None, &pinned, &inventory).unwrap();
        assert_eq!(after_pin.index().fork_pins().fork_pin(&child.0), Some(PinnedRoot { at: rtdb_value::coord::Lsn(5), root: [3; 32] }));

        let released = Entry::new(vec![
            Framed::encode(&ForkReleased { child }).unwrap(),
            Framed::encode(&ForkMaterialized { at: rtdb_value::coord::Version(5) }).unwrap(),
        ]).unwrap();
        let after_release = after_pin.fold(Cut::new([1; 16], 2), None, None, &released, &inventory).unwrap();
        assert_eq!(after_release.index().fork_pins().fork_pin(&child.0), None);
        assert!(after_release.index().fork_caps().is_empty());

        let retention = Entry::new(vec![
            Framed::encode(&HistoryWindow { micros: 60_000_000 }).unwrap(),
            Framed::encode(&HistoryPin {
                name: "nightly".into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read,
                settling: None, account: None,
            }).unwrap(),
            Framed::encode(&Punctured {
                issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: rtdb_value::coord::Version(2),
            }).unwrap(),
        ]).unwrap();
        let after_retention = after_release.fold(Cut::new([1; 16], 3), None, None, &retention, &inventory).unwrap();
        assert_eq!(after_retention.index().history_window(), std::time::Duration::from_micros(60_000_000));
        assert_eq!(after_retention.index().history_pin("nightly").map(|pin| pin.time), Some(Timestamp(10)));
        assert_eq!(after_retention.index().catalog().punctured().len(), 1);

        let drop_pin = Entry::new(vec![
            Framed::encode(&HistoryPinReleased { name: "nightly".into() }).unwrap(),
        ]).unwrap();
        let after_drop = after_retention.fold(Cut::new([1; 16], 4), None, None, &drop_pin, &inventory).unwrap();
        assert!(after_drop.index().history_pin("nightly").is_none());
    }

    #[test]
    fn db_head_folds_index_and_host_registers_and_round_trips_protobuf_snapshots() {
        let inventory = crate::catalog::roots::base_inventory();
        let initial = DbHead::new(
            TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) },
            HostRegisters::default(),
        ).unwrap();
        let admission = initial.index().admitted().admissions(&inventory).unwrap().unwrap();
        let edit = crate::sections::CensusRegisterEdit {
            previous: 1,
            declaration: rtdb_value::census::CensusRegister::with_counters(2, Vec::new(), Vec::new()).unwrap(),
        };
        let census = crate::sections::CensusSnapshot {
            entries: vec![crate::sections::PersistedCensus { shard: HOME_OWNER, digest: [7; 32] }],
        };
        let entry = Entry::new(vec![
            Framed::encode(&admission).unwrap(),
            Framed::encode(&HistoryWindow { micros: 120_000_000 }).unwrap(),
            Framed::encode(&ForkPinned::new(DatabaseId([2; 16]), rtdb_value::coord::Lsn(4), [9; 32])).unwrap(),
            Framed::encode(&edit).unwrap(),
            Framed::encode(&census).unwrap(),
        ]).unwrap();
        let folded = initial.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap();
        assert_eq!(folded.index().history_window(), std::time::Duration::from_micros(120_000_000));
        assert_eq!(folded.index().fork_pins().fork_pin(&[2; 16]), Some(PinnedRoot { at: rtdb_value::coord::Lsn(4), root: [9; 32] }));
        assert_eq!(folded.rest().0.register(), &edit.declaration);
        assert_eq!(folded.rest().0.register_at(0), &rtdb_value::census::CensusRegister::ungrouped());
        assert_eq!(folded.rest().0.persisted(), census.entries.as_slice());
        assert_eq!(folded.snapshots().unwrap_err().code.name, "rtdb.census/register-mismatch", "a head awaiting its census recount is not snapshotted");
        let stale = crate::census::CensusFold::empty(rtdb_value::census::CensusRegister::ungrouped());
        assert_eq!(folded.clone().with_live(stale).unwrap_err().code.name, "rtdb.census/register-mismatch");
        let mut recounted = crate::census::CensusFold::empty(edit.declaration.clone());
        recounted.advance_at(Timestamp(5), Timestamp(7)).unwrap();
        let folded = folded.with_live(recounted).unwrap();
        assert_eq!(folded.index().live().aggregate().register(), &edit.declaration);
        assert_eq!(folded.index().live().moment_time(), Timestamp(7));

        let snapshots = folded.snapshots().unwrap();
        let restored = DbHead::restore(&snapshots, &inventory).unwrap();
        assert_eq!(restored.index().history_window(), folded.index().history_window());
        assert_eq!(restored.index().fork_pins().fork_pin(&[2; 16]), Some(PinnedRoot { at: rtdb_value::coord::Lsn(4), root: [9; 32] }));
        assert_eq!(restored.index().live(), folded.index().live());
        assert_eq!(restored.rest(), folded.rest());

        let uncounted = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != LiveRows::NAME).cloned()
            .chain([Framed::encode(&LiveRows::default()).unwrap()]).collect()).unwrap();
        assert_eq!(
            DbHead::restore(&uncounted, &inventory).unwrap_err().code.name,
            "rtdb.census/register-mismatch",
            "a census register restored over live rows counted under another declaration is refused",
        );

        let tx = Entry::single(&TxBatch { payload: Vec::new(), objects: Vec::new() }).unwrap();
        assert_eq!(restored.fold(Cut::new([1; 16], 2), None, None, &tx, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
        assert!(restored.fold(Cut::new([1; 16], 2), Some(Timestamp(25)), None, &tx, &inventory).is_err());
        let committed = restored.fold(Cut::new([1; 16], 2), Some(Timestamp(25)), None, &Entry::default(), &inventory).unwrap();
        assert_eq!(committed.index().cut(), TimedCut { basis: Cut::new([1; 16], 2), system_time: Timestamp(25) });
    }

    /// Every erase by unit reads a capped file of unit index entries whole. Its rows' table has a unit filter, and before any
    /// restore no version is undone.
    #[test]
    fn only_a_restore_puts_the_caps_of_unit_index_entries_before_compaction() {
        let name = rtdb_typed::model::TableName::new("app", "docs").unwrap();
        let (rows, units) = (name.table_ref(), rtdb_typed::seek::Index::Units.of(&name));
        let head = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap();
        assert!(!head.uncaps_first(&units));
        let restored = head.restored(RestoreRecord {
            position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32],
            kept: None, scope_change: None, previous_marker: None,
        }).unwrap();
        assert!(restored.uncaps_first(&units));
        assert!(!restored.uncaps_first(&rows));
    }

    #[test]
    fn index_head_folds_a_restore_as_the_installed_fold_does_and_snapshots_every_register() {
        let inventory = crate::catalog::roots::base_inventory();
        let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), Some(Timestamp(800)), &Entry::default(), &inventory).unwrap();
        let restore = Restored {
            cap: 300, marker_commit_micros: 1_000,
            position: rtdb_value::coord::Version(3),
            at: rtdb_value::coord::Lsn(9),
            root: [9; 32],
            kept: Some(rtdb_history::lineage::KeptFork { child: rtdb_value::coord::DatabaseId([2; 16]), name: "kept".into() }),
            scope_change: None,
            previous_marker: None,
        };
        let restored = Entry::single(&restore).unwrap();
        let folded = head.fold(Cut::new([1; 16], 10), None, None, &restored, &inventory).unwrap();

        let installed = DbHead::genesis([1; 16])
            .advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap()
            .restored(RestoreRecord {
                position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32],
                kept: Some(KeptFork { child: [2; 16], name: "kept".into() }), scope_change: None, previous_marker: None,
            }).unwrap();
        assert_eq!(folded.index().fork_caps(), installed.fork_caps());
        assert_eq!(folded.index().restores(), installed.restores());
        assert_eq!(folded.index().fork_pins().fork_pin(&[2; 16]), installed.fork_pin(&[2; 16]));
        assert_eq!(folded.index().last_restore_marker(), Some(10));
        assert_eq!(folded.index().witnessed_lo(), Some(Timestamp(800)));

        let snapshots = folded.snapshots().unwrap();
        let prior = head.snapshots().unwrap();
        let shortened = Entry::new(snapshots.sections().iter().map(|section| {
            if section.family() == Lineage::NAME { prior.section(Lineage::NAME).unwrap().clone() }
            else { section.clone() }
        }).collect()).unwrap();
        assert!(Head::<()>::restore_base(&shortened, &inventory).is_err());
        let restored_head = Head::<()>::restore_base(&snapshots, &inventory).unwrap();
        assert_eq!(restored_head.index().fork_caps(), folded.index().fork_caps());
        assert_eq!(restored_head.index().restores(), folded.index().restores());
        assert_eq!(restored_head.index().witnessed_lo(), Some(Timestamp(800)));
        assert_eq!(restored_head.snapshots().unwrap(), snapshots);

        let next = Restored { at: rtdb_value::coord::Lsn(10), marker_commit_micros: 1_100, kept: None, ..restore };
        let cut = Cut::new([1; 16], 11);
        let unlinked = Entry::single(&next).unwrap();
        let replayed = folded.fold(cut, None, None, &unlinked, &inventory).unwrap_err();
        assert_eq!(replayed.code, crate::errors::RESTORE_CHAIN, "a second restore must name the first as its predecessor");
        let linked = Entry::single(&Restored { previous_marker: Some(Version(10)), ..next }).unwrap();
        assert_eq!(folded.fold(cut, None, None, &linked, &inventory).unwrap().index().last_restore_marker(), Some(11));
    }

    #[test]
    fn index_head_folds_a_transaction_s_definitions_then_its_scoped_hold_at_the_entry_s_cut() {
        use crate::scoped_hold::{ExpiresAt, HoldFloor, HoldRequest, PublicationAddress, PublicationRow, WrittenAt};
        let inventory = crate::catalog::roots::base_inventory();
        let table = TableRef::new("public", "docs");
        let definition = BranchTable { erasable: true, ..BranchTable::default() };
        let request = HoldRequest {
            id: [4; 16], owner: [5; 32], basis: Cut::new([1; 16], 0), valid_at: Timestamp(1), expires_at: ExpiresAt(Timestamp(500)),
            publication: PublicationRow { table: table.clone(), id: rtdb_value::id::EntityId::String("p".into()) },
            publication_written: WrittenAt(Cut::new([1; 16], 0)),
        };
        let address = PublicationAddress { table: 3, iid: rtdb_value::id::Iid([6; 16]) };
        let entry = Entry::new(vec![
            Framed::encode(&TableDefinitions { floor: Timestamp::MIN, defines: vec![(table.clone(), definition.clone())] }).unwrap(),
            Framed::encode(&ScopedHoldEdit {
                observed_at: Timestamp(20), floor: HoldFloor(Timestamp(5)), change: HoldChange::Retain { request, address },
            }).unwrap(),
        ]).unwrap();
        let folded = initial(()).fold(Cut::new([1; 16], 1), Some(Timestamp(20)), None, &entry, &inventory).unwrap();
        assert_eq!(folded.index().table(&table), Some(&definition));
        assert_eq!(folded.index().defined_at(&table), Some(Cut::new([1; 16], 1)));
        assert_eq!(folded.index().scoped_hold([4; 16], [5; 32]).map(|hold| hold.publication), Some(address));
        assert_eq!(folded.index().oldest_scoped_hold_floor(), Some(Timestamp(5)));

        let release = Entry::single(&ScopedHoldEdit {
            observed_at: Timestamp(30), floor: HoldFloor(Timestamp(5)), change: HoldChange::Release { id: [4; 16], owner: [5; 32] },
        }).unwrap();
        let released = folded.fold(Cut::new([1; 16], 2), Some(Timestamp(30)), None, &release, &inventory).unwrap();
        assert!(released.index().scoped_hold([4; 16], [5; 32]).is_none());
        assert_eq!(released.index().table(&table), Some(&definition));
    }

    #[test]
    fn a_restored_head_refuses_a_missing_register_snapshot() {
        let inventory = crate::catalog::roots::base_inventory();
        let head = initial(());
        let snapshots = head.snapshots().unwrap();
        let without_lineage = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != Lineage::NAME).cloned().collect()).unwrap();
        assert_eq!(Head::<()>::restore_base(&without_lineage, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
        let without_cut = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != HeadCut::NAME).cloned().collect()).unwrap();
        assert_eq!(Head::<()>::restore_base(&without_cut, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
    }

    #[test]
    fn a_reopened_head_rejects_another_witness_at_the_same_transaction_cut() -> Result<()> {
        let inventory = crate::catalog::roots::base_inventory();
        let head = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) })?;
        let reached = head.witnessed(Timestamp(950)).snapshots()?;
        let reopened = DbHead::restore(&reached, &inventory)?;
        assert_eq!(reopened.effective_retry_floor(), Some(Timestamp(950)));
        assert_eq!(reopened.head(), head.head());
        for other in [head.snapshots()?, head.witnessed(Timestamp(949)).snapshots()?, head.witnessed(Timestamp(951)).snapshots()?] {
            let replaced = Entry::new(reached.sections().iter().map(|section| {
                if section.family() == HeadWitness::NAME { other.section(HeadWitness::NAME).unwrap().clone() }
                else { section.clone() }
            }).collect())?;
            assert_eq!(DbHead::restore(&replaced, &inventory).unwrap_err().code, crate::errors::INVALID_FOLD);
        }
        Ok(())
    }

    #[test]
    fn a_same_cut_empty_erase_register_cannot_replace_the_recorded_one() -> Result<()> {
        let inventory = crate::catalog::roots::base_inventory();
        let head = DbHead::genesis([1; 16]).advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) })?;
        let absent = head.snapshots()?;
        let present = head.record_erase(Timestamp(2000))?.snapshots()?;
        let restored = DbHead::restore(&present, &inventory)?;
        assert_eq!(restored.erasure().erases_above(8)?, vec![(9, Timestamp(900))]);
        let replaced = Entry::new(present.sections().iter().map(|section| {
            if section.family() == Erasure::NAME { absent.section(Erasure::NAME).unwrap().clone() }
            else { section.clone() }
        }).collect())?;
        assert_eq!(DbHead::restore(&replaced, &inventory).unwrap_err().code, crate::errors::INVALID_FOLD);
        Ok(())
    }

    #[test]
    fn a_restored_head_stands_at_the_cut_its_snapshots_record() {
        let inventory = crate::catalog::roots::base_inventory();
        let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), None, &Entry::default(), &inventory).unwrap();
        let restored = Head::<()>::restore_base(&head.snapshots().unwrap(), &inventory).unwrap();
        assert_eq!(restored.index().cut(), TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) });
    }

    #[test]
    fn a_db_head_with_no_placement_map_snapshots_no_placement_and_restores_absent() {
        let inventory = crate::catalog::roots::base_inventory();
        let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
        let snapshots = head.snapshots().unwrap();
    }

    #[test]
    fn a_single_log_checkpoints_a_reservation_without_a_placement() {
        use rtdb_format::log_record::reservation::ReservationEvent;
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName, reservation::{ConflictId, Footprint, Ticket}};

        let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
        let footprint = Footprint::encode_all(&[Footprint::Predicate(Predicate {
            table: TableName::new("app", "events").unwrap(),
            places: [b"one".to_vec()].into(),
            families: Default::default(),
            valid: ValidSelect::All,
            filter: None,
        })]).unwrap();
        let redeemed = ReservationRecord { sequence: 12, event: ReservationEvent::Redeemed {
            principal: [1; 32], lapse: 90, footprint,
            predecessor: 8, attempt: [3; 32], lease_micros: 80,
        } };
        let held = head.fold_reservation(&redeemed).unwrap();
        assert!(!held.placed());
        let inventory = crate::catalog::roots::base_inventory();
        let reopened = DbHead::restore(&held.snapshots().unwrap(), &inventory).unwrap();
        let reservations = reopened.reservation_register();
        assert!(!reopened.placed());
        let ticket = Ticket::new([1; 16], 12, Timestamp(90));
        assert_eq!(reservations.reopen_local_book(Timestamp(20), 0).unwrap().admit([1; 16], [1; 32], Some(&ticket), Timestamp(20)), Ok(Some(12)));
        let forged = Ticket::new([1; 16], 12, Timestamp(91));
        assert!(reservations.reopen_local_book(Timestamp(20), 0).unwrap().admit([1; 16], [1; 32], Some(&forged), Timestamp(20)).is_err());

        let ended = reopened.fold_reservation(
            &ReservationRecord { sequence: 12, event: ReservationEvent::Ended },
        ).unwrap();
        let restored = DbHead::restore(&ended.snapshots().unwrap(), &inventory).unwrap();
        let reservations = restored.reservation_register();
        let book = reservations.reopen_local_book(Timestamp(90), 0).unwrap();
        assert_eq!(book.sequence(), 12);
        assert!(book.is_empty());
        assert_eq!(reservations.reservation_redemption(ConflictId { predecessor: 8, attempt: [3; 32] }).unwrap().lease_micros, 80);
    }

    #[test]
    fn a_pin_past_the_register_cap_refuses_capacity_and_keeps_the_head() {
        let inventory = crate::catalog::roots::base_inventory();
        let limits = crate::meta::HeadLimits { pins: rtdb_history::history_pin::PinLimits { read: 1, durable: 1, system: 1 }, ..crate::meta::HeadLimits::default() };
        let head = initial(()).with_limits(limits).unwrap();
        let pin = |name: &str| Framed::encode(&HistoryPin { name: name.into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read, settling: None, account: None })
            .unwrap();
        let one = head.fold(Cut::new([1; 16], 1), None, None, &Entry::new(vec![pin("a")]).unwrap(), &inventory).unwrap();
        let refused = one.fold(Cut::new([1; 16], 2), None, None, &Entry::new(vec![pin("b")]).unwrap(), &inventory).unwrap_err();
        assert_eq!(refused.limit(), Some(rtdb_value::error::LimitKind::PinRead));
        assert_eq!(rtdb_history::history_pin::refused_class(&refused), Some(rtdb_history::history_pin::PinClass::Read));
        assert!(one.index().history_pin("b").is_none());
    }

    #[test]
    fn a_raised_floor_folds_as_a_control_section_survives_the_register_snapshot_and_never_falls() {
        let raise = |position, time| control_section(&HistoryFloorRaised { position: rtdb_value::coord::Version(position), time });
        assert!(SectionFamily::HistoryFloorRaised.is_control());
        let cut = TimedCut { basis: Cut::new([1; 16], 7), system_time: Timestamp(70) };
        let head = DbHead::genesis([1; 16]).advance(cut).unwrap().fold_control(&raise(5, 50), 7).unwrap();
        assert_eq!(head.raised_floor(), Some(RaisedFloor { position: 5, time: Timestamp(50) }));
        assert_eq!(head.fold_control(&raise(4, 60), 8).unwrap_err().code.name, crate::errors::HISTORY_FLOOR_LOWERED.name);
        let restored = DbHead::restore(&head.snapshots().unwrap(), &crate::catalog::roots::base_inventory()).unwrap();
        assert_eq!(restored.raised_floor(), head.raised_floor(), "a root image carries the raised floor");
    }


    /// A head whose writer signs its row addresses.
    fn signing(inventory: &SchemaInventory) -> Head<()> {
        let admission = SchemaAdmitted::from_single(RowAddresses::NAME, RowAddresses::ID);
        initial(()).fold(Cut::new([1; 16], 1), None, None, &Entry::single(&admission).unwrap(), inventory).unwrap()
    }

    #[test]
    fn signed_row_addresses_survive_checkpoint_without_the_entry_and_trim_below_the_floor() {
        use crate::sections::RowAddress;
        use rtdb_value::{coord::Version};
        use rtdb_value::cell::{Cell};

        let inventory = crate::catalog::roots::base_inventory();
        let address = RowAddress {
            table: TableRef::new("public", "notes"), cell: Cell::At(9), owner: 2, governed: true,
        };
        let record = |at, key| RowAddresses::from_writer([1; 16], Version(at), vec![(address.clone(), [key; 32])]).unwrap();
        let fold = |head: &Head<()>, at, record: &RowAddresses| {
            let entry = Entry::single(record).unwrap();
            head.fold(Cut::new([1; 16], at), Some(Timestamp(20)), None, &entry, &inventory)
        };
        assert!(fold(&initial(()), 3, &record(3, 5)).is_err(), "no commit signs before the schema is admitted");
        let head = signing(&inventory);
        assert!(fold(&head, 4, &record(3, 5)).is_err());
        let head = fold(&head, 3, &record(3, 5)).unwrap();
        let head = fold(&head, 4, &record(4, 9)).unwrap();
        let snapshots = head.snapshots().unwrap();
        let checkpoint = Head::<()>::restore_base(&snapshots, &inventory).unwrap();
        assert_eq!(checkpoint.index().row_addresses(Version(1)..=Version(4)).cloned().collect::<Vec<_>>(),
            vec![record(3, 5), record(4, 9)]);

        let raise = Entry::single(&HistoryFloorRaised { position: Version(4), time: 20 }).unwrap();
        let head = checkpoint.fold(Cut::new([1; 16], 5), None, None, &raise, &inventory).unwrap();
        let checkpoint = Head::<()>::restore_base(&head.snapshots().unwrap(), &inventory).unwrap();
        assert_eq!(checkpoint.index().row_addresses(Version(1)..=Version(5)).cloned().collect::<Vec<_>>(), vec![record(4, 9)]);
    }

    #[test]
    fn local_event_slots_survive_a_checkpoint_with_no_rows_or_log_entries() {
        use crate::sections::RowSlot;
        use rtdb_value::coord::Version;

        let inventory = crate::catalog::roots::base_inventory();
        let table = TableRef::new("public", "notes");
        let slots = vec![
            RowSlot { table: table.clone(), writer_receipt: [2; 32] },
            RowSlot { table, writer_receipt: [7; 32] },
        ];
        let record = RowAddresses::from_local_slots([1; 16], Version(3), slots.clone()).unwrap();
        let head = signing(&inventory).fold(Cut::new([1; 16], 3), Some(Timestamp(20)), None, &Entry::single(&record).unwrap(), &inventory).unwrap();
        let restored = Head::<()>::restore_base(&head.snapshots().unwrap(), &inventory).unwrap();
        let retained = restored.index().row_addresses(Version(3)..=Version(3)).next().unwrap();
        assert_eq!(retained.local_slots(), Some(slots.as_slice()));
        assert!(retained.rows().is_empty());
        assert!(retained.positioned_rows().is_none());
    }

    #[test]
    fn the_index_head_readers_answer_as_the_installed_fold_meta_does() {
        let inventory = crate::catalog::roots::base_inventory();
        let window = Entry::single(&HistoryWindow { micros: 60_000_000 }).unwrap();
        let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), Some(Timestamp(800)), &window, &inventory).unwrap();
        let restored = Entry::single(&Restored {
            cap: 300, marker_commit_micros: 1_000, position: rtdb_value::coord::Version(3), at: rtdb_value::coord::Lsn(9), root: [9; 32],
            kept: Some(rtdb_history::lineage::KeptFork { child: rtdb_value::coord::DatabaseId([2; 16]), name: "kept".into() }),
            scope_change: None, previous_marker: None,
        }).unwrap();
        let folded = head.fold(Cut::new([1; 16], 10), None, None, &restored, &inventory).unwrap();
        let installed = DbHead::genesis([1; 16])
            .fold_control(&control_section(&HistoryWindow { micros: 60_000_000 }), 9).unwrap()
            .advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap()
            .restored(RestoreRecord {
                position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32],
                kept: Some(KeptFork { child: [2; 16], name: "kept".into() }), scope_change: None, previous_marker: None,
            }).unwrap();
        let index = folded.index();
        assert_eq!(index.readable_window(), installed.readable_window());
        assert_eq!(index.kept_name(&[2; 16]), installed.kept_name(&[2; 16]));
        assert_eq!(index.fork_pin(&[2; 16]), installed.fork_pin(&[2; 16]));
        assert_eq!(index.restore_coverage(0), installed.restore_coverage(0));
        assert_eq!(index.feed_restore(3), installed.feed_restore(3));
        assert_eq!(index.check_feed_resume(5).map_err(|refusal| refusal.code), installed.check_feed_resume(5).map_err(|refusal| refusal.code));
        assert_eq!(index.lineage_id(), installed.lineage_id());
        assert_eq!(index.inherited_cap(rtdb_value::coord::Version(4)), installed.inherited_cap(rtdb_value::coord::Version(4)));
        assert!(index.require_applied(Cut::new([1; 16], 10)).is_ok());
        assert_eq!(index.require_applied(Cut::new([1; 16], 11)).unwrap_err().code.name, "rtdb/unknown-basis");
        assert_eq!(index.require_applied(Cut::new([2; 16], 1)).unwrap_err().code.name, "rtdb/foreign-basis");
    }

    #[test]
    fn absent_grouped_expiry_carries_restores_while_empty_encoded_section_is_refused() {
        let inventory = crate::catalog::roots::base_inventory();
        let head = initial(());
        let snapshots = head.snapshots().unwrap();
        let restored = Head::<()>::restore_base(&snapshots, &inventory).unwrap();
        assert!(restored.index().grouped_expiry_carries.is_empty());

        let mut sections = snapshots.sections().to_vec();
        sections.push(Framed::encode(&GroupedExpiryCarries::default()).unwrap());
        let with_empty = Entry::new(sections).unwrap();
        let err = Head::<()>::restore_base(&with_empty, &inventory).unwrap_err();
        assert_eq!(err.code, rtdb_index::errors::CORRUPT_SECTION);
    }
}
