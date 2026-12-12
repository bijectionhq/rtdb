//! The database generation produced by folding owner records in one history entry.
//!
//! The registers the head folds live beside it: the index registers (lineage, definitions, schema, erasure) and the
//! host registers (census and shard placement).

mod address_history;
mod clearance;
use clearance::TotalClearance;
mod addresses;
mod definitions;
pub(crate) mod edep;
pub use edep::EdepStamp;
use edep::Edep;
pub mod edep_cover;
use edep_cover::{EdepCoverSection, EdepRegister};
mod edits;
mod erasure;
mod expiry_carries;
mod fence_edits;
mod fence_floors;
mod fences_enrolled;
mod fork_child;
mod generation_floors;
mod global_generations;
mod owner_counters;
mod group_counts;
mod kept_versions;
mod lineage;
mod missing_key;
mod pins;
mod purge;
mod restore;
mod retention;
mod schema;
mod scoped_hold;
mod shard_placement;
mod sliced;
mod anchor_attempts;
pub use anchor_attempts::AnchorAttempts;
mod snapshots;
mod staging;
mod tenancy;
mod text_epochs;
mod text_sample;
mod unit_scope;

pub(crate) use {definitions::Definitions, erasure::Erasure, lineage::Lineage, retention::Retention, scoped_hold::HeldScope};
pub use retention::RaisedFloor;
pub use erasure::{KeptCarries, MaskedGroup, MaskedRow, SettledEvents};
pub use staging::{StagedFoldSet, StagedUnchangedPrefix, StagingAbandonReceipt, StagingPageReader, StagingPartRef, StagingRoot, StagingRootEdit, unit_custody_key};
pub use text_epochs::{
    CorrectionKey, InheritedEraseMarks, InheritedTextErase, MaskedTextSubjects, MovedTextCorrections, TextSeat, masked_text_subjects, record_masked_text_subjects,
};
pub use text_sample::{HistoryCorrection, TextSamplePublished, published_digest};
pub use purge::PurgeLogged;
pub use generation_floors::GenerationFloorSection;
pub use global_generations::{GlobalGenerations, SetGlobals};
pub use owner_counters::{CounterDecision, CounterPage, OwnerCounterEdit, OwnerCounterSnapshot, decode_owner_counter_add,
    decode_owner_counter_settlement, encode_owner_counter_add, encode_owner_counter_settlement};
pub use fence_floors::FenceFloors;
pub use fence_edits::{FenceEdits, FoldedFences, decode_fence_operation, encode_fence_operation};
pub use fences_enrolled::FencesEnrolled;
pub(crate) use purge::PurgeFrontiers;
pub(crate) use kept_versions::VersionedCarries;
pub use kept_versions::CarriesFolded;
pub use unit_scope::{
    AnchorAttempt,
    AnchorChange, AnchorRefusal, CarriedScopes, Erasing, Registration, ScopedGrantEntry, UnitAnchor, UnitScopes, path_refusal,
    registered_place, reparent_cycle,
};
pub(crate) use text_epochs::TextEpochs;
pub(crate) use address_history::RowAddressHistory;
pub(crate) use expiry_carries::GroupedExpiryCarries;
pub use expiry_carries::{GroupedCarries, GroupedOrigin};
pub use edits::{HoldChange, ScopedHoldEdit, TableDefinitions};
pub use addresses::Addresses;
pub use fork_child::{BirthRoot, fork_depth_overflow};
use rtdb_history::history_pin::HistoryPinState;
pub use scoped_hold::scoped_publication_version;
pub use group_counts::{CountedGroup, GROUP_COUNT_COLUMNS, GroupCount, MAX_GROUP_COUNT_STEPS, group_counts_table, keeps_group_counts};
pub use missing_key::{Absence, UNIT_UNREADABLE, explain_missing_key, unit_unreadable};
pub use restore::{FeedRestore, KeptFork, MAX_RESTORES, Restore, RestoreCoverage, RestoreRecord};
pub use schema::{DeclaredSchema, TEMPORAL_COLUMNS, TableSchema};
pub use snapshots::{CatalogHead, HeadCut, HeadWitness, logical_fields, logical_fields_of};
pub use sliced::SlicedDefinitions;
/// The two lazy families opened by an ordered seating edit.
pub const TENANCY_FAMILIES: &[&str] = &[TenancyEdits::NAME, TenancySnapshot::NAME];
/// The two lazy families opened by a sliced definition.
pub const SLICED_DEFINITION_FAMILIES: &[&str] = &[SlicedDefinitions::NAME, SlicedDefinitionsSnapshot::NAME];
pub use tenancy::TenancyEdits;
pub(crate) use tenancy::TenancySnapshot;
pub(crate) use sliced::SlicedDefinitionsSnapshot;
pub use shard_placement::{
    Custody, LiveReservation, MarkOpening, MarkFoldState, TrailOpening, MergedStream, OwnStream, OwnerDatabases, Owner as PlaceOwner, PLACEMENT_INVALID, PlacedRange, PlacementChange, PlacementSnapshot, PlacementTrailSnapshot, RedemptionState, ReservationRedemption, ShardPlacement, Tenure,
    VersionLease,
};

use std::sync::Arc;

use rtdb_value::schema::{Framed, Schema};
use rtdb_history::{
    Entry, Register, RegisterSet, Section,
    admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory},
    lineage::{ForkMaterialized, ForkPinned, ForkReleased, Restored, fork_pins::{ForkPins, PinnedRoot}},
};
use crate::{
    census::{CensusFold, CensusHostRegister, LiveRows},
    sections::{
        CatalogPublish, FlushCut, HistoryFloorRaised, HistoryPin, HistoryPinReleased, HistoryWindow, LineageMask, Punctured, Removed,
        KeyedRowAddress, RootPublish, RowAddresses, SketchesDropped, TxBatch,
    },
};
use rtdb_format::log_record::{Record, shard::ShardRecord};
use rtdb_value::{
    coord::{Cut, TimedCut, Version},
    error::{Anomaly, Result},
    id::TableRef,
    timestamp::Timestamp,
};
use crate::meta::BranchTable;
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
    /// A derived owner index rebuilt from the authoritative Total sections when a root opens.
    pub(crate) total_clearance: TotalClearance,
    pub(crate) text_epochs: TextEpochs,
    pub(crate) row_addresses: RowAddressHistory,
    pub(crate) staging: StagingRoot,
    pub(crate) catalog: CatalogHead,
    /// The purge frontier of each closed unit this owner logged a K11 completion of (R60 RE5(a)); empty at N = 1.
    pub(crate) purge_frontiers: PurgeFrontiers,
    pub(crate) generation_floors: GenerationFloorSection,
    pub(crate) global_generations: GlobalGenerations,
    owner_counters: OwnerCounterSnapshot,
    edep: Edep,
    edep_cover: EdepRegister,
    pub(crate) fence_floors: FenceFloors,
    pub(crate) tenancy: TenancySnapshot,
    /// The versioning of this owner's kept-count carries (SHARD-v2 R60 P1 K2); empty at N = 1.
    pub(crate) versioned_carries: VersionedCarries,
    pub(crate) live: LiveRows,
    pub(crate) limits: crate::meta::HeadLimits,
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
    HistoryWindow(HistoryWindow),
    HistoryFloorRaised(HistoryFloorRaised),
    Punctured(Punctured),
    LineageMask(LineageMask),
    CatalogPublish(CatalogPublish),
    RootPublish(RootPublish),
    Removed(Removed),
    FlushCut(FlushCut),
    SketchesDropped(SketchesDropped),
    TxBatch(TxBatch),
    RowAddresses(RowAddresses),
    TableDefinitions(TableDefinitions),
    ScopedHoldEdit(ScopedHoldEdit),
    StagingRootEdit(StagingRootEdit),
    TextSamplePublished(TextSamplePublished),
    PurgeLogged(PurgeLogged),
    GenerationFloors(GenerationFloorSection),
    SetGlobals(SetGlobals),
    OwnerCounterEdit(OwnerCounterEdit),
    EdepStamp(EdepStamp),
    EdepCoverStamp(EdepCoverSection),
    FenceEdits(FenceEdits),
    TenancyEdits(TenancyEdits),
    FencesEnrolled(FencesEnrolled),
    CarriesFolded(CarriesFolded),
}

impl IndexFamily {
    fn decode(section: &Section) -> Result<Option<Self>> {
        match section.family() {
            SchemaAdmitted::NAME => Ok(Some(Self::SchemaAdmitted(section.decode()?))),
            ForkPinned::NAME => Ok(Some(Self::ForkPinned(section.decode()?))),
            ForkReleased::NAME => Ok(Some(Self::ForkReleased(section.decode()?))),
            ForkMaterialized::NAME => Ok(Some(Self::ForkMaterialized(section.decode()?))),
            Restored::NAME => Ok(Some(Self::Restored(section.decode()?))),
            HistoryPin::NAME => Ok(Some(Self::HistoryPin(section.decode()?))),
            HistoryPinReleased::NAME => Ok(Some(Self::HistoryPinReleased(section.decode()?))),
            HistoryWindow::NAME => Ok(Some(Self::HistoryWindow(section.decode()?))),
            HistoryFloorRaised::NAME => Ok(Some(Self::HistoryFloorRaised(section.decode()?))),
            Punctured::NAME => Ok(Some(Self::Punctured(section.decode()?))),
            LineageMask::NAME => Ok(Some(Self::LineageMask(section.decode()?))),
            CatalogPublish::NAME => Ok(Some(Self::CatalogPublish(section.decode()?))),
            RootPublish::NAME => Ok(Some(Self::RootPublish(section.decode()?))),
            Removed::NAME => Ok(Some(Self::Removed(section.decode()?))),
            FlushCut::NAME => Ok(Some(Self::FlushCut(section.decode()?))),
            SketchesDropped::NAME => Ok(Some(Self::SketchesDropped(section.decode()?))),
            TxBatch::NAME => Ok(Some(Self::TxBatch(section.decode()?))),
            RowAddresses::NAME => Ok(Some(Self::RowAddresses(section.decode()?))),
            TableDefinitions::NAME => Ok(Some(Self::TableDefinitions(section.decode()?))),
            ScopedHoldEdit::NAME => Ok(Some(Self::ScopedHoldEdit(section.decode()?))),
            StagingRootEdit::NAME => Ok(Some(Self::StagingRootEdit(section.decode()?))),
            TextSamplePublished::NAME => Ok(Some(Self::TextSamplePublished(section.decode()?))),
            PurgeLogged::NAME => Ok(Some(Self::PurgeLogged(section.decode()?))),
            SetGlobals::NAME => Ok(Some(Self::SetGlobals(section.decode()?))),
            OwnerCounterEdit::NAME => Ok(Some(Self::OwnerCounterEdit(section.decode()?))),
            EdepStamp::NAME => Ok(Some(Self::EdepStamp(section.decode()?))),
            EdepCoverSection::NAME => Ok(Some(Self::EdepCoverStamp(section.decode()?))),
            GenerationFloorSection::NAME => Ok(Some(Self::GenerationFloors(section.decode()?))),
            FenceEdits::NAME => Ok(Some(Self::FenceEdits(section.decode()?))),
            TenancyEdits::NAME => Ok(Some(Self::TenancyEdits(section.decode()?))),
            FencesEnrolled::NAME => Ok(Some(Self::FencesEnrolled(section.decode()?))),
            CarriesFolded::NAME => Ok(Some(Self::CarriesFolded(section.decode()?))),
            _ => Ok(None),
        }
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
        HistoryWindow::NAME,
        HistoryFloorRaised::NAME,
        Punctured::NAME,
        LineageMask::NAME,
        CatalogPublish::NAME,
        RootPublish::NAME,
        Removed::NAME,
        FlushCut::NAME,
        SketchesDropped::NAME,
        TxBatch::NAME,
        RowAddresses::NAME,
        TableDefinitions::NAME,
        SlicedDefinitions::NAME,
        ScopedHoldEdit::NAME,
        StagingRootEdit::NAME,
        TextSamplePublished::NAME,
        PurgeLogged::NAME,
        GenerationFloorSection::NAME,
        SetGlobals::NAME,
        OwnerCounterEdit::NAME,
        EdepStamp::NAME,
        FenceEdits::NAME,
        TenancyEdits::NAME,
        FencesEnrolled::NAME,
        CarriesFolded::NAME,
    ];
    /// The section families the index folds from a log entry.
    pub fn families() -> &'static [&'static str] { Self::FAMILIES }

    /// The control families a log entry carries outside any transaction: fork pins, their release and
    /// materialization, history pins and their release, the history window and a raise of the history floor.
    const CONTROL: &[&str] = &[
        ForkPinned::NAME,
        ForkReleased::NAME,
        ForkMaterialized::NAME,
        HistoryPin::NAME,
        HistoryPinReleased::NAME,
        HistoryWindow::NAME,
        HistoryFloorRaised::NAME,
        StagingRootEdit::NAME,
        TextSamplePublished::NAME,
        PurgeLogged::NAME,
        FencesEnrolled::NAME,
        CarriesFolded::NAME,
    ];

    /// Whether `family` is a control section, which [`Head::fold_control`] folds at the head's cut.
    pub fn is_control(family: &str) -> bool { Self::CONTROL.contains(&family) }

    const SNAPSHOTS: &[&str] = &[
        HeadCut::NAME,
        <AdmittedSchemas as Register<SchemaInventory>>::SNAPSHOT,
        HeadWitness::NAME,
        Lineage::NAME,
        Definitions::NAME,
        SlicedDefinitionsSnapshot::NAME,
        TenancySnapshot::NAME,
        Retention::NAME,
        Erasure::NAME,
        GroupedExpiryCarries::NAME,
        TextEpochs::NAME,
        RowAddressHistory::NAME,
        CatalogHead::NAME,
        LiveRows::NAME,
        StagingRoot::NAME,
        PurgeFrontiers::NAME,
        GenerationFloorSection::NAME,
        VersionedCarries::NAME,
        FenceFloors::NAME,
        GlobalGenerations::NAME,
        OwnerCounterSnapshot::NAME,
        Edep::NAME,
        EdepRegister::NAME,
    ];

    /// The register snapshots that carry names (table and index names, table definitions, history pin names and the
    /// names of kept forks): a root image keeps them on its schema page, the one catalog page that holds names, and
    /// every other snapshot on its top page.
    const NAMED_SNAPSHOTS: &[&str] = &[Lineage::NAME, Definitions::NAME, SlicedDefinitionsSnapshot::NAME, Retention::NAME, RowAddressHistory::NAME, GroupedExpiryCarries::NAME];

    /// Whether the snapshot section `family` carries names, so a root image keeps it on its schema page.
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
            total_clearance: Default::default(),
            text_epochs: TextEpochs::default(),
            row_addresses: RowAddressHistory::default(),
            staging: StagingRoot::EMPTY,
            catalog: CatalogHead::default(),
            purge_frontiers: PurgeFrontiers::default(),
            generation_floors: GenerationFloorSection::default(),
            global_generations: GlobalGenerations::default(),
            owner_counters: OwnerCounterSnapshot::default(),
            edep: Edep::default(),
            edep_cover: EdepRegister::default(),
            fence_floors: FenceFloors::default(),
            tenancy: TenancySnapshot::default(),
            versioned_carries: VersionedCarries::default(),
            live: LiveRows::default(),
            limits: crate::meta::HeadLimits::default(),
        }
    }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn row_addresses(&self, versions: std::ops::RangeInclusive<rtdb_value::coord::Version>)
        -> impl Iterator<Item = &RowAddresses>
    {
        self.row_addresses.range(versions)
    }

    /// Ordered point routes in a certified owner window, before reader authorization or image materialization.
    pub fn keyed_row_addresses(
        &self, table: &TableRef, place: rtdb_value::id::Iid, range: rtdb_value::cell::KeyHashRange,
        key: &rtdb_typed::changes::KeySelector,
        first: std::ops::Bound<(Version, [u8; 32])>, through: Version,
    ) -> impl Iterator<Item = (Version, &KeyedRowAddress)> {
        self.row_addresses.keyed(table, place, key, range, first, through)
    }

    /// Ordered point routes after each constituent frontier of a keyed lane.
    pub fn keyed_lane_row_addresses(
        &self, table: &TableRef, place: rtdb_value::id::Iid,
        key: &rtdb_typed::changes::KeySelector,
        windows: impl IntoIterator<Item = (rtdb_value::cell::KeyHashRange, std::ops::Bound<(Version, [u8; 32])>)>,
        through: Version,
    ) -> impl Iterator<Item = (Version, &KeyedRowAddress)> {
        self.row_addresses.keyed_windows(table, place, key, windows, through)
    }

    /// One owner receipt proving a successor lane has work after its own frontiers.
    pub fn newest_keyed_lane_row_address(
        &self, table: &TableRef, place: rtdb_value::id::Iid,
        key: &rtdb_typed::changes::KeySelector,
        windows: impl IntoIterator<Item = (rtdb_value::cell::KeyHashRange, std::ops::Bound<(Version, [u8; 32])>)>,
        through: Version,
    ) -> Option<(Version, &KeyedRowAddress)> {
        self.row_addresses.newest_keyed(table, place, key, windows, through)
    }

    fn record_row_addresses(&mut self, record: RowAddresses) -> Result<()> {
        if record.version().0 != self.cut.basis.position() || record.database() != self.cut.basis.database_id() {
            return Err(invalid("A row addresses section names another commit than its own"));
        }
        self.row_addresses.record(record);
        Ok(())
    }

    /// The live rows this head's census counts, as its fold driver last installed them.
    pub fn live(&self) -> &LiveRows { &self.live }

    /// The newest keeper-witnessed lower bound on now this head has folded.
    pub fn witnessed_lo(&self) -> Option<Timestamp> { self.witness.0 }

    pub fn admitted(&self) -> &AdmittedSchemas { &self.admitted }

    pub fn fork_pins(&self) -> &ForkPins { &self.lineage.fork_pins }

    pub fn fork_caps(&self) -> &[crate::meta::ForkCap] { self.lineage.fork_caps() }

    pub fn fork_depth(&self) -> u32 { self.lineage.fork_depth() }

    pub fn restores(&self) -> &[Restore] { self.lineage.restores() }

    pub fn last_restore_marker(&self) -> Option<u64> { self.lineage.last_restore_marker() }

    pub fn history_window(&self) -> std::time::Duration { self.retention.history_window() }

    pub fn history_pin(&self, name: &str) -> Option<HistoryPinState> { self.retention.pins.get(name).copied() }

    pub fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64> { self.erasure.applied_erase_mask(ancestor) }

    pub fn catalog(&self) -> &CatalogHead { &self.catalog }

    /// The purge frontier of each closed unit this owner logged a K11 completion of (R60 RE5(a)): the version of the newest
    /// [`PurgeLogged`] naming it. Empty at N = 1, and in a head no owner logged a completion into.
    pub fn purge_frontiers(&self) -> &std::collections::BTreeMap<[u8; 32], u64> { self.purge_frontiers.frontiers() }

    /// The basis a positional lookup at `basis` reads at: at the head, everything folded; below it, what was set at or
    /// below `basis` ([`crate::history::DbHead`]'s lookup, which the switch retires).
    fn lookup_basis(&self, basis: Cut) -> Cut {
        if basis == self.cut.basis { Cut::new(basis.database_id(), u64::MAX) } else { basis }
    }

    /// Checks that `basis` names an applied version of this database.
    pub fn require_applied(&self, basis: Cut) -> Result<()> {
        if basis.database_id() != self.cut.basis.database_id() {
            return Err(Anomaly::from_code(crate::errors::FOREIGN_BASIS, "The basis belongs to another database id"));
        }
        if basis > self.cut.basis {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_BASIS, "The database has no transaction at this basis"));
        }
        Ok(())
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
    pub fn tenancy_namespace(&self, table: &TableRef, basis: Cut) -> Option<rtdb_typed::fence::FenceNamespace> {
        self.definitions.tenancy_namespace(table, self.lookup_basis(basis))
    }

    pub fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> { self.definitions.definition_at(table, time) }

    pub fn tables(&self, basis: Cut) -> impl Iterator<Item = (&TableRef, &BranchTable)> { self.definitions.tables(self.lookup_basis(basis)) }

    pub fn tables_at(&self, time: Timestamp) -> impl Iterator<Item = (&TableRef, &BranchTable)> { self.definitions.tables_at(time) }

    pub fn defined_at(&self, table: &TableRef) -> Option<Cut> { self.definitions.defined_at(table) }

    pub fn changed_catalog(&self) -> Option<Cut> { self.definitions.changed_catalog() }

    pub fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64> {
        self.definitions.group_count_epoch(table, constraint)
    }

    pub fn has_visibility_history(&self) -> bool { self.definitions.has_visibility_history() }

    /// Whether the live definition of `table` declares an index an accelerator answers from.
    pub fn declares_accelerators(&self, table: &TableRef) -> bool {
        self.table(table).is_some_and(|definition| !definition.indexes.is_empty() || !definition.side_indexes.is_empty())
    }

    pub fn lineage_id(&self) -> rtdb_keys::names::LineageId { self.lineage.id() }

    pub fn ancestors(&self) -> &[rtdb_fold_core::ancestry::Ancestor] { self.lineage.ancestors() }

    pub fn birth_edge(&self) -> Option<crate::catalog::publish::ForkEdge> { self.lineage.birth_edge() }

    pub fn fork_edge(&self) -> Option<crate::catalog::publish::ForkEdge> { self.lineage.edge() }

    pub fn succeeds_loss(&self) -> Option<[u8; 16]> { self.lineage.succeeds_loss() }

    pub fn inherited_cap(&self, capped_at: rtdb_value::coord::Version) -> Option<crate::meta::ForkCap> { self.lineage.inherited_cap(capped_at) }

    pub fn kept_name(&self, child: &[u8; 16]) -> Option<&str> { self.lineage.kept_name(child) }

    pub fn restore_coverage(&self, floor: u64) -> RestoreCoverage { self.lineage.restore_coverage(floor) }

    pub fn check_feed_resume(&self, after: u64) -> Result<()> { self.lineage.check_feed_resume(after) }

    pub fn feed_bound(&self, after: u64, upper: u64) -> Result<crate::read::FeedBound> { self.lineage.feed_bound(after, upper) }

    pub fn feed_restore(&self, after: u64, upper: u64) -> FeedRestore { self.lineage.feed_restore(after, upper) }

    pub fn fork_pin(&self, child: &[u8; 16]) -> Option<PinnedRoot> { self.lineage.fork_pins.fork_pin(child) }

    pub fn readable_window(&self) -> std::time::Duration { self.retention.readable_window() }

    pub fn live_scoped_hold_floor(&self, witnessed: Option<Timestamp>) -> Option<Timestamp> {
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
        self.retention.expire_pins(self.witness.0);
    }

    /// Routes one read-relevant section to the register that owns it. `previous` is the cut the entry folds over, at
    /// which a restore's lineage check and definition rollback are judged.
    fn fold(&mut self, record: IndexFamily, previous: TimedCut, inventory: &SchemaInventory) -> Result<()> {
        match record {
            IndexFamily::SchemaAdmitted(record) => self.admitted = self.admitted.apply(record, inventory)?,
            IndexFamily::ForkPinned(record) => {
                self.lineage.fork_pins.pin_fork(record.child.0, record.pin)?;
            }
            IndexFamily::ForkReleased(record) => self.lineage.fork_pins.release_fork(&record.child.0),
            IndexFamily::ForkMaterialized(record) => self.lineage.materialize(record.at.0),
            IndexFamily::Restored(record) => self.restore(record, previous)?,
            IndexFamily::HistoryPin(record) => {
                let position = self.cut.basis.position();
                let (after, original_at) = (record.after.map(|after| after.0), record.original_at.map(|at| at.0));
                if original_at.is_some_and(|at| at >= position
                    || (record.cursor_started.is_none() && after.is_some_and(|cursor| at <= cursor)))
                {
                    return Err(invalid("A history pin renewal names an invalid original position"));
                }
                let pin = HistoryPinState {
                    time: Timestamp(record.time),
                    expires: Timestamp(record.expires),
                    at: Some(original_at.unwrap_or(position)),
                    after,
                    cursor_started: record.cursor_started.map(Timestamp),
                };
                if pin.cursor_started.is_some() {
                    self.retention.apply_cursor_pin(record.name, pin, position, self.witness.0, self.limits.pins)?;
                } else {
                    self.retention.apply_pin(record.name, pin, self.witness.0, self.limits.pins)?;
                }
            }
            IndexFamily::HistoryPinReleased(record) => self.retention.release_pin(&record.name, self.witness.0),
            IndexFamily::HistoryWindow(record) => self.retention.set_window(record.micros)?,
            IndexFamily::HistoryFloorRaised(record) => {
                self.retention.raise_floor(retention::RaisedFloor {
                    position: record.position.0, time: Timestamp(record.time),
                })?;
                self.row_addresses.trim_below(record.position);
                self.tenancy.trim_below(record.position);
                self.edep.trim_below(record.position);
                self.edep_cover.trim_below(record.position);
                self.owner_counters.trim_below(record.position);
                self.erasure.compact_reflections(record.position);
            }
            IndexFamily::Punctured(record) => self.catalog.puncture(record),
            IndexFamily::LineageMask(record) => {
                let erases = record.erases.iter().map(|(ancestor, position)| (ancestor.0, position.0)).collect::<Vec<_>>();
                self.erasure.record_lineage_masks(self.cut.basis.version(), &erases);
                self.text_epochs = TextEpochs::default();
            }
            IndexFamily::RowAddresses(record) => self.record_row_addresses(record)?,
            IndexFamily::CatalogPublish(_) | IndexFamily::Removed(_) | IndexFamily::SketchesDropped(_)
            | IndexFamily::TxBatch(_) => {}
            IndexFamily::FlushCut(cut) => self.catalog.flush_cut(cut),
            IndexFamily::TableDefinitions(TableDefinitions { floor, defines }) => {
                self.fold_table_definitions(defines, None, floor)?;
            }
            IndexFamily::ScopedHoldEdit(edit) => self.retention.hold_scoped(&edit),
            IndexFamily::StagingRootEdit(edit) => self.staging = edit.apply(&self.staging)?,
            // The anchor's sample of a shared place (SHARD-v2 R57 §3.1): its history advanced exactly as the anchor published it.
            IndexFamily::TextSamplePublished(sample) => {
                let visibility = rtdb_value::labels::Visibility::builtin(&sample.key.table)
                    .or_else(|| self.table(&sample.key.table)?.visibility.as_ref()).map(|visibility| visibility.column.clone());
                self.text_epochs.publish_sample(&sample, visibility.as_deref())?
            }
            IndexFamily::RootPublish(root) => self.catalog.root_published(root),
            // An owner's log of a K11 completion (R60 RE5(a)): each unit it names is purged through the version it landed at.
            IndexFamily::PurgeLogged(logged) => self.purge_frontiers.log(&logged, self.cut.basis.position()),
            IndexFamily::SetGlobals(change) => {
                self.admitted = change.admit(&self.admitted, inventory)?;
                self.global_generations.fold(&change, self.cut.basis.version());
            }
            IndexFamily::OwnerCounterEdit(edit) => {
                self.admitted = edit.admit(&self.admitted, inventory)?;
                self.owner_counters.fold(&edit, self.cut.system_time, self.cut.basis.version())?;
            }
            IndexFamily::EdepStamp(stamp) => self.fold_edep_stamp(stamp, inventory)?,
            IndexFamily::EdepCoverStamp(stamp) => self.fold_edep_cover_stamp(&stamp, inventory)?,
            IndexFamily::GenerationFloors(raised) => self.generation_floors.0.join(&raised.0),
            IndexFamily::FenceEdits(edits) => {
                self.fence_floors.0 = edits.fold(&self.fence_floors.0, self.cut.basis.version())?.register;
            }
            IndexFamily::TenancyEdits(edits) => self.fold_tenancy(&edits)?,
            IndexFamily::FencesEnrolled(enrolled) => {
                let incarnation = rtdb_typed::fence::FenceIncarnation {
                    database: self.cut.basis.database,
                    marker: rtdb_value::coord::Version(self.last_restore_marker().unwrap_or_default()),
                };
                self.fence_floors.0 = enrolled.fold(&self.fence_floors.0, incarnation)?;
            }
            // SHARD-v2 R60 P1 K-a: home logged that P2′ holds at `through`⁺; the carries at or below it fold, never prune.
            IndexFamily::CarriesFolded(folded) => self.fold_versioned_carries(folded.through)?,
        }
        Ok(())
    }

    fn fold_table_definitions(
        &mut self, defines: impl IntoIterator<Item = (TableRef, BranchTable)>, sliced: Option<&SlicedDefinitions>, floor: Timestamp,
    ) -> Result<()> {
        if sliced.is_some() {
            self.require_sliced_definition_schemas()?;
        }
        for (ordinal, (table, definition)) in defines.into_iter().enumerate() {
            self.fold_table_definition(ordinal, table, definition, sliced, floor)?;
        }
        Ok(())
    }

    pub(crate) fn require_sliced_definition_schemas(&self) -> Result<()> {
        require_admitted_family::<SlicedDefinitions>(&self.admitted)?;
        require_admitted_family::<SlicedDefinitionsSnapshot>(&self.admitted)
    }

    pub(crate) fn fold_table_definition(
        &mut self, ordinal: usize, table: TableRef, definition: BranchTable, sliced: Option<&SlicedDefinitions>, floor: Timestamp,
    ) -> Result<()> {
        self.definitions.define_qualified(
            table, definition, self.cut, floor, self.limits.definitions_per_table,
            sliced.and_then(|sliced| sliced.namespace(ordinal)),
        )
    }

    /// Home's restore folded into the index registers as [`crate::history::DbHead::restored`] folds it: the lineage
    /// records it and caps what it undid, and the definitions go back to those set by its cap.
    fn restore(&mut self, record: Restored, previous: TimedCut) -> Result<()> {
        let Restored { cap, position, at, root, kept, scope_change, previous_marker } = record;
        let restore = RestoreRecord {
            position: position.0,
            cap: Timestamp(cap),
            at: self.cut.basis.position(),
            through: at.0,
            root,
            kept: kept.map(|kept| KeptFork { child: kept.child.0, name: kept.name }),
            scope_change,
            previous_marker: previous_marker.map(|marker| marker.0),
        };
        if restore.at <= previous.basis.position() || restore.position > previous.basis.position()
            || (restore.cap, restore.position) >= (previous.system_time, previous.basis.position())
        {
            return Err(Anomaly::from_code(crate::errors::RESTORE_PAST_HEAD, "A restore goes back to a batch below the head it restores"));
        }
        self.lineage.restore(restore)?;
        self.definitions.restore(position.0, previous.basis);
        self.global_generations.rewind(position);
        self.owner_counters.rewind(position);
        self.edep.rewind(position);
        self.edep_cover.rewind(position);
        self.tenancy.rewind(position);
        self.text_epochs.rewind(position)?;
        self.total_clearance = Default::default();
        self.row_addresses.rewind(position);
        self.staging = StagingRoot::EMPTY;
        self.fence_floors.0.reset_confirmations();
        Ok(())
    }

    fn require_limits(&self) -> Result<()> {
        crate::meta::require_limits(&self.limits, &self.definitions, &self.retention)
    }

    fn snapshots(&self) -> Result<Vec<Section>> {
        let mut sections = vec![
            Framed::encode(&HeadCut(self.cut))?.into_untyped(),
            self.admitted.section()?,
            Framed::encode(&self.witness)?.into_untyped(),
            Framed::encode(&self.lineage)?.into_untyped(),
            Framed::encode(&self.definitions)?.into_untyped(),
            Framed::encode(&self.retention)?.into_untyped(),
            Framed::encode(&self.erasure)?.into_untyped(),
            Framed::encode(&self.text_epochs)?.into_untyped(),
            Framed::encode(&self.catalog)?.into_untyped(),
            Framed::encode(&self.live)?.into_untyped(),
        ];
        if self.staging != StagingRoot::EMPTY {
            sections.push(Framed::encode(&self.staging)?.into_untyped());
        }
        if !self.row_addresses.is_empty() {
            sections.push(Framed::encode(&self.row_addresses)?.into_untyped());
        }
        if !self.grouped_expiry_carries.is_empty() {
            sections.push(Framed::encode(&self.grouped_expiry_carries)?.into_untyped());
        }
        if !self.global_generations.is_empty() {
            sections.push(Framed::encode(&self.global_generations)?.into_untyped());
        }
        if !self.owner_counters.is_empty() {
            sections.push(Framed::encode(&self.owner_counters)?.into_untyped());
        }
        if !self.edep.is_empty() {
            sections.push(Framed::encode(&self.edep)?.into_untyped());
        }
        if !self.edep_cover.is_empty() {
            sections.push(Framed::encode(&self.edep_cover)?.into_untyped());
        }
        if !self.generation_floors.0.is_empty() {
            sections.push(Framed::encode(&self.generation_floors)?.into_untyped());
        }
        if !self.fence_floors.0.is_empty() {
            sections.push(Framed::encode(&self.fence_floors)?.into_untyped());
        }
        if !self.tenancy.is_empty() {
            sections.push(Framed::encode(&self.tenancy)?.into_untyped());
        }
        if let Some(sliced) = SlicedDefinitionsSnapshot::capture(&self.definitions)? {
            sections.push(Framed::encode(&sliced)?.into_untyped());
        }
        // Only where an owner logged a K11 completion (R60 RE5(a)): a database that never splits writes what it always wrote.
        if !self.purge_frontiers.is_empty() {
            sections.push(Framed::encode(&self.purge_frontiers)?.into_untyped());
        }
        // Only where an owner carried a kept count (SHARD-v2 R60 P1 K2): a database that never splits writes what it always wrote.
        if !self.versioned_carries.is_empty() {
            sections.push(Framed::encode(&self.versioned_carries)?.into_untyped());
        }
        Ok(sections)
    }

    fn restore_snapshots(snapshots: &Entry, inventory: &SchemaInventory, owner_frontier: Version) -> Result<Self> {
        let name = <AdmittedSchemas as Register<SchemaInventory>>::SNAPSHOT;
        let admitted_snapshot = snapshots.section(name).ok_or_else(|| invalid("The admitted-schema snapshot is absent"))?;
        // The admitted schemas first: a head admitting a schema this build cannot read is refused as behind it, before
        // any snapshot written under that schema is decoded.
        let admitted = AdmittedSchemas::restore(admitted_snapshot, inventory)?;
        let HeadCut(cut) = snapshot(snapshots)?;
        let text_epochs: TextEpochs = match snapshots.decode_section()? {
            Some(epochs) => epochs,
            None if admitted.schemas().all(|(family, _)| family != TextEpochs::NAME) => TextEpochs::default(),
            None => return Err(invalid("The admitted text statistics snapshot is absent")),
        };
        text_epochs.validate(cut.basis.version())?;
        let staging = match snapshots.decode_section::<StagingRoot>()? {
            Some(root) if root == StagingRoot::EMPTY => return Err(invalid("The staging root snapshot records an empty directory")),
            Some(root) => root,
            None => StagingRoot::EMPTY,
        };
        let retention: Retention = snapshot(snapshots)?;
        let placement_version = Version(snapshots.decode_section::<PlacementSnapshot>()?
            .and_then(|placement| placement.0.version).unwrap_or(0));
        let row_addresses = match snapshots.decode_section::<RowAddressHistory>()? {
            Some(addresses) => {
                let floor = retention.raised.map_or(0, |raised| raised.position);
                addresses.validate(cut.basis, Version(floor), placement_version)?;
                addresses
            }
            None => RowAddressHistory::default(),
        };
        let grouped_expiry_carries = match snapshots.decode_section::<GroupedExpiryCarries>()? {
            Some(carries) => {
                carries.validate(cut)?;
                carries
            }
            None => GroupedExpiryCarries::default(),
        };
        let purge_frontiers = match snapshots.decode_section::<PurgeFrontiers>()? {
            Some(frontiers) => {
                frontiers.validate(cut)?;
                frontiers
            }
            None => PurgeFrontiers::default(),
        };
        let versioned_carries = match snapshots.decode_section::<VersionedCarries>()? {
            Some(carries) => {
                carries.validate()?;
                carries
            }
            None => VersionedCarries::default(),
        };
        let tenancy = match snapshots.decode_section::<TenancySnapshot>()? {
            Some(tenancy) => {
                require_admitted_family::<TenancySnapshot>(&admitted)?;
                require_admitted_family::<TenancyEdits>(&admitted)?;
                tenancy.require_through(cut.basis.version().max(placement_version))?;
                tenancy
            }
            None => TenancySnapshot::default(),
        };
        let edep: Edep = snapshots.decode_section()?.unwrap_or_default();
        if !edep.is_empty() {
            require_admitted_family::<Edep>(&admitted)?;
            require_admitted_family::<EdepStamp>(&admitted)?;
            // An adopted owner can checkpoint a Place ahead of its last local transaction.
            edep.require_through(cut.basis.version().max(placement_version))?;
        }
        let lineage: Lineage = snapshot(snapshots)?;
        let edep_cover: EdepRegister = snapshots.decode_section()?.unwrap_or_default();
        if !edep_cover.is_empty() {
            require_admitted_family::<EdepRegister>(&admitted)?;
            require_admitted_family::<EdepCoverSection>(&admitted)?;
            let inherited = lineage.ancestors().first().map_or(Version(0), |parent| Version(parent.forked_at));
            edep_cover.require_through(cut.basis.version().max(placement_version).max(owner_frontier).max(inherited))?;
        }
        let mut definitions: Definitions = snapshot(snapshots)?;
        if let Some(sliced) = snapshots.decode_section::<SlicedDefinitionsSnapshot>()? {
            require_admitted_family::<SlicedDefinitionsSnapshot>(&admitted)?;
            sliced.install(&mut definitions)?;
        }
        let owner_counters: OwnerCounterSnapshot = snapshots.decode_section()?.unwrap_or_default();
        owner_counters.require_through(cut.basis.version())?;
        if !owner_counters.is_empty() {
            require_admitted_family::<OwnerCounterSnapshot>(&admitted)?;
        }
        Ok(Self {
            cut,
            witness: snapshot(snapshots)?,
            lineage,
            definitions,
            retention,
            admitted,
            erasure: snapshot(snapshots)?,
            grouped_expiry_carries,
            total_clearance: Default::default(),
            text_epochs,
            row_addresses,
            staging,
            catalog: snapshot(snapshots)?,
            purge_frontiers,
            generation_floors: snapshots.decode_section()?.unwrap_or_default(),
            global_generations: snapshots.decode_section()?.unwrap_or_default(),
            owner_counters,
            edep,
            edep_cover,
            fence_floors: snapshots.decode_section()?.unwrap_or_default(),
            tenancy,
            versioned_carries,
            live: snapshot(snapshots)?,
            limits: crate::meta::HeadLimits::default(),
        })
    }
}

/// `record` as the section a log entry carries it in, for tests that fold control sections.
#[cfg(test)]
pub(crate) fn control_section<T: Schema>(record: &T) -> Section {
    Framed::encode(record).expect("a test record encodes").into_untyped()
}

/// One register's snapshot section, which a restored head requires.
fn snapshot<T: Schema>(snapshots: &Entry) -> Result<T> {
    snapshots.decode_section()?.ok_or_else(|| invalid(format!("The {} snapshot is absent", T::NAME)))
}

fn require_admitted_family<T: Schema>(admitted: &AdmittedSchemas) -> Result<()> {
    if admitted.schemas().any(|entry| entry == (T::NAME, T::ID)) {
        Ok(())
    } else {
        Err(rtdb_value::schema::behind_schema(T::NAME, T::ID))
    }
}

/// The host-root tuple of control registers folded outside [`IndexHead`] (Pass B §3.4, TB-30): the census (pass D) and the SHARD-v1 placement map.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HostRegisters(CensusHostRegister, ShardPlacement);

impl RegisterSet<IndexHead> for HostRegisters {
    fn families() -> Result<std::collections::BTreeSet<&'static str>> {
        <(CensusHostRegister,) as RegisterSet<IndexHead>>::families()
    }

    fn snapshot_families() -> Result<std::collections::BTreeSet<&'static str>> {
        let mut families = <(CensusHostRegister,) as RegisterSet<IndexHead>>::snapshot_families()?;
        families.extend([PlacementSnapshot::NAME, PlacementTrailSnapshot::NAME]);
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
        let mut sections = vec![self.0.snapshot(index)?];
        if !self.1.snapshot_is_absent() {
            let history_floor = index.retention.raised.map_or(0, |raised| raised.position);
            sections.extend(self.1.snapshot_sections(history_floor)?);
        }
        Ok(sections)
    }

    fn restore(snapshots: &Entry, index: &IndexHead) -> Result<Self> {
        let (census,) = <(CensusHostRegister,) as RegisterSet<IndexHead>>::restore(snapshots, index)?;
        let placement = ShardPlacement::restore_sections(snapshots)?;
        if placement.snapshot_is_absent() && snapshots.section(PlacementSnapshot::NAME).is_some() {
            return Err(Anomaly::from_code(rtdb_history::errors::ABSENT_SNAPSHOT,
                format!("The register snapshot {} records the absent state", PlacementSnapshot::NAME)));
        }
        placement.require_hold_trail(index.retention.raised.map_or(0, |raised| raised.position))?;
        Ok(Self(census, placement))
    }
}

/// The full folded head generation of a database (Pass B §3.4, TB-30).
pub type DbHead = Head<HostRegisters>;

impl Head<HostRegisters> {
    /// Whether a retained definition qualifies a table for sliced tenancy.
    pub fn has_sliced_definitions(&self) -> bool {
        self.index.definitions.tables.values().any(|history| {
            history.iter().any(|defined| defined.tenancy_namespace.is_some())
        })
    }

    /// Repeats the lazy families the birth root carries in the new log's genesis.
    pub fn inherited_birth_admission(&self) -> Result<Option<SchemaAdmitted>> {
        let mut families = Vec::new();
        if self.has_sliced_definitions() {
            self.index.require_sliced_definition_schemas()?;
            families.extend([SlicedDefinitions::NAME, SlicedDefinitionsSnapshot::NAME]);
        }
        if !self.index.tenancy.is_empty() {
            families.extend([TenancyEdits::NAME, TenancySnapshot::NAME]);
        }
        if !self.index.edep.is_empty() {
            families.extend([EdepStamp::NAME, Edep::NAME]);
        }
        if !self.index.edep_cover.is_empty() {
            families.extend([EdepCoverSection::NAME, EdepRegister::NAME]);
        }
        if self.shard_placement().unit_scopes().anchors().values()
            .any(|anchor| anchor.erasing.is_some_and(|freeze| freeze.attempt.is_some()))
        {
            families.push(AnchorAttempts::NAME);
        }
        if families.is_empty() {
            return Ok(None);
        }
        self.index.admitted.repeat_for_birth(&families).map(Some)
    }

    /// Applies the same signed address section to the transaction's staged or replayed head.
    pub fn record_row_addresses(&mut self, record: RowAddresses) -> Result<()> {
        Arc::make_mut(&mut self.index).record_row_addresses(record)
    }

    /// Composes the giver's retained signed address shares when the receiver installs the moved files.
    pub(crate) fn with_merged_row_addresses(&self, giver: &Self, moved: &rtdb_value::cell::CellMask, place: Version) -> Result<Self> {
        let cut = self.head().basis;
        let floor = Version(self.raised_floor().map_or(0, |raised| raised.position));
        let mut next = self.clone();
        next.index_mut().row_addresses.readmit(&giver.index.row_addresses, cut.database_id(), moved, floor, place)?;
        Ok(next)
    }

    pub fn staging_root(&self) -> &StagingRoot { &self.index.staging }

    /// The purge frontier of each closed unit this head's owner logged a K11 completion of (R60 RE5(a),
    /// [`IndexHead::purge_frontiers`]): what a root cut from this head records, and what a successor that inherits it reads.
    pub fn purge_frontiers(&self) -> &std::collections::BTreeMap<[u8; 32], u64> { self.index.purge_frontiers() }

    /// This head with no open publication and no retained abandonment: what a shard split off a giver starts from, whose
    /// staged parts reach it only by the range-filtered handoff of the `Place` that gave it its cells (SHARD-v2 R37, R57 §7).
    pub fn without_staging(&self) -> Self {
        if self.index.staging == StagingRoot::EMPTY {
            return self.clone();
        }
        let mut next = self.clone();
        Arc::make_mut(&mut next.index).staging = StagingRoot::EMPTY;
        next
    }

    /// This head holding `next` as its staging root, once a range-filtered handoff built it over exactly `predecessor`
    /// (SHARD-v2 R37, R57 §7 step 3). Not a control record: the root reaches the receiver's own checkpoint with the flush that
    /// precedes its `Adopted`, as its other carries do. A root that is no longer `predecessor` is refused, so a repeated
    /// handoff recomputes its edit from the root it finds.
    pub fn with_handed_staging(&self, predecessor: &StagingRoot, next: StagingRoot) -> Result<Self> {
        if &self.index.staging != predecessor {
            return Err(invalid("The staging root moved under the handoff that edits it"));
        }
        let mut head = self.clone();
        Arc::make_mut(&mut head.index).staging = next;
        Ok(head)
    }

    pub fn census(&self) -> &CensusHostRegister { &self.rest.0 }

    pub(crate) fn census_mut(&mut self) -> &mut CensusHostRegister { &mut self.rest.0 }

    /// The SHARD-v1 placement map, absent in a database of one shard.
    pub fn shard_placement(&self) -> &ShardPlacement { &self.rest.1 }

    /// This head under `placement`, the map of the database it is an owner of as some other durable head holds it: a transient
    /// seat of a lost home's survivor replays its stream to the successor's cut under the map of home's durable checkpoint, every
    /// `Place` at or below the cut folded, since the global records below that checkpoint are not read back (SHARD-v2 R60 §2 H2).
    pub fn with_shard_placement(&self, placement: ShardPlacement) -> Self {
        let mut next = self.clone();
        next.rest.1 = placement;
        next
    }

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

    /// Folds one frame at `cut`: its entry as [`Head::fold`] does, then its SHARD-v1 record into the placement map at
    /// the frame's version. A beacon's record folds nothing. A refusal anywhere leaves this head standing.
    pub fn fold_frame(
        &self, cut: Cut, system_time: Option<Timestamp>, witness: Option<Timestamp>, entry: &Entry, record: &Record,
        inventory: &SchemaInventory,
    ) -> Result<Self> {
        let next = self.fold(cut, system_time, witness, entry, inventory)?;
        match record {
            Record::Beacon => Ok(next),
            Record::Shard(record) => next.fold_shard_record(record, cut.version.0),
        }
    }

    /// Folds the SHARD-v1 record `record` at `version` into the placement map (SHARD-v1 §9, V7): a `Place`, `Prepare`,
    /// `Stream` or `Mark` moves it, every other record folds nothing. The head's cut and every other register
    /// stay. A refusal leaves this head standing.
    pub fn fold_shard_record(&self, record: &ShardRecord, version: u64) -> Result<Self> {
        let mut next = self.clone();
        // R79 §3.1: home's owner row names the database itself, which the head knows and the map learns at a `Place`.
        let placement = if matches!(record, ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. }) {
            self.rest.1.with_home_database(self.index.cut.basis.database_id())
        } else {
            self.rest.1.clone()
        };
        next.rest.1 = placement.fold_record(record, version)?;
        if matches!(record, ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. }) && placement.mark_fold_state().placed_from() == 0 {
            next.stamp_tenancy_trail_root(rtdb_history::mark_fold::TrailKind::Place, version, Version(version))?;
        }
        Ok(next)
    }

    /// Folds a prepared home's Control frame at its position in the physical log prefix.
    pub fn fold_shard_control(&self, record: &ShardRecord, version: u64) -> Result<Self> {
        let mut next = self.clone();
        next.rest.1 = self.rest.1.fold_control_frame(record, version)?;
        Ok(next)
    }

    /// This fold with its placement map's reservation book fenced by the in-place restore whose marker is `marker`, at the cut
    /// `cap` (time `cap_time`) (SHARD-v2 R60 §3): what [`DbHead::restored`] folds into the map, for home's own state, which folds
    /// its records one by one. A database never placed is unchanged.
    pub fn fence_reservations(&self, marker: u64, cap: u64, cap_time: Option<i64>) -> Self {
        let mut next = self.clone();
        next.rest.1 = self.rest.1.restore_reservations(marker, cap, cap_time);
        next
    }

    /// Closes the units `digests` in the erased-units ledger of the placement map at the version `version` of the erase's
    /// global record (SHARD-v2 A13). The head's cut and every other register stay.
    pub fn close_units(&self, digests: &[[u8; 32]], version: u64) -> Self {
        let mut next = self.clone();
        next.rest.1 = self.rest.1.close_units(digests, version);
        for unit in digests {
            next.total_clearance_mut().close_unit(unit).expect("a closure removes an existing clearance contribution");
        }
        next
    }

    /// A legacy global or a family resolution folds its own erase marker and invalidates any local positive premises.
    pub fn discard_binding_premises(&mut self, digests: impl IntoIterator<Item = [u8; 32]>) {
        self.rest.1.discard_binding_premises(digests);
    }

    /// Folds the anchor `change` at the anchor table row of `unit` (SHARD-v2 §5.1 K2, K4, K6), which this shard owns. The
    /// head's cut and every other register stay; a refusal leaves this head standing.
    pub fn fold_anchor(&self, unit: &rtdb_value::unit_digest::UnitAnchorKey, change: &AnchorChange) -> Result<Self> {
        let mut next = self.clone();
        next.rest.1 = self.rest.1.fold_anchor(unit, change)?;
        Ok(next)
    }

    /// This head holding `rows` as its anchor table (SHARD-v2 §5.1 §2): the rows of the anchor-table page a root names, which
    /// an install restores into the head its placement snapshot gives, since the snapshot carries no anchor.
    pub(crate) fn with_anchors(&self, rows: std::collections::BTreeMap<rtdb_value::unit_digest::UnitAnchorKey, UnitAnchor>) -> Self {
        let mut next = self.clone();
        next.rest.1 = self.rest.1.with_anchors(rows);
        next
    }

    /// Folds the marker `(unit, place)` of a write of this owner (SHARD-v2 §5.1 K3).
    pub fn fold_marker(&self, unit: &[u8; 32], place: rtdb_value::id::Place) -> Self {
        let mut next = self.clone();
        next.rest.1 = self.rest.1.fold_marker(unit, place);
        next
    }

    /// Joins the scopes a `Place` carried from its giver (SHARD-v2 §5.1 K13): the moved anchors, the markers of the places
    /// it met, and the giver's closures.
    pub fn with_carried_scopes(&self, carried: &CarriedScopes) -> Self {
        let mut next = self.clone();
        next.rest.1 = self.rest.1.with_carried_scopes(carried);
        next
    }

    /// Folds a keeper witness whose lower bound on now is `lo`, carried by a frame the head folds at its cut: the bound
    /// never falls, and the pins it passes expire.
    pub fn witnessed(&self, lo: Timestamp) -> Self {
        let mut next = self.clone();
        Arc::make_mut(&mut next.index).witness(lo);
        next
    }

    /// Folds one control section, which no transaction carries ([`IndexHead::is_control`]), logged at `version`. It
    /// routes through the same register operations [`Head::fold`] does, stamped at `version` so a pin records the
    /// version it was logged at, while the head's cut stays at the last transaction it folded: a control entry never
    /// advances the head (spec/history.allium `ControlEntryFoldsAtTheHead`). A refusal, a register cap exceeded
    /// included, leaves this head standing.
    pub fn fold_control(&self, section: &Section, version: u64) -> Result<Self> {
        if !IndexHead::is_control(section.family()) {
            return Err(invalid(format!("Section family {} is not a control section", section.family())));
        }
        let record = IndexFamily::decode(section)?.ok_or_else(|| invalid("A control section decodes to no index family"))?;
        let floor = match &record {
            IndexFamily::HistoryFloorRaised(raise) => Some(raise.position.0),
            _ => None,
        };
        let mut next = self.clone();
        let index = Arc::make_mut(&mut next.index);
        let cut = index.cut;
        index.cut = TimedCut { basis: Cut::new(cut.basis.database_id(), version), system_time: cut.system_time };
        index.fold(record, cut, &SchemaInventory::default())?;
        index.cut = cut;
        index.require_limits()?;
        // R79 §3.1: the Mark fold's trail and owner segment index are pruned at the history floor home's log raises, so every
        // replay of that log prunes alike (CR6). A database never placed holds no fold, and keeps its bytes.
        if let Some(floor) = floor {
            let history_floor = index.retention.raised.map_or(0, |raised| raised.position);
            next.rest.1 = next.rest.1.prune_mark_fold(floor).trim_hold_trail(floor, history_floor);
        }
        Ok(next)
    }
}

/// The single-publisher Monitor Object for full database head generations (Pass B §3.4, TB-39).
pub type DbHeadWatch = HeadWatch<HostRegisters>;

/// The read-only handle yielding `(TimedCut, Arc<IndexHead>)` with no accessor for `rest` (Pass B Invariant 17).
pub type DbHeadReader = HeadReader<HostRegisters>;

impl<R: RegisterSet<IndexHead>> Head<R> {
    /// The head at `cut` of a database that has folded nothing into its registers.
    pub fn new(cut: TimedCut, rest: R) -> Result<Self> {
        Self::validate_claims()?;
        Ok(Self { index: Arc::new(IndexHead::genesis(cut)), rest })
    }

    /// This head with the register caps `limits` (G20), which a host sets from its configuration.
    pub fn with_limits(mut self, limits: crate::meta::HeadLimits) -> Self {
        Arc::make_mut(&mut self.index).limits = limits;
        self
    }

    pub fn index(&self) -> &Arc<IndexHead> { &self.index }

    pub fn rest(&self) -> &R { &self.rest }

    /// Folds one entry at `cut`: its header's committed `system_time` and keeper `witness` first, then every
    /// read-relevant section into the index registers, then every other section into `rest`, which reads the entry's
    /// index fold as context. A refusal anywhere, a register cap exceeded included, leaves this head standing.
    pub fn fold(
        &self, cut: Cut, system_time: Option<Timestamp>, witness: Option<Timestamp>, entry: &Entry, inventory: &SchemaInventory,
    ) -> Result<Self>
    where R: Clone {
        let current = self.index.cut;
        if current.basis.database != cut.database || current.basis.version >= cut.version {
            return Err(invalid("The entry must advance the version of the same database"));
        }
        if system_time.is_none() && entry.section(TxBatch::NAME).is_some() {
            return Err(invalid("A transaction batch section requires a committed entry system time"));
        }
        if (entry.section(FenceEdits::NAME).is_some() || entry.section(SetGlobals::NAME).is_some())
            && entry.section(TxBatch::NAME).is_none() {
            return Err(invalid("Global edits require their ordered transaction batch"));
        }
        if entry.section(OwnerCounterEdit::NAME).is_some() && entry.section(TxBatch::NAME).is_none() {
            return Err(invalid("Owner counter adds require their ordered transaction batch"));
        }
        if entry.section(TenancyEdits::NAME).is_some() && entry.section(TxBatch::NAME).is_none() {
            return Err(invalid("Tenancy edits require their ordered transaction batch"));
        }
        if (entry.section(EdepStamp::NAME).is_some() || entry.section(EdepCoverSection::NAME).is_some())
            && (entry.section(TxBatch::NAME).is_none() || entry.section(Restored::NAME).is_some())
        {
            return Err(invalid("An erasure dependency stamp requires its ordered transaction batch"));
        }
        let system_time = system_time.unwrap_or(current.system_time);
        if system_time < current.system_time {
            return Err(invalid("The entry's system time regressed"));
        }
        let mut index = (*self.index).clone();
        index.cut = TimedCut { basis: cut, system_time };
        if let Some(lo) = witness {
            index.witness(lo);
        }
        let sliced = entry.decode_section::<SlicedDefinitions>()?;
        if sliced.is_some() && (entry.section(TableDefinitions::NAME).is_none() || entry.section(TxBatch::NAME).is_none()) {
            return Err(invalid("Sliced definitions require the companion definitions and transaction batch"));
        }
        let mut remaining = Vec::new();
        for section in entry.sections() {
            match IndexFamily::decode(section)? {
                Some(IndexFamily::TableDefinitions(edit)) => {
                    if let Some(sliced) = &sliced {
                        sliced.validate_count(edit.defines.len())?;
                    }
                    index.fold_table_definitions(edit.defines, sliced.as_ref(), edit.floor)?;
                }
                Some(record) => index.fold(record, current, inventory)?,
                None if section.family() == SlicedDefinitions::NAME => {}
                None => remaining.push(section),
            }
        }
        index.require_limits()?;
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

    /// The head whose cut and registers `snapshots` record.
    pub fn restore(snapshots: &Entry, inventory: &SchemaInventory) -> Result<Self> {
        Self::restore_through(snapshots, inventory, Version(0))
    }

    pub(crate) fn restore_through(snapshots: &Entry, inventory: &SchemaInventory, owner_frontier: Version) -> Result<Self> {
        Self::validate_claims()?;
        let rest_families = R::snapshot_families()?;
        for section in snapshots.sections() {
            if !IndexHead::SNAPSHOTS.contains(&section.family()) && !rest_families.contains(section.family()) {
                return Err(invalid(format!("Unclaimed register snapshot {}", section.family())));
            }
        }
        let index = Arc::new(IndexHead::restore_snapshots(snapshots, inventory, owner_frontier)?);
        let rest = R::restore(snapshots, &index)?;
        Ok(Self { index, rest })
    }

    fn validate_claims() -> Result<()> {
        let families = R::families()?;
        let snapshots = R::snapshot_families()?;
        if IndexHead::FAMILIES.iter().any(|family| families.contains(family))
            || IndexHead::SNAPSHOTS.iter().any(|family| snapshots.contains(family))
        {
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
            if previous.database != next.database || previous.version >= next.version {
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
                if index.cut.basis.database != cut.database {
                    return Err(invalid("The requested cut belongs to another database"));
                }
                if index.cut.basis.version >= cut.version {
                    return Ok((index.cut, Arc::clone(index)));
                }
                if state.closed {
                    return Err(Anomaly::from_code(crate::errors::WATCH_CLOSED, "The database head publisher closed"));
                }
            }
            changed.await;
        }
    }
}

impl<R: RegisterSet<IndexHead>> Clone for HeadReader<R> {
    fn clone(&self) -> Self { Self { publication: Arc::clone(&self.publication) } }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_FOLD, message)
}

#[cfg(test)]
mod tests {
    use super::*;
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
            Framed::encode(&admission).unwrap().into_untyped(),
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
            Framed::encode(&Entry::default()).unwrap().into_untyped(),
            Framed::encode(&admission).unwrap().into_untyped(),
        ]).unwrap();
        let folded = head.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap();
        assert_eq!(folded.rest(), &(SeesAdmission(true),));
        assert_eq!(head.rest(), &(SeesAdmission(false),));
        let snapshots = folded.snapshots().unwrap();
        let restored = Head::<(SeesAdmission,)>::restore(&snapshots, &inventory).unwrap();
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
        let inventory = crate::catalog::roots::host_inventory();
        let child = rtdb_value::coord::DatabaseId([2; 16]);
        let pinned = Entry::new(vec![
            Framed::encode(&ForkPinned::new(child, rtdb_value::coord::Lsn(5), [3; 32])).unwrap().into_untyped(),
        ]).unwrap();
        let after_pin = head.fold(Cut::new([1; 16], 1), None, None, &pinned, &inventory).unwrap();
        assert_eq!(after_pin.index().fork_pins().fork_pin(&child.0), Some(PinnedRoot { at: rtdb_value::coord::Lsn(5), root: [3; 32] }));

        let released = Entry::new(vec![
            Framed::encode(&ForkReleased { child }).unwrap().into_untyped(),
            Framed::encode(&ForkMaterialized { at: rtdb_value::coord::Version(5) }).unwrap().into_untyped(),
        ]).unwrap();
        let after_release = after_pin.fold(Cut::new([1; 16], 2), None, None, &released, &inventory).unwrap();
        assert_eq!(after_release.index().fork_pins().fork_pin(&child.0), None);
        assert!(after_release.index().fork_caps().is_empty());

        let retention = Entry::new(vec![
            Framed::encode(&HistoryWindow { micros: 60_000_000 }).unwrap().into_untyped(),
            Framed::encode(&HistoryPin {
                name: "nightly".into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None,
            }).unwrap().into_untyped(),
            Framed::encode(&Punctured {
                issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: rtdb_value::coord::Version(2),
            }).unwrap().into_untyped(),
        ]).unwrap();
        let after_retention = after_release.fold(Cut::new([1; 16], 3), None, None, &retention, &inventory).unwrap();
        assert_eq!(after_retention.index().history_window(), std::time::Duration::from_micros(60_000_000));
        assert_eq!(after_retention.index().history_pin("nightly").map(|pin| pin.time), Some(Timestamp(10)));
        assert_eq!(after_retention.index().catalog().punctured().len(), 1);

        let drop_pin = Entry::new(vec![
            Framed::encode(&HistoryPinReleased { name: "nightly".into() }).unwrap().into_untyped(),
        ]).unwrap();
        let after_drop = after_retention.fold(Cut::new([1; 16], 4), None, None, &drop_pin, &inventory).unwrap();
        assert!(after_drop.index().history_pin("nightly").is_none());
    }

    #[test]
    fn db_head_folds_index_and_host_registers_and_round_trips_protobuf_snapshots() {
        let inventory = crate::catalog::roots::host_inventory();
        let initial = DbHead::new(
            TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) },
            HostRegisters::default(),
        ).unwrap();
        let admission = initial.index().admitted().admissions(&inventory).unwrap().unwrap();
        let edit = crate::sections::CensusRegisterEdit {
            previous: 1,
            declaration: rtdb_format::census::CensusRegister::with_counters(2, Vec::new(), Vec::new()).unwrap(),
        };
        let census = crate::sections::CensusSnapshot {
            entries: vec![crate::sections::PersistedCensus { shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [7; 32] }],
        };
        let entry = Entry::new(vec![
            Framed::encode(&admission).unwrap().into_untyped(),
            Framed::encode(&HistoryWindow { micros: 120_000_000 }).unwrap().into_untyped(),
            Framed::encode(&ForkPinned::new(DatabaseId([2; 16]), rtdb_value::coord::Lsn(4), [9; 32])).unwrap().into_untyped(),
            Framed::encode(&edit).unwrap().into_untyped(),
            Framed::encode(&census).unwrap().into_untyped(),
        ]).unwrap();
        let folded = initial.fold(Cut::new([1; 16], 1), None, None, &entry, &inventory).unwrap();
        assert_eq!(folded.index().history_window(), std::time::Duration::from_micros(120_000_000));
        assert_eq!(folded.index().fork_pins().fork_pin(&[2; 16]), Some(PinnedRoot { at: rtdb_value::coord::Lsn(4), root: [9; 32] }));
        assert_eq!(folded.rest().0.register(), &edit.declaration);
        assert_eq!(folded.rest().0.register_at(0), &rtdb_format::census::CensusRegister::ungrouped());
        assert_eq!(folded.rest().0.persisted(), census.entries.as_slice());
        assert_eq!(folded.snapshots().unwrap_err().code.name, "rtdb.census/register-mismatch", "a head awaiting its census recount is not snapshotted");
        let stale = crate::census::CensusFold::empty(rtdb_format::census::CensusRegister::ungrouped());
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
            .chain([Framed::encode(&LiveRows::default()).unwrap().into_untyped()]).collect()).unwrap();
        assert_eq!(
            DbHead::restore(&uncounted, &inventory).unwrap_err().code.name,
            "rtdb.census/register-mismatch",
            "a census register restored over live rows counted under another declaration is refused",
        );

        // TB-6: a TxBatch section on an untimed entry is refused, while a timed entry advances system time.
        let tx = Entry::single(&TxBatch { payload: Vec::new(), objects: Vec::new() }).unwrap();
        assert_eq!(restored.fold(Cut::new([1; 16], 2), None, None, &tx, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
        let committed = restored.fold(Cut::new([1; 16], 2), Some(Timestamp(25)), None, &tx, &inventory).unwrap();
        assert_eq!(committed.index().cut(), TimedCut { basis: Cut::new([1; 16], 2), system_time: Timestamp(25) });
    }

    #[test]
    fn index_head_folds_a_restore_as_the_installed_fold_does_and_snapshots_every_register() {
        let inventory = crate::catalog::roots::host_inventory();
        let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), Some(Timestamp(800)), &Entry::default(), &inventory).unwrap();
        let restored = Entry::single(&Restored {
            cap: 300,
            position: rtdb_value::coord::Version(3),
            at: rtdb_value::coord::Lsn(9),
            root: [9; 32],
            kept: Some(rtdb_history::lineage::KeptFork { child: rtdb_value::coord::DatabaseId([2; 16]), name: "kept".into() }),
            scope_change: None,
            previous_marker: None,
        }).unwrap();
        let folded = head.fold(Cut::new([1; 16], 10), None, None, &restored, &inventory).unwrap();

        let installed = DbHead::genesis([1; 16])
            .advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap()
            .restored(RestoreRecord {
                position: 3, cap: Timestamp(300), at: 10, through: 9, root: [9; 32],
                kept: Some(KeptFork { child: [2; 16], name: "kept".into() }), scope_change: None, previous_marker: None,
            }).unwrap();
        assert_eq!(folded.index().fork_caps(), installed.fork_caps());
        assert_eq!(folded.index().restores(), installed.restores());
        assert_eq!(folded.index().fork_pins().fork_pin(&[2; 16]), installed.fork_pin(&[2; 16]));
        assert_eq!(folded.index().last_restore_marker(), Some(10));
        assert_eq!(folded.index().witnessed_lo(), Some(Timestamp(800)));

        let snapshots = folded.snapshots().unwrap();
        let restored_head = Head::<()>::restore(&snapshots, &inventory).unwrap();
        assert_eq!(restored_head.index().fork_caps(), folded.index().fork_caps());
        assert_eq!(restored_head.index().restores(), folded.index().restores());
        assert_eq!(restored_head.index().witnessed_lo(), Some(Timestamp(800)));
        assert_eq!(restored_head.snapshots().unwrap(), snapshots);

        let replayed = folded.fold(Cut::new([1; 16], 11), None, None, &restored, &inventory).unwrap_err();
        assert_eq!(replayed.code.name, "rtdb/restore-chain", "a second restore must name the first as its predecessor");
    }

    #[test]
    fn index_head_folds_a_transaction_s_definitions_then_its_scoped_hold_at_the_entry_s_cut() {
        use crate::scoped_hold::{HoldRequest, PublicationAddress, PublicationRow};
        let inventory = crate::catalog::roots::host_inventory();
        let table = TableRef::new("public", "docs");
        let definition = BranchTable { erasable: true, ..BranchTable::default() };
        let request = HoldRequest {
            id: [4; 16], owner: [5; 32], basis: Cut::new([1; 16], 0), valid_at: Timestamp(1), expires_at: Timestamp(500),
            publication: PublicationRow { table: table.clone(), id: rtdb_value::id::EntityId::String("p".into()) },
            publication_written: Cut::new([1; 16], 0),
        };
        let address = PublicationAddress { table: 3, iid: rtdb_value::id::Iid([6; 16]) };
        let entry = Entry::new(vec![
            Framed::encode(&TableDefinitions { floor: Timestamp::MIN, defines: vec![(table.clone(), definition.clone())] }).unwrap().into_untyped(),
            Framed::encode(&ScopedHoldEdit {
                observed_at: Timestamp(20), floor: Timestamp(5), change: HoldChange::Retain { request, address },
            }).unwrap().into_untyped(),
        ]).unwrap();
        let folded = initial(()).fold(Cut::new([1; 16], 1), Some(Timestamp(20)), None, &entry, &inventory).unwrap();
        assert_eq!(folded.index().table(&table), Some(&definition));
        assert_eq!(folded.index().defined_at(&table), Some(Cut::new([1; 16], 1)));
        assert_eq!(folded.index().scoped_hold([4; 16], [5; 32]).map(|hold| hold.publication), Some(address));
        assert_eq!(folded.index().oldest_scoped_hold_floor(), Some(Timestamp(5)));

        let release = Entry::single(&ScopedHoldEdit {
            observed_at: Timestamp(30), floor: Timestamp(5), change: HoldChange::Release { id: [4; 16], owner: [5; 32] },
        }).unwrap();
        let released = folded.fold(Cut::new([1; 16], 2), Some(Timestamp(30)), None, &release, &inventory).unwrap();
        assert!(released.index().scoped_hold([4; 16], [5; 32]).is_none());
        assert_eq!(released.index().table(&table), Some(&definition));
    }

    #[test]
    fn a_restored_head_refuses_a_missing_register_snapshot() {
        let inventory = crate::catalog::roots::host_inventory();
        let head = initial(());
        let snapshots = head.snapshots().unwrap();
        let without_lineage = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != Lineage::NAME).cloned().collect()).unwrap();
        assert_eq!(Head::<()>::restore(&without_lineage, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
        let without_cut = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != HeadCut::NAME).cloned().collect()).unwrap();
        assert_eq!(Head::<()>::restore(&without_cut, &inventory).unwrap_err().code.name, "rtdb.history/invalid-fold");
    }

    #[test]
    fn a_restored_head_stands_at_the_cut_its_snapshots_record() {
        let inventory = crate::catalog::roots::host_inventory();
        let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), None, &Entry::default(), &inventory).unwrap();
        let restored = Head::<()>::restore(&head.snapshots().unwrap(), &inventory).unwrap();
        assert_eq!(restored.index().cut(), TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) });
    }

    #[test]
    fn a_db_head_with_no_placement_map_snapshots_no_placement_and_restores_absent() {
        let inventory = crate::catalog::roots::host_inventory();
        let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
        let snapshots = head.snapshots().unwrap();
        assert!(snapshots.section(PlacementSnapshot::NAME).is_none(), "an empty ordering register records no placement snapshot");
        assert!(DbHead::restore(&snapshots, &inventory).unwrap().rest().1.is_absent());
        let absent = PlacementSnapshot(crate::proto::ShardPlacementSnapshot { version: Some(0), ..Default::default() });
        let recorded_absent = Entry::new(snapshots.sections().iter().cloned()
            .chain([Framed::encode(&absent).unwrap().into_untyped()]).collect()).unwrap();
        assert_eq!(DbHead::restore(&recorded_absent, &inventory).unwrap_err().code.name, "rtdb.history/absent-snapshot");
    }

    #[test]
    fn a_single_log_checkpoints_a_reservation_without_a_placement() {
        use rtdb_format::log_record::shard::{ReservationEvent, ShardRecord};
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName, reservation::{ConflictId, Footprint, Ticket}};

        let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
        let footprint = Footprint::encode_all(&[Footprint::Predicate(Predicate {
            table: TableName::new("app", "events").unwrap(),
            places: [b"one".to_vec()].into(),
            families: Default::default(),
            valid: ValidSelect::All,
            filter: None,
        })]).unwrap();
        let redeemed = ShardRecord::Reservation { sequence: 12, event: ReservationEvent::Redeemed {
            principal: [1; 32], requirement: rtdb_value::reservation::Requirement::clauses(&[[[2; 32]]], |set| set).unwrap(), lapse: 90, footprint,
            predecessor: 8, attempt: [3; 32], lease_micros: 80,
        } };
        let held = head.fold_shard_record(&redeemed, 9).unwrap();
        let inventory = crate::catalog::roots::host_inventory();
        let reopened = DbHead::restore(&held.snapshots().unwrap(), &inventory).unwrap();
        let placement = reopened.shard_placement();
        assert!(placement.is_absent());
        let ticket = Ticket::new([1; 16], 12, Timestamp(90));
        assert_eq!(placement.reservation_book(Timestamp(20), 0).unwrap().admit([1; 16], [1; 32], Some(&ticket), Timestamp(20)), Ok(Some(12)));
        let forged = Ticket::new([1; 16], 12, Timestamp(91));
        assert!(placement.reservation_book(Timestamp(20), 0).unwrap().admit([1; 16], [1; 32], Some(&forged), Timestamp(20)).is_err());

        let ended = reopened.fold_shard_record(
            &ShardRecord::Reservation { sequence: 12, event: ReservationEvent::Ended }, 10,
        ).unwrap();
        let restored = DbHead::restore(&ended.snapshots().unwrap(), &inventory).unwrap();
        let placement = restored.shard_placement();
        let book = placement.reservation_book(Timestamp(90), 0).unwrap();
        assert_eq!(book.sequence(), 12);
        assert!(book.is_empty());
        assert_eq!(placement.reservation_redemption(ConflictId { predecessor: 8, attempt: [3; 32] }).unwrap().lease_micros, 80);
    }

    #[test]
    fn a_pin_past_the_register_cap_refuses_capacity_and_keeps_the_head() {
        let inventory = crate::catalog::roots::host_inventory();
        let limits = crate::meta::HeadLimits { pins: 1, ..crate::meta::HeadLimits::default() };
        let head = initial(()).with_limits(limits);
        let pin = |name: &str| Framed::encode(&HistoryPin { name: name.into(), time: 10, expires: 100, after: None, original_at: None, cursor_started: None })
            .unwrap().into_untyped();
        let one = head.fold(Cut::new([1; 16], 1), None, None, &Entry::new(vec![pin("a")]).unwrap(), &inventory).unwrap();
        let refused = one.fold(Cut::new([1; 16], 2), None, None, &Entry::new(vec![pin("b")]).unwrap(), &inventory).unwrap_err();
        assert_eq!(refused.kind, rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::CapacityExceeded));
        assert!(refused.context.is_empty());
        assert!(one.index().history_pin("b").is_none());
    }

    #[test]
    fn a_db_head_folds_a_frame_s_shard_record_into_its_placement_map_and_restores_it() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        let inventory = crate::catalog::roots::host_inventory();
        let head = DbHead::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, HostRegisters::default()).unwrap();
        let place = Record::Shard(ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: None }], shard: ShardId(1), epoch: 1, seat: None,
        });
        let placed = head.fold_frame(Cut::new([1; 16], 1), None, None, &Entry::default(), &place, &inventory).unwrap();
        assert_eq!(placed.rest().1.version(), 1);
        assert_eq!(placed.rest().1.owner(rtdb_value::cell::Cell::in_place(rtdb_value::id::Place::At([0x50, 0, 0, 0]), 9)).shard, ShardId(1));
        let beacon = placed.fold_frame(Cut::new([1; 16], 2), None, None, &Entry::default(), &Record::Beacon, &inventory).unwrap();
        assert_eq!(beacon.rest().1, placed.rest().1);
        let restored = DbHead::restore(&beacon.snapshots().unwrap(), &inventory).unwrap();
        assert_eq!(restored.rest(), beacon.rest());
        let stale = Record::Shard(ShardRecord::Place { places: vec![], shard: ShardId(1), epoch: 0, seat: None });
        assert_eq!(beacon.fold_frame(Cut::new([1; 16], 3), None, None, &Entry::default(), &stale, &inventory).unwrap_err().code.name,
            PLACEMENT_INVALID);
        assert_eq!(beacon.index().cut().basis, Cut::new([1; 16], 2), "a refused frame leaves the head standing");
    }

    #[test]
    fn a_raised_floor_folds_as_a_control_section_survives_the_register_snapshot_and_never_falls() {
        let raise = |position, time| control_section(&HistoryFloorRaised { position: rtdb_value::coord::Version(position), time });
        assert!(IndexHead::is_control(HistoryFloorRaised::NAME));
        let head = DbHead::genesis([1; 16]).fold_control(&raise(5, 50), 7).unwrap();
        assert_eq!(head.raised_floor(), Some(RaisedFloor { position: 5, time: Timestamp(50) }));
        assert_eq!(head.fold_control(&raise(4, 60), 8).unwrap_err().code.name, crate::errors::HISTORY_FLOOR_LOWERED.name);
        let restored = DbHead::restore(&head.snapshots().unwrap(), &crate::catalog::roots::host_inventory()).unwrap();
        assert_eq!(restored.raised_floor(), head.raised_floor(), "a root image carries the raised floor");
    }

    /// R79 §3.1, CR6: a raised history floor prunes the Mark fold's trail leaves below the leaf in force at the floor, keeping
    /// every hash so the trail's root is unchanged; a database never placed holds no fold and is unchanged.
    #[test]
    fn a_raised_floor_prunes_the_mark_fold_trail_and_keeps_its_root() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};

        let raise = |position, time| control_section(&HistoryFloorRaised { position: rtdb_value::coord::Version(position), time });
        let never = DbHead::genesis([1; 16]);
        assert_eq!(never.fold_control(&raise(5, 50), 7).unwrap().shard_placement(), never.shard_placement(), "N = 1: no fold to prune");

        let place = |start: u32, epoch| ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: start.to_be_bytes(), end: Some((start + 1).to_be_bytes()) }],
            shard: ShardId(1), epoch, seat: None,
        };
        let placed = never.fold_shard_record(&place(5, 1), 10).unwrap().fold_shard_record(&place(5, 2), 20).unwrap()
            .fold_shard_record(&place(6, 2), 30).unwrap();
        let before = placed.shard_placement();
        assert_eq!(before.mark_fold_state().trail().len(), 3);
        let pruned = placed.fold_control(&raise(25, 50), 31).unwrap();
        let after = pruned.shard_placement();
        assert_eq!(after.mark_fold_state().trail().keys().copied().collect::<Vec<_>>(), [1, 2], "the leaf in force at the floor stays");
        assert_eq!(after.trail_root(), before.trail_root(), "pruning drops leaves, never hashes");
    }

    #[test]
    fn signed_row_addresses_survive_checkpoint_without_the_entry_and_trim_below_the_floor() {
        use crate::sections::RowAddress;
        use rtdb_value::{cell::Cell, coord::Version};

        let inventory = crate::catalog::roots::host_inventory();
        let address = RowAddress {
            table: TableRef::new("public", "notes"), cell: Cell::At(9), owner: 2, governed: true,
        };
        let record = |at, key| RowAddresses::from_writer([1; 16], Version(at), vec![(address.clone(), [key; 32])]).unwrap();
        let fold = |head: &Head<()>, at, record: &RowAddresses| {
            let entry = Entry::single(record).unwrap();
            head.fold(Cut::new([1; 16], at), Some(Timestamp(20)), None, &entry, &inventory)
        };
        let head = initial(());
        assert!(fold(&head, 4, &record(3, 5)).is_err());
        let head = fold(&head, 3, &record(3, 5)).unwrap();
        let head = fold(&head, 4, &record(4, 9)).unwrap();
        let snapshots = head.snapshots().unwrap();
        let checkpoint = Head::<()>::restore(&snapshots, &inventory).unwrap();
        assert_eq!(checkpoint.index().row_addresses(Version(1)..=Version(4)).cloned().collect::<Vec<_>>(),
            vec![record(3, 5), record(4, 9)]);

        let raise = Entry::single(&HistoryFloorRaised { position: Version(4), time: 20 }).unwrap();
        let head = checkpoint.fold(Cut::new([1; 16], 5), None, None, &raise, &inventory).unwrap();
        let checkpoint = Head::<()>::restore(&head.snapshots().unwrap(), &inventory).unwrap();
        assert_eq!(checkpoint.index().row_addresses(Version(1)..=Version(5)).cloned().collect::<Vec<_>>(), vec![record(4, 9)]);
    }

    #[test]
    fn local_event_slots_survive_a_checkpoint_with_no_rows_or_log_entries() {
        use crate::sections::RowSlot;
        use rtdb_value::coord::Version;

        let inventory = crate::catalog::roots::host_inventory();
        let table = TableRef::new("public", "notes");
        let slots = vec![
            RowSlot { table: table.clone(), writer_receipt: [2; 32] },
            RowSlot { table, writer_receipt: [7; 32] },
        ];
        let record = RowAddresses::from_local_slots([1; 16], Version(3), slots.clone()).unwrap();
        let head = initial(()).fold(Cut::new([1; 16], 3), Some(Timestamp(20)), None, &Entry::single(&record).unwrap(), &inventory).unwrap();
        let restored = Head::<()>::restore(&head.snapshots().unwrap(), &inventory).unwrap();
        let retained = restored.index().row_addresses(Version(3)..=Version(3)).next().unwrap();
        assert_eq!(retained.local_slots(), Some(slots.as_slice()));
        assert!(retained.rows().is_empty());
        assert!(retained.positioned_rows().is_none());
    }

    #[test]
    fn the_index_head_readers_answer_as_the_installed_fold_meta_does() {
        let inventory = crate::catalog::roots::host_inventory();
        let window = Entry::single(&HistoryWindow { micros: 60_000_000 }).unwrap();
        let head = initial(()).fold(Cut::new([1; 16], 9), Some(Timestamp(900)), Some(Timestamp(800)), &window, &inventory).unwrap();
        let restored = Entry::single(&Restored {
            cap: 300, position: rtdb_value::coord::Version(3), at: rtdb_value::coord::Lsn(9), root: [9; 32],
            kept: Some(rtdb_history::lineage::KeptFork { child: rtdb_value::coord::DatabaseId([2; 16]), name: "kept".into() }),
            scope_change: None, previous_marker: None,
        }).unwrap();
        let folded = head.fold(Cut::new([1; 16], 10), None, None, &restored, &inventory).unwrap();
        let installed = DbHead::genesis([1; 16])
            .fold_control(&control_section(&HistoryWindow { micros: 60_000_000 }), 9).unwrap()
            .advance(TimedCut { basis: Cut::new([1; 16], 9), system_time: Timestamp(900) }).unwrap()
            .restored(RestoreRecord {
                position: 3, cap: Timestamp(300), at: 10, through: 9, root: [9; 32],
                kept: Some(KeptFork { child: [2; 16], name: "kept".into() }), scope_change: None, previous_marker: None,
            }).unwrap();
        let index = folded.index();
        assert_eq!(index.readable_window(), installed.readable_window());
        assert_eq!(index.kept_name(&[2; 16]), installed.kept_name(&[2; 16]));
        assert_eq!(index.fork_pin(&[2; 16]), installed.fork_pin(&[2; 16]));
        assert_eq!(index.restore_coverage(0), installed.restore_coverage(0));
        assert_eq!(index.feed_restore(2, 10), installed.feed_restore(2, 10));
        assert_eq!(index.check_feed_resume(5).map_err(|refusal| refusal.code), installed.check_feed_resume(5).map_err(|refusal| refusal.code));
        assert_eq!(index.lineage_id(), installed.lineage_id());
        assert_eq!(index.inherited_cap(rtdb_value::coord::Version(4)), installed.inherited_cap(rtdb_value::coord::Version(4)));
        assert!(index.require_applied(Cut::new([1; 16], 10)).is_ok());
        assert_eq!(index.require_applied(Cut::new([1; 16], 11)).unwrap_err().code.name, "rtdb/unknown-basis");
        assert_eq!(index.require_applied(Cut::new([2; 16], 1)).unwrap_err().code.name, "rtdb/foreign-basis");
    }
}
