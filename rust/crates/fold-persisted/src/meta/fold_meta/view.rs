use std::{collections::BTreeSet, time::Duration};

use super::{
    Absence, Addresses, BranchTable, CustodyPlacementEntry, CustodyReservation, EraseRef, FeedRestore,
    FoldMeta, ForkCap, PinnedRoot, Restore, RestoreCoverage, SourcePhase,
};
use {
    rtdb_value::{id::{EntityId, Iid, TableRef}, error::Result, timestamp::Timestamp, coord::Version, position::WireBasis as Basis},
    rtdb_log::applied_cut::FeedBound,
    rtdb_budget::kernel::{ForkEdge, LineageId, EraseBy},
    rtdb_fold_core::ancestry::Ancestor,
    crate::scoped_hold::ScopedHold,
    rtdb_format::source::{SourceCursor, SourcePosition},
    rtdb_store::writer::{StoreWriterClaim, StoreWriterHandoff},
};
use crate::custody_release::{CustodyCarrierAuthority, CustodyGroupId, CustodyReleaseRegistration, CustodyResponsePart};

/// Read operations over the metadata of one folded cut.
pub trait FoldMetaView {
    fn ancestors(&self) -> &[Ancestor];
    fn birth_edge(&self) -> Option<ForkEdge>;
    fn check_feed_resume(&self, after: u64) -> Result<()>;
    fn check_not_undone(&self, position: u64) -> Result<()>;
    fn fork_edge(&self) -> Option<ForkEdge>;
    fn feed_bound(&self, after: u64, upper: u64) -> Result<FeedBound>;
    fn feed_restore(&self, after: u64, upper: u64) -> FeedRestore;
    fn fork_caps(&self) -> &[ForkCap];
    fn fork_depth(&self) -> u32;
    fn lineage_id(&self) -> LineageId;
    fn inherited_cap(&self, capped_at: Version) -> Option<Timestamp>;
    fn kept_name(&self, child: &[u8; 16]) -> Option<&str>;
    fn last_restore_marker(&self) -> Option<u64>;
    fn restore_coverage(&self, floor: u64) -> RestoreCoverage;
    fn restores(&self) -> &[Restore];
    fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64;
    fn undone_restore(&self, position: u64) -> Option<rtdb_log::applied_cut::RestoreMark>;
    fn succeeds_loss(&self) -> Option<[u8; 16]>;

    fn changed_catalog(&self) -> Option<Basis>;
    fn defined_at(&self, table: &TableRef) -> Option<Basis>;
    fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable>;
    fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable>;
    fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64>;
    fn has_visibility_history(&self) -> bool;
    fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)>;
    fn tables_at(&self, time: Timestamp) -> impl Iterator<Item = (&TableRef, &BranchTable)>;

    fn check_custody_reservation(&self, group: CustodyGroupId, reservation: &CustodyReservation) -> Result<bool>;
    fn explain_missing_key(&self, erased: bool, group: Option<CustodyGroupId>) -> Result<Absence>;
    fn custody_group_live(&self, group: CustodyGroupId) -> Result<bool>;
    fn has_custody_address(&self, table: &TableRef, id: &EntityId, addresses: &Addresses<'_>) -> bool;
    fn has_custody_groups(&self) -> bool;
    fn has_custody_relation(&self, table: &TableRef, addresses: &Addresses<'_>) -> bool;
    fn latest_custody_revocation(&self) -> Option<Basis>;
    fn custody_origin(&self, group: CustodyGroupId) -> Option<[u8; 16]>;
    fn custody_origins(&self) -> impl Iterator<Item = (CustodyGroupId, [u8; 16])> + '_;
    fn custody_placements(&self, at: Basis) -> impl Iterator<Item = CustodyPlacementEntry<'_>> + '_;
    fn promoted_custody_registrations(
        &self, authority: CustodyCarrierAuthority, part: CustodyResponsePart,
        contributors: &BTreeSet<(CustodyGroupId, [u8; 32])>,
    ) -> Result<Vec<CustodyReleaseRegistration>>;
    fn custody_releases_drained(&self, group: CustodyGroupId) -> bool;
    fn custody_revocation(&self, group: CustodyGroupId) -> Option<Basis>;
    fn custody_revocations(&self) -> impl Iterator<Item = (CustodyGroupId, Basis)> + '_;
    fn revoked_custody_positions(&self) -> impl Iterator<Item = (CustodyGroupId, Version)> + '_;

    fn fork_pin(&self, child: &[u8; 16]) -> Option<PinnedRoot>;
    fn fork_pins(&self) -> impl Iterator<Item = ([u8; 16], PinnedRoot)> + '_;
    fn history_window(&self) -> Duration;
    fn live_scoped_hold_floor(&self, witnessed: Option<Timestamp>) -> Option<Timestamp>;
    fn oldest_scoped_hold_basis(&self) -> Option<u64>;
    fn oldest_scoped_hold_floor(&self) -> Option<Timestamp>;
    fn readable_window(&self) -> Duration;
    fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&ScopedHold>;

    fn earliest_erase_by(&self, position: u64) -> Option<Timestamp>;
    fn erase_by(&self, position: u64) -> EraseBy;
    fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64>;
    fn applied_revocation_mask(&self, ancestor: [u8; 16]) -> Option<u64>;

    fn source_cursor(&self) -> Option<&SourceCursor>;
    fn source_phase(&self, position: SourcePosition) -> SourcePhase;
    fn source_reinstated(&self, table: &TableRef, iid: Iid) -> Option<&BTreeSet<EraseRef>>;
    fn source_replay_below(&self) -> Option<&SourceCursor>;

    fn store_history_floor(&self) -> u64;
    fn last_store_reading(&self) -> Option<Timestamp>;

    fn current_writer_handoff(&self) -> Option<StoreWriterHandoff>;
    fn has_store_writer_fences(&self) -> bool;
    fn writer_claim_at(&self, position: u64) -> Option<StoreWriterClaim>;
    fn writer_fence_position(&self) -> Option<u64>;
    fn writer_handoff_at(&self, position: u64) -> Option<StoreWriterHandoff>;
}

impl FoldMetaView for FoldMeta {
    fn ancestors(&self) -> &[Ancestor] { self.lineage.ancestors() }

    fn birth_edge(&self) -> Option<ForkEdge> { self.lineage.birth_edge() }

    fn check_feed_resume(&self, after: u64) -> Result<()> { self.lineage.check_feed_resume(after) }

    fn check_not_undone(&self, position: u64) -> Result<()> { FoldMeta::check_not_undone(self, position) }

    fn fork_edge(&self) -> Option<ForkEdge> { self.lineage.edge() }

    fn feed_bound(&self, after: u64, upper: u64) -> Result<FeedBound> { self.lineage.feed_bound(after, upper) }

    fn feed_restore(&self, after: u64, upper: u64) -> FeedRestore { self.lineage.feed_restore(after, upper) }

    fn fork_caps(&self) -> &[ForkCap] { self.lineage.fork_caps() }

    fn fork_depth(&self) -> u32 { self.lineage.fork_depth() }

    fn lineage_id(&self) -> LineageId { self.lineage.id() }

    fn inherited_cap(&self, capped_at: Version) -> Option<Timestamp> { self.lineage.inherited_cap(capped_at) }

    fn kept_name(&self, child: &[u8; 16]) -> Option<&str> { self.lineage.kept_name(child) }

    fn last_restore_marker(&self) -> Option<u64> { self.lineage.last_restore_marker() }

    fn restore_coverage(&self, floor: u64) -> RestoreCoverage { self.lineage.restore_coverage(floor) }

    fn restores(&self) -> &[Restore] { self.lineage.restores() }

    fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64 { self.lineage.surviving_position_at(position, time) }

    fn undone_restore(&self, position: u64) -> Option<rtdb_log::applied_cut::RestoreMark> { self.lineage.undone_restore(position) }

    fn succeeds_loss(&self) -> Option<[u8; 16]> { self.lineage.succeeds_loss() }

    fn changed_catalog(&self) -> Option<Basis> { self.definitions.changed_catalog() }

    fn defined_at(&self, table: &TableRef) -> Option<Basis> { self.definitions.defined_at(table) }

    fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable> {
        self.definitions.definition(table, basis)
    }

    fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> {
        self.definitions.definition_at(table, time)
    }

    fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64> {
        self.definitions.group_count_epoch(table, constraint)
    }

    fn has_visibility_history(&self) -> bool { self.definitions.has_visibility_history() }

    fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)> { self.definitions.tables(basis) }

    fn tables_at(&self, time: Timestamp) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.definitions.tables_at(time)
    }

    fn check_custody_reservation(&self, group: CustodyGroupId, reservation: &CustodyReservation) -> Result<bool> {
        self.custody.check_reservation(group, reservation)
    }

    fn explain_missing_key(&self, erased: bool, group: Option<CustodyGroupId>) -> Result<Absence> {
        self.custody.explain_missing_key(erased, group)
    }

    fn custody_group_live(&self, group: CustodyGroupId) -> Result<bool> { self.custody.group_live(group) }

    fn has_custody_address(&self, table: &TableRef, id: &EntityId, addresses: &Addresses<'_>) -> bool {
        self.custody.has_address(table, id, addresses)
    }

    fn has_custody_groups(&self) -> bool { self.custody.has_groups() }

    fn has_custody_relation(&self, table: &TableRef, addresses: &Addresses<'_>) -> bool {
        self.custody.has_relation(table, addresses)
    }

    fn latest_custody_revocation(&self) -> Option<Basis> { self.custody.latest_revocation() }

    fn custody_origin(&self, group: CustodyGroupId) -> Option<[u8; 16]> { self.custody.origin(group) }

    fn custody_origins(&self) -> impl Iterator<Item = (CustodyGroupId, [u8; 16])> + '_ { self.custody.origins() }

    fn custody_placements(&self, at: Basis) -> impl Iterator<Item = CustodyPlacementEntry<'_>> + '_ {
        self.custody.placements(at)
    }

    fn promoted_custody_registrations(
        &self, authority: CustodyCarrierAuthority, part: CustodyResponsePart,
        contributors: &BTreeSet<(CustodyGroupId, [u8; 32])>,
    ) -> Result<Vec<CustodyReleaseRegistration>> {
        self.custody.promoted_registrations(authority, part, contributors)
    }

    fn custody_releases_drained(&self, group: CustodyGroupId) -> bool { self.custody.releases_drained(group) }

    fn custody_revocation(&self, group: CustodyGroupId) -> Option<Basis> { self.custody.revocation(group) }

    fn custody_revocations(&self) -> impl Iterator<Item = (CustodyGroupId, Basis)> + '_ { self.custody.revocations() }

    fn revoked_custody_positions(&self) -> impl Iterator<Item = (CustodyGroupId, Version)> + '_ {
        self.custody.revoked_positions()
    }

    fn fork_pin(&self, child: &[u8; 16]) -> Option<PinnedRoot> { self.retention.fork_pin(child) }

    fn fork_pins(&self) -> impl Iterator<Item = ([u8; 16], PinnedRoot)> + '_ { self.retention.fork_pins() }

    fn history_window(&self) -> Duration { self.retention.history_window() }

    fn live_scoped_hold_floor(&self, witnessed: Option<Timestamp>) -> Option<Timestamp> {
        self.retention.live_scoped_hold_floor(witnessed)
    }

    fn oldest_scoped_hold_basis(&self) -> Option<u64> { self.retention.oldest_scoped_hold_basis() }

    fn oldest_scoped_hold_floor(&self) -> Option<Timestamp> { self.retention.oldest_scoped_hold_floor() }

    fn readable_window(&self) -> Duration { self.retention.readable_window() }

    fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&ScopedHold> { self.retention.scoped_hold(id, owner) }

    fn earliest_erase_by(&self, position: u64) -> Option<Timestamp> { self.erasure.earliest_erase_by(position) }

    fn erase_by(&self, position: u64) -> EraseBy { self.erasure.erase_by(position) }

    fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64> { self.erasure.applied_erase_mask(ancestor) }

    fn applied_revocation_mask(&self, ancestor: [u8; 16]) -> Option<u64> {
        self.erasure.applied_revocation_mask(ancestor)
    }

    fn source_cursor(&self) -> Option<&SourceCursor> { self.source.cursor() }

    fn source_phase(&self, position: SourcePosition) -> SourcePhase { self.source.phase(position) }

    fn source_reinstated(&self, table: &TableRef, iid: Iid) -> Option<&BTreeSet<EraseRef>> {
        self.source.reinstated(table, iid)
    }

    fn source_replay_below(&self) -> Option<&SourceCursor> { self.source.replay_below() }

    fn store_history_floor(&self) -> u64 { self.store.history_floor() }

    fn last_store_reading(&self) -> Option<Timestamp> { self.store.last_reading() }

    fn current_writer_handoff(&self) -> Option<StoreWriterHandoff> { self.store.writers().current_writer_handoff() }

    fn has_store_writer_fences(&self) -> bool { !self.store.writers().is_empty() }

    fn writer_claim_at(&self, position: u64) -> Option<StoreWriterClaim> { self.store.writers().writer_claim_at(position) }

    fn writer_fence_position(&self) -> Option<u64> { self.store.writers().writer_fence_position() }

    fn writer_handoff_at(&self, position: u64) -> Option<StoreWriterHandoff> {
        self.store.writers().writer_handoff_at(position)
    }
}
