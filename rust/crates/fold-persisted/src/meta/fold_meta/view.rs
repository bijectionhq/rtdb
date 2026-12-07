use std::{collections::{BTreeMap, BTreeSet}, time::Duration};

use rtdb_history::lineage::fork_pins::PinnedRoot;

use super::{
    Absence, BranchTable, EraseRef, FeedRestore, FoldMeta, ForkCap, Restore, RestoreCoverage, SourcePhase,
};
use {
    rtdb_value::{id::{Iid, TableRef}, error::Result, timestamp::Timestamp, coord::Version, coord::Cut as Basis},
    crate::read::FeedBound,
    rtdb_budget::kernel::{ForkEdge, LineageId, EraseBy},
    rtdb_fold_core::ancestry::Ancestor,
    crate::scoped_hold::ScopedHold,
    rtdb_source_state::{Cursor, Frontier, PendingRelease, Position, UpstreamId},
};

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
    fn undone_restore(&self, position: u64) -> Option<rtdb_history::lineage::RestoreMark>;
    fn succeeds_loss(&self) -> Option<[u8; 16]>;

    fn changed_catalog(&self) -> Option<Basis>;
    fn defined_at(&self, table: &TableRef) -> Option<Basis>;
    fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable>;
    fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable>;
    fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64>;
    fn has_visibility_history(&self) -> bool;
    fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)>;
    fn tables_at(&self, time: Timestamp) -> impl Iterator<Item = (&TableRef, &BranchTable)>;

    fn explain_missing_key(&self, erased: bool) -> Result<Absence>;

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

    fn source_cursor(&self) -> Option<&Cursor>;
    fn source_frontier(&self) -> Option<&Frontier>;
    fn source_phase(&self, position: &Position) -> Result<SourcePhase>;
    fn source_reinstated(&self, table: &TableRef, iid: Iid) -> Option<&BTreeSet<EraseRef>>;
    fn source_replay_below(&self, upstream: &UpstreamId) -> Option<&Cursor>;
    fn source_pending_releases(&self) -> &BTreeMap<u64, PendingRelease>;
    fn source_final_lease_release(&self) -> Option<PendingRelease>;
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

    fn undone_restore(&self, position: u64) -> Option<rtdb_history::lineage::RestoreMark> { self.lineage.undone_restore(position) }

    fn succeeds_loss(&self) -> Option<[u8; 16]> { self.lineage.succeeds_loss() }

    fn changed_catalog(&self) -> Option<Basis> { self.definitions.changed_catalog() }

    fn defined_at(&self, table: &TableRef) -> Option<Basis> { self.definitions.defined_at(table) }

    fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable> {
        self.definitions.definition(table, self.lookup_basis(basis))
    }

    fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> {
        self.definitions.definition_at(table, time)
    }

    fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64> {
        self.definitions.group_count_epoch(table, constraint)
    }

    fn has_visibility_history(&self) -> bool { self.definitions.has_visibility_history() }

    fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.definitions.tables(self.lookup_basis(basis))
    }

    fn tables_at(&self, time: Timestamp) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.definitions.tables_at(time)
    }

    fn explain_missing_key(&self, erased: bool) -> Result<Absence> {
        super::missing_key::explain_missing_key(erased)
    }

    fn fork_pin(&self, child: &[u8; 16]) -> Option<PinnedRoot> { self.lineage.fork_pins.fork_pin(child) }

    fn fork_pins(&self) -> impl Iterator<Item = ([u8; 16], PinnedRoot)> + '_ { self.lineage.fork_pins.fork_pins() }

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

    fn source_cursor(&self) -> Option<&Cursor> { self.source.cursor() }

    fn source_frontier(&self) -> Option<&Frontier> { self.source.frontier() }

    fn source_phase(&self, position: &Position) -> Result<SourcePhase> { self.source.phase(position) }

    fn source_reinstated(&self, table: &TableRef, iid: Iid) -> Option<&BTreeSet<EraseRef>> {
        self.source.reinstated(table, iid)
    }

    fn source_replay_below(&self, upstream: &UpstreamId) -> Option<&Cursor> {
        self.source.replay_below(upstream)
    }

    fn source_pending_releases(&self) -> &BTreeMap<u64, PendingRelease> {
        self.source.pending_releases()
    }

    fn source_final_lease_release(&self) -> Option<PendingRelease> {
        self.source.final_lease_release()
    }
}
