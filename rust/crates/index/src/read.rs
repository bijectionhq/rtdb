//! The read law (IDEAL §4): `read(root, suffix, cut) → Read | Refusal`, the one entry every serving path and the
//! writer's resolver read a database through.
//!
//! The filters apply in this order:
//!
//! 1. the floor: a cut below the history floor refuses `rtdb/history-window`, and so does every later lowering of
//!    the read's system-time cap, since the snapshot carries the floor;
//! 2. definitions, resolved as of the cut;
//! 3. the fork and restore caps, which the root's file view carries per file;
//! 4. lineage erasures;
//! 5. custody revocation: every row a revoked group placed reads as absent;
//! 6. the missing-key law: a punctured key is absent where an erase or a revocation of this read explains it, and
//!    refuses `rtdb/unit-unreadable` otherwise.

use std::{collections::BTreeSet, ops::Deref, sync::Arc};

use rtdb_types::{Anomaly, Iid, Result, TableRef, Timestamp};

use crate::{HeadState, LineageErasures, Snapshot, StagedWrite, fold_meta::{BranchTable, FoldMeta, UNIT_UNREADABLE}, head::Cut};

pub const HISTORY_WINDOW: &str = "rtdb/history-window";

/// The writes a writer has decided above its durable root and not yet flushed, with the fold metadata they leave.
#[derive(Clone, Copy)]
pub struct Suffix<'a> {
    pub writes: &'a [Arc<StagedWrite>],
    pub meta: &'a Arc<FoldMeta>,
}

/// One read of a database at a cut, under every filter of the read law.
/// Only [`read`] makes one, so a path holding a `Read` cannot have skipped a filter.
#[derive(Clone, Debug)]
pub struct Read {
    head: HeadState,
    cut: Cut,
}

/// Reads `root`, and `suffix` above it, at `cut`.
/// A read over a suffix reads at its top, so `cut` is then the root's head.
pub fn read(root: &HeadState, suffix: Option<Suffix<'_>>, cut: Cut) -> Result<Read> {
    let floor = root.catalog.fold().read_floor();
    within_floor(cut, floor)?;
    let snapshot = root.snapshot.clone().with_read_floor(floor);
    let (snapshot, meta, placed_at) = match suffix {
        None if cut == root.cut() => (snapshot, Arc::clone(&root.meta), cut.basis),
        None => (snapshot.with_system_time_cap(Some(cut.system_time))?, Arc::clone(&root.meta), cut.basis),
        Some(suffix) => {
            if cut != root.cut() {
                return Err(Anomaly::fault("rtdb.index/suffix-cut", "A read over a suffix reads at the top of its root"));
            }
            (snapshot.with_staged(suffix.writes)?, Arc::clone(suffix.meta), suffix.meta.head().basis)
        }
    };
    let masks = masks(snapshot.lineage_erasures(), &meta, &snapshot, placed_at);
    let snapshot = snapshot.with_lineage_erasures(masks);
    Ok(Read { head: HeadState { snapshot, catalog: Arc::clone(&root.catalog), meta }, cut })
}

impl Read {
    pub fn cut(&self) -> Cut { self.cut }

    /// The filtered head a resolver decides against.
    pub fn head(&self) -> &HeadState { &self.head }

    pub fn snapshot(&self) -> &Snapshot { &self.head.snapshot }

    pub fn into_snapshot(self) -> Snapshot { self.head.snapshot }

    pub fn into_head(self) -> HeadState { self.head }

    pub fn meta(&self) -> &Arc<FoldMeta> { &self.head.meta }

    /// The tables live at the cut, with their definitions then.
    pub fn definitions(&self) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.head.meta.tables(self.cut.basis)
    }

    /// The definition of `table` at the cut, `None` where it was undefined or dropped then.
    pub fn definition(&self, table: &TableRef) -> Option<&BranchTable> {
        self.head.meta.definition(table, self.cut.basis).filter(|definition| !definition.dropped)
    }

    /// The missing-key law for a page of `table` holding iids `lower..=upper`, the oldest written at `oldest`: `Ok` where
    /// an erase or a revocation this read applies explains its key's absence, so that the page reads as absent.
    pub fn explain_missing_page(&self, table: &TableRef, lower: Iid, upper: Iid, oldest: Timestamp) -> Result<()> {
        explain_missing_page(self.snapshot(), table, lower, upper, oldest)
    }
}

impl Deref for Read {
    type Target = Snapshot;

    fn deref(&self) -> &Snapshot { &self.head.snapshot }
}

/// The missing-key law over a snapshot [`read`] made, whose masks hold its erases and revocations.
pub fn explain_missing_page(snapshot: &Snapshot, table: &TableRef, lower: Iid, upper: Iid, oldest: Timestamp) -> Result<()> {
    if snapshot.lineage_erasures().explains(table, lower, upper, oldest) { return Ok(()); }
    Err(Anomaly::fault(UNIT_UNREADABLE, format!("A page of {table} lost its key and no erase or revocation explains it")))
}

/// Refuses `rtdb/history-window` for a cut below `floor`, the oldest system time from which the files still hold
/// every version.
pub fn within_floor(cut: Cut, floor: Timestamp) -> Result<()> {
    if cut.system_time >= floor { return Ok(()); }
    Err(history_window(floor))
}

pub(crate) fn history_window(floor: Timestamp) -> Anomaly {
    Anomaly::incorrect(HISTORY_WINDOW,
        format!("The read's system time is before the database's retained history; the earliest readable system time is {} microseconds since the epoch", floor.0))
        .with_context("earliest-system-time", floor.0.into())
}

/// The erases `erased` names, with every row a revoked custody group had placed by `placed_at`.
fn masks(erased: &Arc<LineageErasures>, meta: &FoldMeta, snapshot: &Snapshot, placed_at: rtdb_types::rtdb_v1::Basis) -> Arc<LineageErasures> {
    let revoked = meta.custody_revocations().map(|(group, _)| group).collect::<BTreeSet<_>>();
    if revoked.is_empty() { return Arc::clone(erased); }
    let mut masks = (**erased).clone();
    for entry in meta.custody_placements(placed_at).filter(|entry| revoked.contains(&entry.group)) {
        let Some(occurrence) = entry.occurrence else { continue };
        let Some(table) = snapshot.table_catalog().table_of(occurrence.target.table) else { continue };
        masks.mask_revoked(table, occurrence.target.iid);
    }
    Arc::new(masks)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_types::{LineageKeys, kernel::Incarnation, rtdb_v1::Basis};

    use super::*;
    use crate::{catalog::PageCache, footprint::ErasedSubjects};

    fn head() -> HeadState {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        HeadState::empty(Incarnation([7; 32]), FoldMeta::new([7; 16]), &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)), Default::default(), LineageKeys::for_tests())
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    #[test]
    fn a_cut_below_the_floor_is_refused_history_window() {
        let cut = |time| Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(time) };
        within_floor(cut(500), Timestamp(500)).unwrap();
        let refused = within_floor(cut(499), Timestamp(500)).unwrap_err();
        assert_eq!(refused.code, HISTORY_WINDOW);
        assert_eq!(refused.context["earliest-system-time"], 500);
    }

    #[test]
    fn a_system_time_cap_below_the_floor_is_refused_history_window() {
        let head = head();
        let read = read(&head, None, head.cut()).unwrap();
        let floored = read.into_snapshot().with_read_floor(Timestamp(500));
        assert_eq!(floored.with_system_time_cap(Some(Timestamp(499))).unwrap_err().code, HISTORY_WINDOW,
            "a SNAPSHOT_TIME below the floor is refused where the cap is lowered");
    }

    #[test]
    fn index_resolution_at_a_past_cut_uses_that_cuts_definitions() -> Result<()> {
        use crate::{LiveIndex, fold_meta::FoldMetaEffect};
        use rtdb_types::{TransactionKey, TxId};
        let timed = |position, time| Cut { basis: Basis::new([7; 16], position), system_time: Timestamp(time) };
        let old = BranchTable { generation: 1, ..BranchTable::default() };
        let altered = BranchTable { generation: 2, ..BranchTable::default() };
        let meta = FoldMeta::new([7; 16]).advance(timed(1, 100))?
            .apply(FoldMetaEffect::Define { table: docs(), definition: old.clone() })?
            .advance(timed(2, 300))?
            .apply(FoldMetaEffect::Define { table: docs(), definition: altered.clone() })?;
        let empty = head();
        let live = LiveIndex::new(Some(TransactionKey { tx_id: TxId(2), system_time: Timestamp(300) }), Default::default());
        let snapshot = Snapshot::new(Arc::default(), Arc::clone(empty.catalog.table_catalog()), Arc::new(live), LineageKeys::for_tests());
        let root = HeadState { snapshot, catalog: empty.catalog, meta: Arc::new(meta) };
        assert_eq!(read(&root, None, timed(1, 100))?.definition(&docs()), Some(&old));
        assert_eq!(read(&root, None, root.cut())?.definition(&docs()), Some(&altered));
        Ok(())
    }

    #[test]
    fn a_punctured_page_reads_absent_only_where_an_erase_explains_it() {
        let head = head();
        let mut erased = LineageErasures::default();
        erased.add(&ErasedSubjects { t_e: Timestamp(20), tables: BTreeMap::from([(docs(), BTreeSet::from([Iid([5; 16])]))]) });
        let read = read(&head.with_lineage_erasures(Arc::new(erased)), None, head.cut()).unwrap();
        read.explain_missing_page(&docs(), Iid([0; 16]), Iid([9; 16]), Timestamp(10)).unwrap();
        let unexplained = |lower, upper, oldest| read.explain_missing_page(&docs(), Iid([lower; 16]), Iid([upper; 16]), Timestamp(oldest));
        assert_eq!(unexplained(6, 9, 10).unwrap_err().code, UNIT_UNREADABLE, "no erase names an iid of the page");
        assert_eq!(unexplained(0, 9, 21).unwrap_err().code, UNIT_UNREADABLE, "the page was written after the erase");
        assert_eq!(read.explain_missing_page(&TableRef::new("public", "notes"), Iid([0; 16]), Iid([9; 16]), Timestamp(10))
            .unwrap_err().code, UNIT_UNREADABLE, "an erase names its table");
    }
}
