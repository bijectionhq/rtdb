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
//! 5. custody revocation: each version a revoked group placed reads as absent, by the system time and valid time it
//!    was written with, and so does every protected version whose group cell names a revoked group, placed or not; a
//!    later version of the same entity written outside the group stays visible;
//! 6. the missing-key law: a page whose key is lost reads as absent only where the masks of this read hide every
//!    version it may hold, and refuses `rtdb/unit-unreadable` otherwise.
//!
//! The masks of filters 4 and 5 are one [`LineageErasures`], built once per fold-metadata version, erase set and table
//! catalog, and shared by every read over them.

use std::{collections::BTreeSet, ops::Deref, sync::Arc};

use parking_lot::Mutex;
use rtdb_format::{custody_group, data::{StoredEvent, StoredOperation}};
use rtdb_types::{Anomaly, HISTORY_WINDOW, Result, TableRef, Timestamp};

use crate::{HeadState, Snapshot, StagedWrite, TransactionBuffer, fold_meta::{BranchTable, FoldMeta, UNIT_UNREADABLE}, head::Cut};
use rtdb_index_catalog::TableCatalog;
use rtdb_index_mask::{LineageErasures, MissingPage, RevokedVersion};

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
    let (snapshot, meta) = match suffix {
        None if cut == root.cut() => (snapshot, Arc::clone(&root.meta)),
        None => (snapshot.with_system_time_cap(Some(cut.system_time))?, Arc::clone(&root.meta)),
        Some(suffix) => {
            if cut != root.cut() {
                return Err(Anomaly::fault("rtdb.index/suffix-cut", "A read over a suffix reads at the top of its root"));
            }
            (snapshot.with_staged(suffix.writes)?, Arc::clone(suffix.meta))
        }
    };
    let masks = meta.read_masks.masks(snapshot.lineage_erasures(), &meta, snapshot.shared_table_catalog());
    let snapshot = snapshot.with_lineage_erasures(masks);
    Ok(Read { head: HeadState { snapshot, catalog: Arc::clone(&root.catalog), meta }, cut })
}

/// `base` with the writes `buffer` holds over it, for the transaction buffering them to read its own writes.
/// `buffer` must have been opened on `base`'s snapshot, so that every filter `base` applied still applies.
pub fn with_own_writes(base: &Read, buffer: &TransactionBuffer) -> Result<Read> {
    let snapshot = buffer.snapshot()?;
    Ok(Read { head: HeadState { snapshot, catalog: Arc::clone(&base.head.catalog), meta: Arc::clone(&base.head.meta) }, cut: base.cut })
}

/// The masks of filters 4 and 5 a read of `root` applies at any cut: its lineage erasures with every custody revocation
/// of its fold metadata, for a path that reads events from `root` without a [`Read`].
pub fn masks(root: &HeadState) -> Arc<LineageErasures> {
    root.meta.read_masks.masks(root.snapshot.lineage_erasures(), &root.meta, root.snapshot.shared_table_catalog())
}

/// Applies lineage and custody masks to a decoded event while retaining erase markers.
pub fn hides_stored_event(masks: &LineageErasures, table: &TableRef, event: &StoredEvent) -> bool {
    if matches!(event.operation, StoredOperation::Erase) { return false; }
    let groups = masks.revoked_groups();
    masks.hides(table, event.iid, event.system_from, event.header().ordinal(), event.valid_time)
        || !groups.is_empty() && custody_group(event).is_some_and(|group| groups.contains(&group))
}

impl Read {
    pub fn cut(&self) -> Cut { self.cut }

    /// The filtered head a resolver decides against.
    pub fn head(&self) -> &HeadState { &self.head }

    pub fn snapshot(&self) -> &Snapshot { &self.head.snapshot }

    pub fn into_snapshot(self) -> Snapshot { self.head.snapshot }

    pub fn into_head(self) -> HeadState { self.head }

    /// The same read with its system-time cap lowered to `cap`, as SQL `SNAPSHOT_TIME` lowers it; refused below the
    /// floor.
    pub fn with_system_time_cap(mut self, cap: Option<Timestamp>) -> Result<Self> {
        self.head.snapshot = self.head.snapshot.with_system_time_cap(cap)?;
        Ok(self)
    }

    pub fn meta(&self) -> &Arc<FoldMeta> { &self.head.meta }

    /// The tables live at the cut, with their definitions then.
    pub fn definitions(&self) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.head.meta.definitions().tables(self.cut.basis)
    }

    /// The definition of `table` at the cut, `None` where it was undefined or dropped then.
    pub fn definition(&self, table: &TableRef) -> Option<&BranchTable> {
        self.head.meta.definitions().definition(table, self.cut.basis).filter(|definition| !definition.dropped)
    }

    /// The missing-key law for a page of `table` whose key is lost: `Ok` where the erases and revocations this read
    /// applies hide every version the page may hold, so that it reads as absent.
    pub fn explain_missing_page(&self, table: &TableRef, page: &MissingPage) -> Result<()> {
        explain_missing_page(self.snapshot(), table, page)
    }
}

impl Deref for Read {
    type Target = Snapshot;

    fn deref(&self) -> &Snapshot { &self.head.snapshot }
}

/// The missing-key law over a snapshot [`read`] made, whose masks hold its erases and revocations.
/// A page only some of whose versions are masked must still be decrypted, which a lost key forbids.
pub fn explain_missing_page(snapshot: &Snapshot, table: &TableRef, page: &MissingPage) -> Result<()> {
    if snapshot.lineage_erasures().explains(table, page) { return Ok(()); }
    Err(missing_page(table))
}

/// [`explain_missing_page`], and where it refuses, once more under [`Snapshot::remasked`]: an ancestor's erase may
/// have punctured the page's key while the snapshot's read of the ancestor's mark was still leased.
pub async fn explain_missing_page_remasked(snapshot: &Snapshot, table: &TableRef, page: &MissingPage) -> Result<()> {
    if snapshot.lineage_erasures().explains(table, page) { return Ok(()); }
    match snapshot.remasked().await? {
        Some(remasked) if remasked.explains(table, page) => Ok(()),
        _ => Err(missing_page(table)),
    }
}

fn missing_page(table: &TableRef) -> Anomaly {
    Anomaly::fault(UNIT_UNREADABLE, format!("A page of {table} lost its key and its erases and revocations do not mask every version it may hold"))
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

/// The masks of the reads over one fold-metadata version: built on the first read, and rebuilt only when a read brings
/// another erase set or table catalog.
#[derive(Default)]
pub(crate) struct MaskMemo(Mutex<Option<BuiltMasks>>);

struct BuiltMasks {
    erased: Arc<LineageErasures>,
    catalog: Arc<TableCatalog>,
    masks: Arc<LineageErasures>,
}

impl Clone for MaskMemo {
    fn clone(&self) -> Self { Self::default() }
}

impl std::fmt::Debug for MaskMemo {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("MaskMemo") }
}

impl MaskMemo {
    /// `erased`, with every version a revoked custody group of `meta` placed; `meta` is the version this memo is on.
    fn masks(&self, erased: &Arc<LineageErasures>, meta: &FoldMeta, catalog: &Arc<TableCatalog>) -> Arc<LineageErasures> {
        if meta.custody().revocations().next().is_none() { return Arc::clone(erased); }
        let mut built = self.0.lock();
        if let Some(built) = built.as_ref().filter(|built| Arc::ptr_eq(&built.erased, erased) && Arc::ptr_eq(&built.catalog, catalog)) {
            return Arc::clone(&built.masks);
        }
        let masks = Arc::new(revoked_masks(erased, meta, catalog));
        *built = Some(BuiltMasks { erased: Arc::clone(erased), catalog: Arc::clone(catalog), masks: Arc::clone(&masks) });
        masks
    }

    #[cfg(test)]
    fn built(&self) -> Option<Arc<LineageErasures>> { self.0.lock().as_ref().map(|built| Arc::clone(&built.masks)) }
}

/// `erased`, with every version a revoked custody group placed.
/// A revocation applies at every cut, so every placement the fold holds is masked, whatever the read's cut: one above
/// the cut is beyond the read's system time already.
fn revoked_masks(erased: &LineageErasures, meta: &FoldMeta, catalog: &TableCatalog) -> LineageErasures {
    let revoked = meta.custody().revocations().map(|(group, _)| group).collect::<BTreeSet<_>>();
    let mut masks = erased.clone();
    for group in &revoked { masks.mask_revoked_group(*group); }
    let mut tables = None;
    for entry in meta.custody().placements(meta.head().basis).filter(|entry| revoked.contains(&entry.group)) {
        let Some(occurrence) = entry.occurrence else { continue };
        let tables = tables.get_or_insert_with(|| catalog.tables_by_oid());
        let Some(table) = tables.get(&occurrence.target.table) else { continue };
        masks.mask_revoked(table, occurrence.target.iid,
            RevokedVersion { system_from: occurrence.written_at, valid: occurrence.target.valid });
    }
    masks
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_types::{Iid, LineageKeys, kernel::DatabaseId, rtdb_v1::Basis};

    use super::*;
    use crate::catalog::pages::read::PageCache;
    use rtdb_index_mask::ErasedSubjects;

    fn head() -> HeadState {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        HeadState::empty(DatabaseId([7; 32]), FoldMeta::new([7; 16]), &store,
            PageCache::new(rtdb_types::MemoryBudget::new(1 << 20)), Default::default(), LineageKeys::for_tests())
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    #[test]
    fn a_version_naming_a_revoked_group_is_hidden_whether_or_not_a_placement_records_it() {
        use rtdb_types::{StructFields, Value};
        let docs = TableRef::new("public", "docs");
        let version = |group: Option<[u8; 16]>, operation: fn(StructFields<Value>) -> StoredOperation| StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(10),
            valid_time: Interval::ALL, recency: None,
            operation: operation(StructFields::from_iter(group.map(|group| {
                (rtdb_format::CUSTODY_GROUP_COLUMN.into(), Value::Binary(group.to_vec()))
            }))),
        };
        let mut masks = LineageErasures::default();
        masks.mask_revoked_group([5; 16]);
        assert!(hides_stored_event(&masks, &docs, &version(Some([5; 16]), StoredOperation::Put)));
        assert!(!hides_stored_event(&masks, &docs, &version(Some([6; 16]), StoredOperation::Put)), "another group");
        assert!(!hides_stored_event(&masks, &docs, &version(None, StoredOperation::Put)), "an unprotected version");
        assert!(masks.is_empty(), "a revoked group is no erase a merge or a flush materialises");
    }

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

    fn page(lower: u8, upper: u8, system_from: (i64, i64)) -> MissingPage {
        MissingPage {
            iids: (Iid([lower; 16]), Iid([upper; 16])),
            system_from: (Timestamp(system_from.0), Timestamp(system_from.1)),
            valid: (Timestamp::MIN, Timestamp::MAX),
        }
    }

    #[test]
    fn a_punctured_page_reads_absent_only_where_the_masks_hide_every_version_it_may_hold() {
        let head = head();
        let mut erased = LineageErasures::default();
        erased.add(&ErasedSubjects { t_e: Timestamp(20), tables: BTreeMap::from([(docs(), BTreeMap::from([(Iid([5; 16]), u64::MAX)]))]) });
        let read = read(&head.with_lineage_erasures(Arc::new(erased)), None, head.cut()).unwrap();
        read.explain_missing_page(&docs(), &page(5, 5, (10, 20))).unwrap();
        let unreadable = |page: MissingPage| read.explain_missing_page(&docs(), &page).unwrap_err().code;
        assert_eq!(unreadable(page(6, 6, (10, 20))), UNIT_UNREADABLE, "no erase names the page's iid");
        assert_eq!(unreadable(page(5, 5, (10, 21))), UNIT_UNREADABLE, "a version was written after the erase");
        assert_eq!(unreadable(page(0, 9, (10, 20))), UNIT_UNREADABLE,
            "the erase masks only some of the page's versions, and a lost key forbids decrypting the rest");
        assert_eq!(read.explain_missing_page(&TableRef::new("public", "notes"), &page(5, 5, (10, 20))).unwrap_err().code,
            UNIT_UNREADABLE, "an erase names its table");
    }

    /// A root whose fold placed one protected version of `docs` at system time 100 in group `[5; 16]`, then revoked
    /// the group at 300.
    fn revoked_root() -> Result<(HeadState, Iid)> {
        use rtdb_types::{EntityId, Interval};
        use sha2::{Digest, Sha256};
        use crate::{LiveIndex, fold_meta::{Addresses, CustodyTarget, FoldMetaEffect, PlacedOccurrence}};
        use rtdb_index_catalog::TableCatalog;
        let catalog = TableCatalog::default().with_entries_for([docs()])?;
        let keys = LineageKeys::for_tests();
        let timed = |position, time| Cut { basis: Basis::new([7; 16], position), system_time: Timestamp(time) };
        let group = [5; 16];
        let meta = FoldMeta::new([7; 16]).advance(timed(1, 100))?
            .apply(FoldMetaEffect::CreateCustodyGroup { group })?
            .apply_above(FoldMetaEffect::ActivateCustodyOccurrence { group, occurrence: PlacedOccurrence {
                placement_id: [4; 16], target: CustodyTarget { table: docs(), id: EntityId::Integer(1), valid: Interval::from_micros(0, 1000)? },
                written: Basis::new([7; 16], 1), written_at: Timestamp(100), receipt_key: vec![9; 16], ordinal: 1,
                carrier_sha256: [1; 32], envelope_sha256: Sha256::digest(b"sealed").into(), reservation: None, link_sha256: None,
            } }, Timestamp::MIN, &Addresses::new(&catalog, &keys))?
            .advance(timed(2, 300))?
            .apply(FoldMetaEffect::RevokeCustodyGroup { group })?;
        let empty = head();
        let live = LiveIndex::new(Some(rtdb_types::TransactionKey { tx_id: rtdb_types::TxId(2), system_time: Timestamp(300) }), Default::default());
        let snapshot = Snapshot::new(Arc::default(), Arc::new(catalog), Arc::new(live), keys.clone());
        let iid = keys.table(&docs()).of(&EntityId::Integer(1));
        Ok((HeadState { snapshot, catalog: empty.catalog, meta: Arc::new(meta) }, iid))
    }

    #[test]
    fn a_revoked_group_hides_its_own_version_and_not_a_later_version_of_the_entity() -> Result<()> {
        use rtdb_types::Interval;
        let (root, iid) = revoked_root()?;
        let read = read(&root, None, root.cut())?;
        let masks = read.lineage_erasures();
        let placed = Interval::from_micros(0, 1000)?;
        assert!(masks.hides(&docs(), iid, Timestamp(100), 0, placed), "the version the revoked group placed");
        assert!(!masks.hides(&docs(), iid, Timestamp(200), 0, placed), "a later version written outside the group");
        assert!(!masks.hides(&docs(), iid, Timestamp(50), 0, placed), "an earlier version written outside the group");
        assert!(masks.by_mark(&docs()).is_empty(), "a revocation erases nothing");
        Ok(())
    }

    #[test]
    fn the_masks_are_built_once_across_many_reads_of_one_fold_version() -> Result<()> {
        let (root, _) = revoked_root()?;
        let first = read(&root, None, root.cut())?;
        let built = root.meta.read_masks.built().expect("the first read builds the masks");
        assert!(Arc::ptr_eq(first.lineage_erasures(), &built));
        for _ in 0..64 {
            let again = read(&root, None, root.cut())?;
            assert!(Arc::ptr_eq(again.lineage_erasures(), &built), "a later read shares the masks the first built");
        }
        let erased = root.with_lineage_erasures(Arc::new(LineageErasures::default()));
        assert!(!Arc::ptr_eq(read(&erased, None, erased.cut())?.lineage_erasures(), &built), "another erase set rebuilds them");
        Ok(())
    }
}
