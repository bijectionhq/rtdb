//! The read law (IDEAL §4): `read(root, suffix, cut) → Read | Refusal`, the one entry every serving path and the
//! writer's resolver read a database through.
//!
//! The filters apply in this order:
//!
//! 1. the floor: a cut or system-time cap below the time floor refuses `rtdb/history-window`.
//!    An exact single-log version below the raised version floor refuses `rtdb/cut-retired`;
//! 2. definitions, resolved as of the cut;
//! 3. the fork and restore caps, which the root's file view carries per file;
//! 4. lineage erasures;
//! 5. the missing-key law: a page whose key is lost reads as absent only where the masks of this read hide every
//!    version it may hold, and refuses `rtdb/unit-unreadable` otherwise.

use rtdb_unit_store::unit_store::UnitStore;
pub mod capture;
pub mod partition_share;
pub use capture::{AdmittedCut, AdmittedRead, AdmittedShards, CapturePins, DatabaseCapture, HeldOwner, NonEmpty, OwnerPin, Partition, PartitionPin, basis_for_window, temporal_basis_for, temporal_basis_for_read};

use std::{ops::Deref, sync::Arc};

use rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};

use crate::HeadState;
use crate::live::TransactionBuffer;
use crate::snapshot::{Snapshot, history_window};
use crate::live::StagedWrite;
use rtdb_history::lineage::RestoreMark;
use rtdb_value::coord::TimedCut as Cut;
use crate::{history::DbHead, meta::BranchTable};
use crate::history::UNIT_UNREADABLE;
use rtdb_fold_core::erasure::{LineageErasures, MissingPage};

/// What one change-feed page over `(after, upper]` reports of the restores: the marker it delivers ahead of any
/// batch, and the position it reads through. A page stops at the next restore's `position`, recorded as `stop`, so
/// that the next page from there reports that restore before reading past its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedBound {
    pub restored: Option<RestoreMark>,
    pub through: u64,
    pub stop: Option<RestoreMark>,
}

/// The writes a writer has decided above its durable root and not yet flushed, with the fold metadata they leave.
#[derive(Clone, Copy)]
pub struct Suffix<'a> {
    pub writes: &'a [Arc<StagedWrite>],
    pub meta: &'a Arc<DbHead>,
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
    let floor = root.catalog().fold().read_floor();
    within_floor(cut, floor)?;
    check_single_log_floor(&root.meta, cut)?;
    let snapshot = root.snapshot().clone().with_read_floor(floor);
    if suffix.is_none() && cut != root.cut() {
        root.meta.check_not_undone(cut.basis.position())?;
    }
    let reads_suffix = suffix.is_some();
    let (snapshot, meta) = match suffix {
        None if cut == root.cut() => (snapshot, Arc::clone(&root.meta)),
        None => (snapshot.with_system_time_cap(Some(cut.system_time))?.with_position_cap(cut.basis.version()), Arc::clone(&root.meta)),
        Some(suffix) => {
            if cut != root.cut() {
                return Err(Anomaly::from_code(crate::errors::SUFFIX_CUT, "A read over a suffix reads at the top of its root"));
            }
            (snapshot.with_staged(suffix.writes)?, Arc::clone(suffix.meta))
        }
    };
    let masks = Arc::clone(snapshot.lineage_erasures());
    let label_version = if reads_suffix { meta.head().basis.version() } else { cut.basis.version() };
    let label_columns = label_columns_at(&meta, label_version);
    let snapshot = snapshot.with_lineage_erasures(masks).with_label_columns(label_columns);
    Ok(Read { head: HeadState::new(snapshot, Arc::clone(root.catalog()), meta), cut })
}

fn label_columns_at(meta: &DbHead, version: rtdb_value::coord::Version) -> std::collections::BTreeMap<TableRef, String> {
    meta.tables_at_version(version)
        .filter_map(|(table, definition)| {
            definition.visibility.as_ref().map(|visibility| (table.clone(), visibility.column.clone()))
        })
        .collect()
}

/// Refuses `rtdb/erased-since-basis` where any table in `tables` was erased after `cut` by an erase the read's
/// masks do not yet hold, while a file or the live index may still hold the erased rows.
pub async fn check_erasure_pending(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<()> {
    let masks = head.snapshot().lineage_erasures();
    for table in tables {
        let Some(erase) = head.catalog().last_erase(table).filter(|erase| erase.0 > cut.basis.position()) else {
            continue;
        };
        if masks.hold_erase_at(head.meta.ancestors(), erase.0) {
            continue;
        }
        let mut live = head.live().table_segments(table);
        if head.catalog().tries(table).await?.files().iter().any(|file| file.tainted)
            || live.try_fold(false, |held, segment| Ok::<_, Anomaly>(held || segment.holds_erase()?))?
        {
            return Err(Anomaly::from_code(
                crate::errors::ERASED_SINCE_BASIS,
                format!("Table {table} was erased after the read's cut by an erase whose ledger entry the read does not hold yet"),
            ));
        }
    }
    Ok(())
}

/// Opens `head` at `cut` with `tables` resident under the read law, refusing `rtdb/erased-since-basis` before
/// exposing any table whose post-cut erase is not yet carried by the head's masks.
pub async fn open(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<Read> {
    check_erasure_pending(head, cut, tables).await?;
    read(&head.make_resident(tables).await?, None, cut)
}

/// `base` with the writes `buffer` holds over it, for the transaction buffering them to read its own writes.
/// `buffer` must have been opened on `base`'s snapshot, so that every filter `base` applied still applies.
pub fn with_own_writes(base: &Read, buffer: &TransactionBuffer<Snapshot>) -> Result<Read> {
    let snapshot = buffer.snapshot()?;
    Ok(Read { head: HeadState::new(snapshot, Arc::clone(base.head.catalog()), Arc::clone(&base.head.meta)), cut: base.cut })
}

/// `part`, one shard's part of a read across shards at its own last batch at or below the read's version, read at the
/// read's `cut` (SHARD-v1 §4): its shard wrote nothing between the two, so it reads the same rows and definitions, and
/// a claim on it is scoped at the version every part reads at. Refuses a `cut` of another database or below `part`'s.
pub fn part_at(part: &Read, cut: Cut) -> Result<Read> {
    if cut.basis.database_id() != part.cut.basis.database_id() || cut.basis.position() < part.cut.basis.position() {
        return Err(Anomaly::from_code(crate::errors::PART_CUT, "A shard's part is read at its read's version, at or above its own"));
    }
    Ok(Read { head: part.head.clone(), cut })
}

/// `part`, another shard's part of the read across shards `buffer`'s transaction resolves against (SHARD-v1 §4, §6.2),
/// with the writes `buffer` holds layered over it as [`with_own_writes`] layers them over its base. Every filter `part`
/// applied still applies: its snapshot carries them.
pub fn with_own_writes_over(part: &Read, buffer: &TransactionBuffer<Snapshot>) -> Result<Read> {
    let snapshot = buffer.snapshot_over(part.head.snapshot())?;
    Ok(Read { head: HeadState::new(snapshot, Arc::clone(part.head.catalog()), Arc::clone(&part.head.meta)), cut: part.cut })
}

/// The lineage erasure masks a read of `root` applies at any cut, for a path that reads events from `root` without a [`Read`].
pub fn masks(root: &HeadState) -> Arc<LineageErasures> {
    Arc::clone(root.snapshot().lineage_erasures())
}

/// The published text statistics of `place` under `key` at the cut `(at, system_time)` that `head` holds, summed over the
/// visibility labels `access` admits (SHARD-v2 ix-stats, R36): the one function a single database's read and a pinned
/// cut's owner both sum through, so an owner's partitions are admitted by the same code at any N. `None` where the head
/// holds no statistics for the place at that cut (a masked ancestor, a different visibility declaration, a due expiry, or
/// a reader the table hides it from), and the reader falls back to the exact summary. `limit` bounds the place-label
/// epochs this call may admit; the caller subtracts what it used from the whole read's budget.
pub fn published_text_statistics(
    head: &HeadState, erasures: &LineageErasures, key: &rtdb_index::section::SectionKey, place: &[u8],
    terms: &[&[u8]], access: rtdb_value::labels::RowAccess<'_>, at: rtdb_value::coord::Version, system_time: Timestamp, limit: usize,
) -> std::result::Result<Option<rtdb_index::text::epochs::PublishedStatistics>, rtdb_index::text::epochs::PartitionLimit> {
    published_text_statistics_at_clock(head, erasures, key, place, terms, access, at, system_time, system_time, limit)
}

/// Admits one place's epochs at its captured cut. Its next validity or expiry boundary is checked
/// against the read's clock, while the visibility declaration is always selected at the system cut.
pub fn published_text_statistics_at_clock(
    head: &HeadState, erasures: &LineageErasures, key: &rtdb_index::section::SectionKey, place: &[u8],
    terms: &[&[u8]], access: rtdb_value::labels::RowAccess<'_>, at: rtdb_value::coord::Version,
    system_time: Timestamp, clock: Timestamp, limit: usize,
) -> std::result::Result<Option<rtdb_index::text::epochs::PublishedStatistics>, rtdb_index::text::epochs::PartitionLimit> {
    use rtdb_value::labels::RowAccess;

    if !head.meta.admits_text_statistics(&key.table, erasures) {
        return Ok(None);
    }
    // An issuer's coordinates cannot certify a fork's historical text epochs.
    // Exact summaries net the signed entries under the captured unit mask.
    if erasures.has_inherited_unit_masks() && !crate::snapshot::unit_mask_columns(erasures, &key.table).is_empty() {
        return Ok(None);
    }
    if erasures.table(&key.table).is_some_and(|table| {
        table.exact().any(|(_, _, erased_at)| erased_at > (system_time, at.0))
            || table.marks().any(|(_, mark)| (mark.time, mark.version) > (system_time, at.0))
    }) {
        return Ok(None);
    }
    if erasures.boundaries(&key.table).is_some_and(|rows| {
        rows.values().flatten().any(|boundary| {
            head.meta.erase_on_history(boundary.issuer, boundary.version.0).is_none_or(|erased_at| erased_at > at)
        })
    }) {
        return Ok(None);
    }
    let visibility = rtdb_value::labels::Visibility::builtin(&key.table)
        .or_else(|| head.meta.definition_at_version(&key.table, at)?.visibility.as_ref())
        .map(|held| held.column.as_str());
    let Some(epochs) = head.meta.text_epochs(key, place).filter(|epochs| epochs.matches_visibility(visibility)) else {
        return Ok(None);
    };
    let lineage = head.snapshot().lineage_keys();
    let terms: Vec<_> = terms.iter().map(|term| lineage.text_statistics_term(&key.identity, place, term)).collect();
    let allowed = match access {
        RowAccess::All => None,
        RowAccess::Labels(labels) => Some(labels.iter().filter(|label| !label.is_empty())
            .map(|label| Some(lineage.text_statistics_label(label)))),
        RowAccess::Hidden => return Ok(None),
    };
    epochs.select(at, clock.0, allowed, &terms, limit)
}

impl Read {
    pub fn cut(&self) -> Cut { self.cut }

    /// The filtered head a resolver decides against.
    pub fn head(&self) -> &HeadState { &self.head }

    pub fn snapshot(&self) -> &Snapshot { self.head.snapshot() }

    pub fn into_snapshot(self) -> Snapshot { self.head.into_snapshot() }

    pub fn into_head(self) -> HeadState { self.head }

    /// The same read with its system-time cap lowered to `cap`, as SQL `SNAPSHOT_TIME` lowers it; refused below the
    /// floor.
    pub fn with_system_time_cap(self, cap: Option<Timestamp>) -> Result<Self> {
        let Self { head, cut } = self;
        let (catalog, meta) = (Arc::clone(head.catalog()), Arc::clone(&head.meta));
        let snapshot = head.into_snapshot().with_system_time_cap(cap)?;
        Ok(Self { head: HeadState::new(snapshot, catalog, meta), cut })
    }

    pub fn meta(&self) -> &Arc<DbHead> { &self.head.meta }

    /// The tables live at the cut, with their definitions then.
    pub fn definitions(&self) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.head.meta.definitions().tables(self.head.meta.lookup_basis(self.cut.basis))
    }

    /// The definition of `table` at the cut, `None` where it was undefined or dropped then.
    pub fn definition(&self, table: &TableRef) -> Option<&BranchTable> {
        self.head.meta.definitions().definition(table, self.head.meta.lookup_basis(self.cut.basis)).filter(|definition| !definition.dropped)
    }

    /// The missing-key law for a page of `table` whose key is lost: `Ok` where the erases and revocations this read
    /// applies hide every version the page may hold, so that it reads as absent.
    pub fn explain_missing_page(&self, table: &TableRef, page: &MissingPage) -> Result<()> {
        explain_missing_page(self.snapshot(), table, page)
    }
}

impl rtdb_fold_core::erasure::EraseBasis for Read {
    fn erase_position(&self) -> u64 { self.head().cut().basis.position() }
    fn erase_masks(&self) -> Arc<LineageErasures> { Arc::clone(self.snapshot().lineage_erasures()) }
}

impl Deref for Read {
    type Target = Snapshot;

    fn deref(&self) -> &Snapshot { self.head.snapshot() }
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
    Anomaly::from_code(rtdb_blob::error::UNIT_UNREADABLE, format!("A page of {table} lost its key and its erases do not mask every version it may hold"))
}

/// Refuses `rtdb/history-window` for a cut below `floor`, the oldest system time from which the files still hold
/// every version.
pub fn within_floor(cut: Cut, floor: Timestamp) -> Result<()> {
    if cut.system_time >= floor { return Ok(()); }
    Err(history_window(floor))
}

/// On a placed read the raised version gates the global selection.
/// The owner batch contributing its rows may precede the global version.
fn check_single_log_floor(meta: &DbHead, cut: Cut) -> Result<()> {
    if meta.shard_placement().is_absent() {
        meta.check_retained_version(cut.basis.version())?;
    }
    Ok(())
}

/// A read of `snapshot` alone, under an empty catalog over an in-memory store and empty fold metadata: no floor,
/// definition, cap or revocation of a real database applies beyond what the snapshot carries.
/// It scans a snapshot built by hand through the one read entry; a served database is never read this way.
pub fn over_bare_snapshot(snapshot: Snapshot) -> Read {
    let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
    let catalog = crate::catalog::BoundedCatalog::empty(
        rtdb_value::coord::SpaceId([0; 32]), snapshot.table_catalog().clone(), store, snapshot.lineage_keys().object_names().clone(),
        crate::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
    );
    let root = HeadState::new(snapshot, Arc::new(catalog), Arc::new(DbHead::genesis([0; 16])));
    read(&root, None, root.cut()).expect("a bare snapshot has no floor to refuse")
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::HISTORY_WINDOW;
    use std::collections::BTreeMap;

    use {rtdb_value::{id::Iid, coord::Cut as Basis}, rtdb_value::coord::SpaceId};

    use super::*;
    use crate::catalog::PageCache;
    use rtdb_fold_core::erasure::ErasedSubjects;

    fn head() -> HeadState {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        HeadState::empty(SpaceId([7; 32]), DbHead::genesis([7; 16]), &store,
            PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)), Default::default(), rtdb_keys::memory::lineage_keys())
    }

    fn docs() -> TableRef { TableRef::new("public", "docs") }

    #[test]
    fn a_cut_below_the_floor_is_refused_history_window() {
        let cut = |time| Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(time) };
        within_floor(cut(500), Timestamp(500)).unwrap();
        let refused = within_floor(cut(499), Timestamp(500)).unwrap_err();
        assert_eq!(refused.code.name, HISTORY_WINDOW);
        assert_eq!(refused.context["earliest-system-time"], 500);
    }

    #[test]
    fn a_raised_floor_refuses_an_earlier_exact_version_at_the_same_time() -> Result<()> {
        use crate::sections::HistoryFloorRaised;
        use rtdb_value::{coord::Version, schema::Framed};

        let timed = |position| Cut { basis: Basis::new([7; 16], position), system_time: Timestamp(100) };
        let raise = Framed::encode(&HistoryFloorRaised { position: Version(2), time: 100 })?.into_untyped();
        let meta = DbHead::genesis([7; 16]).advance(timed(1))?.advance(timed(2))?.fold_control(&raise, 3)?;
        let root = head();
        let catalog = Arc::new(root.catalog().with_floor_raised(Timestamp(100)));
        let root = root.with_meta(Arc::new(meta)).with_catalog(catalog);

        assert_eq!(read(&root, None, timed(1)).unwrap_err().code, crate::errors::CUT_RETIRED);
        assert_eq!(AdmittedCut::from_head(root.clone(), timed(1), None).unwrap_err().code, crate::errors::CUT_RETIRED);
        assert!(read(&root, None, timed(2)).is_ok());
        assert!(AdmittedCut::from_head(root, timed(2), None).is_ok());
        Ok(())
    }

    #[test]
    fn a_placed_part_can_use_a_local_batch_older_than_the_admitted_global_floor() -> Result<()> {
        use crate::sections::HistoryFloorRaised;
        use rtdb_format::log_record::shard::{PlaceRange, ShardId, ShardRecord};
        use rtdb_value::{coord::Version, schema::Framed};

        let cut = Cut { basis: Basis::new([7; 16], 1), system_time: Timestamp(100) };
        let place = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: None }],
            shard: ShardId(1), epoch: 1, seat: None,
        };
        let raise = Framed::encode(&HistoryFloorRaised { position: Version(2), time: 100 })?.into_untyped();
        let meta = DbHead::genesis([7; 16]).advance(cut)?.fold_shard_record(&place, 1)?.fold_control(&raise, 3)?;
        assert!(meta.check_retained_version(cut.basis.version()).is_err());
        let root = head();
        let catalog = Arc::new(root.catalog().with_floor_raised(Timestamp(100)));
        let root = root.with_meta(Arc::new(meta)).with_catalog(catalog);

        assert!(read(&root, None, cut).is_ok());
        assert!(AdmittedCut::from_head(root, cut, None).is_ok());
        Ok(())
    }

    #[test]
    fn a_system_time_cap_below_the_floor_is_refused_history_window() {
        let head = head();
        let read = read(&head, None, head.cut()).unwrap();
        let floored = read.into_snapshot().with_read_floor(Timestamp(500));
        assert_eq!(floored.with_system_time_cap(Some(Timestamp(499))).unwrap_err().code.name, HISTORY_WINDOW,
            "a SNAPSHOT_TIME below the floor is refused where the cap is lowered");
    }

    #[test]
    fn index_resolution_at_a_past_cut_uses_that_cuts_definitions() -> Result<()> {
        use crate::live::LiveIndex;
        use rtdb_value::position::{TransactionKey, TxId};
        let timed = |position, time| Cut { basis: Basis::new([7; 16], position), system_time: Timestamp(time) };
        let old = BranchTable { generation: 1, ..BranchTable::default() };
        let altered = BranchTable { generation: 2, ..BranchTable::default() };
        let meta = DbHead::genesis([7; 16]).advance(timed(1, 100))?
            .define(docs(), old.clone(), Timestamp::MIN)?
            .advance(timed(2, 300))?
            .define(docs(), altered.clone(), Timestamp::MIN)?;
        let empty = head();
        let live = LiveIndex::new(Some(TransactionKey { tx_id: TxId(2), system_time: Timestamp(300) }), Default::default());
        let snapshot = Snapshot::new(Arc::default(), Arc::clone(empty.catalog().table_catalog()), Arc::new(live), rtdb_keys::memory::lineage_keys());
        let root = HeadState::new(snapshot, Arc::clone(empty.catalog()), Arc::new(meta));
        assert_eq!(read(&root, None, timed(1, 100))?.definition(&docs()), Some(&old));
        assert_eq!(read(&root, None, root.cut())?.definition(&docs()), Some(&altered));
        Ok(())
    }

    #[test]
    fn a_tied_sql_cut_keeps_its_label_declaration_and_excludes_later_assertions() -> Result<()> {
        use crate::live::LiveIndex;
        use rtdb_value::{labels::Visibility, position::{TransactionKey, TxId}, time::{EventHeader, EventOp, EventPosition, Interval}};

        let timed = |position| Cut { basis: Basis::new([7; 16], position), system_time: Timestamp(100) };
        let definition = |column: &str| BranchTable {
            visibility: Some(Visibility { column: column.into() }), ..BranchTable::default()
        };
        let meta = DbHead::genesis([7; 16]).advance(timed(1))?.define(docs(), definition("old"), Timestamp::MIN)?
            .advance(timed(2))?.define(docs(), definition("new"), Timestamp::MIN)?;
        let empty = head();
        let key = |version| TransactionKey { tx_id: TxId(version), system_time: Timestamp(100) };
        let live = LiveIndex::new(Some(key(2)), Default::default());
        let snapshot = Snapshot::new(Arc::default(), Arc::clone(empty.catalog().table_catalog()), Arc::new(live), rtdb_keys::memory::lineage_keys());
        let root = HeadState::new(snapshot, Arc::clone(empty.catalog()), Arc::new(meta));
        let read = read(&root, None, timed(1))?;
        let event = |version, op| EventHeader {
            position: Some(EventPosition { transaction: TxId(version), ordinal: 1 }),
            iid: Iid::MIN, system_from: Timestamp(100), commit_position: 0, valid_time: Interval::ALL, op,
        };
        assert_eq!(read.snapshot().label_column(&docs()), Some("old"));
        assert!(read.snapshot().admits_event_position(&event(1, EventOp::Put)));
        assert!(!read.snapshot().admits_event_position(&event(2, EventOp::Delete)));
        assert!(read.snapshot().admits_event_position(&event(2, EventOp::Erase)));

        let overlaid = read.snapshot().with_transaction_segments(key(3), &BTreeMap::new())?;
        assert!(overlaid.admits_event_position(&event(3, EventOp::Put)));
        assert!(!overlaid.admits_event_position(&event(2, EventOp::Delete)));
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
        erased.add(&ErasedSubjects { t_e: Timestamp(20), version: 0, tables: BTreeMap::from([(docs(), BTreeMap::from([(Iid([5; 16]), u64::MAX)]))]), versions: BTreeMap::new() });
        let read = read(&head.with_lineage_erasures(Arc::new(erased)), None, head.cut()).unwrap();
        read.explain_missing_page(&docs(), &page(5, 5, (10, 20))).unwrap();
        let unreadable = |page: MissingPage| read.explain_missing_page(&docs(), &page).unwrap_err().code.name;
        assert_eq!(unreadable(page(6, 6, (10, 20))), UNIT_UNREADABLE, "no erase names the page's iid");
        assert_eq!(unreadable(page(5, 5, (10, 21))), UNIT_UNREADABLE, "a version was written after the erase");
        assert_eq!(unreadable(page(0, 9, (10, 20))), UNIT_UNREADABLE,
            "the erase masks only some of the page's versions, and a lost key forbids decrypting the rest");
        assert_eq!(read.explain_missing_page(&TableRef::new("public", "notes"), &page(5, 5, (10, 20))).unwrap_err().code.name,
            UNIT_UNREADABLE, "an erase names its table");
    }
}
