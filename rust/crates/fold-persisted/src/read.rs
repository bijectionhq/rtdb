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
//!    version it may hold, and refuses `rtdb/unit-unreadable` otherwise. Where the masks left rows of old erases in the
//!    ledger, those are read first, and a ledger that cannot be read refuses `rtdb.erasure/erases-not-known`.

#[path = "read_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_w50_step;

#[cfg(any(test, feature = "test-support"))]
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_budget::memory::MemoryBudget;
use rtdb_erase_ledger::settled::page::{KeylessPage, LeftRows, judged};
pub mod capture;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_step;
pub mod partition_share;
pub use capture::{AdmittedCut, CapturePins, DatabaseCapture, HeldOwner, OwnerPin, Partition, PartitionPin, basis_for_window, temporal_basis_for_read};

use std::{collections::BTreeMap, ops::Deref, sync::Arc};

use read_step::{self as step, PrefixCheck, RowPrefix};

use {
    rtdb_storage_encoding::{coord::{Cut, TimedCut, Version}, order_time::OrderTime},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_domain::cut_selection::FloorHeld,
};

use crate::HeadState;
use crate::live::TransactionBuffer;
use crate::snapshot::{Snapshot, TableDrops, history_window};
use crate::live::StagedWrite;
use crate::{history::DbHead, meta::BranchTable};
use crate::history::UNIT_UNREADABLE;
use rtdb_fold_core::erasure::{LineageErasures, MissingPage};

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
    cut: ReadCut,
}

/// A selected log cut, the recorded data time of that prefix, and the order time of the head that answers the read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadCut {
    pub basis: Cut,
    /// The time of the data. An in-place restore takes it back to the time of the restored cut.
    pub recorded_time: Option<Timestamp>,
    /// Only a head supplies it.
    order_time: Option<OrderTime>,
}

impl ReadCut {
    /// The cut `basis`, whose data has the time `recorded_time`, as `head` answers it.
    pub fn answered_by(head: &HeadState, basis: Cut, recorded_time: Option<Timestamp>) -> Self {
        Self { basis, recorded_time, order_time: head.meta.read_order_time(recorded_time) }
    }

    /// The internal expiry clock for this read: never below [`Self::recorded_time`], nor below any batch
    /// the head has applied, one that a restore took back included. Absent only where the head has recorded no clock.
    pub fn order_time(self) -> Option<OrderTime> { self.order_time }

    /// The same answer under the position that a label projection names for it.
    pub fn projected_at(self, basis: Cut) -> Self { Self { basis, ..self } }

    pub fn timed(self) -> Option<TimedCut> {
        self.recorded_time.map(|system_time| TimedCut { basis: self.basis, system_time })
    }

    /// `cut` as `head` answers it, with its time read as the fold's stored frontier holds it.
    pub fn row_fold(head: &HeadState, cut: TimedCut) -> Self {
        Self::answered_by(head, cut.basis, step::recorded_time(cut.system_time.0).map(Timestamp))
    }
}

/// What the read of `head` at `cut` answers to a session that must see `floor`.
/// Session progress is measured on the durable prefix even for a private overlay. A floor of another database is ahead.
fn session_floor(head: &HeadState, cut: ReadCut, floor: Cut) -> FloorHeld<Anomaly> {
    if floor.database_id() != cut.basis.database_id() { return FloorHeld::HeadBehind; }
    head.meta.floor_held(cut.basis.position(), cut.basis.position(), floor.position())
}

/// Reads `root`, and `suffix` above it, at `cut`.
/// A read over a suffix reads at its top, so `cut` is then the root's head.
/// Its cut and order time are the root's: the suffix is not durable yet, and can be withdrawn.
pub fn read(root: &HeadState, suffix: Option<Suffix<'_>>, cut: TimedCut) -> Result<Read> {
    let selected = ReadCut::row_fold(root, cut);
    check_read_floor(root, selected)?;
    match step::prefix_check(suffix.is_some(), cut == root.cut()) {
        PrefixCheck::AtHead => {}
        PrefixCheck::CheckUndo => root.meta.check_not_undone(cut.basis.position())?,
        PrefixCheck::RefuseSuffix => {
            return Err(Anomaly::from_code(crate::errors::SUFFIX_CUT, "A read over a suffix reads at the top of its root"));
        }
    }
    read_prefix(root, suffix, selected)
}

fn read_prefix(root: &HeadState, suffix: Option<Suffix<'_>>, cut: ReadCut) -> Result<Read> {
    let snapshot = root.snapshot().clone().with_read_floor(root.catalog().fold().read_floor());
    partition_share::require_single_log_meta(&root.meta)?;
    root.meta.require_database_id(cut.basis)?;
    let (snapshot, meta) = match suffix {
        None => {
            let snapshot = match step::row_prefix(cut.basis.position(), root.meta.head().basis.position(), cut.recorded_time) {
                RowPrefix::Whole => snapshot,
                RowPrefix::Capped { position, time } => {
                    let snapshot = snapshot.with_position_cap(Version(position));
                    match time {
                        Some(time) => snapshot.with_system_time_cap(Some(time))?,
                        None => snapshot,
                    }
                }
            };
            (snapshot, Arc::clone(&root.meta))
        },
        Some(suffix) => {
            partition_share::require_extension(&root.meta, suffix)?;
            (snapshot.with_staged(suffix.writes)?, Arc::clone(suffix.meta))
        }
    };
    let label_version = step::label_version(cut.basis.version(), suffix.map(|_| meta.head().basis.version()));
    let label_columns = label_columns_at(&meta, label_version);
    let snapshot = snapshot.with_label_columns(label_columns).with_expiry_floor(cut.order_time().map(OrderTime::timestamp));
    let snapshot = snapshot.with_drops(drops_at(&meta, label_version, Timestamp(step::frontier_time(cut.recorded_time.map(|time| time.0)))));
    Ok(Read { head: HeadState::new(snapshot, Arc::clone(root.catalog()), meta), cut })
}

fn drops_at(meta: &DbHead, version: Version, cut: Timestamp) -> Option<Arc<TableDrops>> {
    let tables = meta.definitions().drops(Cut::new(meta.head().basis.database_id(), version.0));
    (!tables.is_empty()).then(|| Arc::new(TableDrops { cut, tables }))
}

fn label_columns_at(meta: &DbHead, version: rtdb_storage_encoding::coord::Version) -> std::collections::BTreeMap<TableRef, String> {
    meta.tables_at_version(version)
        .filter_map(|(table, definition)| {
            definition.visibility.as_ref().map(|visibility| (table.clone(), visibility.column.clone()))
        })
        .collect()
}

/// Whether a file or the live index of `table` may still hold rows that `erase` took.
async fn may_hold_erased(head: &HeadState, table: &TableRef, erase: Version) -> Result<bool> {
    if head.catalog().tries(table).await?.files().iter().any(|file| file.tainted) { return Ok(true); }
    head.live().table_segments(table).try_fold(false, |held, segment| Ok(held || segment.may_hold_erased_by(erase)?))
}

/// Refuses `rtdb/erased-since-basis` where any table in `tables` was erased after `cut` by an erase the read's
/// masks do not yet hold, while a file or the live index may still hold the erased rows.
pub async fn check_erasure_pending(head: &HeadState, cut: Cut, tables: &[TableRef]) -> Result<()> {
    let masks = head.snapshot().lineage_erasures();
    for table in tables {
        let Some(erase) = head.catalog().last_erase(table).filter(|erase| erase.0 > cut.position()) else {
            continue;
        };
        if masks.hold_erase_at(head.meta.ancestors(), erase.0) {
            continue;
        }
        if may_hold_erased(head, table, erase).await? {
            return Err(Anomaly::from_code(
                rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                format!("Table {table} was erased after the read's cut by an erase whose ledger entry the read does not hold yet"),
            ));
        }
    }
    Ok(())
}

/// Opens `head` at `cut` with `tables` resident under the read law, refusing `rtdb/erased-since-basis` before
/// exposing any table whose post-cut erase is not yet carried by the head's masks.
pub async fn open(head: &HeadState, cut: TimedCut, tables: &[TableRef]) -> Result<Read> {
    check_erasure_pending(head, cut.basis, tables).await?;
    read(&head.make_resident(tables).await?, None, cut)
}

/// `base` with the writes `buffer` holds over it, for the transaction buffering them to read its own writes.
/// `buffer` must have been opened on `base`'s snapshot, so that every filter `base` applied still applies.
pub fn with_own_writes(base: &Read, buffer: &TransactionBuffer<Snapshot>) -> Result<Read> {
    let snapshot = buffer.snapshot_over(base.snapshot())?;
    Ok(Read { head: base.head.clone().with_snapshot(snapshot), cut: base.cut })
}

/// The lineage erasure masks a read of `root` applies at any cut, for a path that reads events from `root` without a [`Read`].
pub fn masks(root: &HeadState) -> Arc<LineageErasures> {
    Arc::clone(root.snapshot().lineage_erasures())
}

/// A table-wide reader may use the published text statistics of this place at the selected cut.
/// A hidden table, an uncovered erase or a mismatched visibility declaration leaves no published answer.
/// The caller charges the admitted partitions against the whole read's budget.
pub fn published_text_statistics_at_clock(
    head: &HeadState, erasures: &LineageErasures, key: &rtdb_index::section::SectionKey, place: &[u8],
    terms: &[&[u8]], access: rtdb_domain::scope::RowAccess, at: rtdb_storage_encoding::coord::Version,
    system_time: Timestamp, clock: Timestamp, limit: usize,
) -> std::result::Result<Option<rtdb_text_epochs::epochs::PublishedStatistics>, rtdb_text_epochs::epochs::PartitionLimit> {
    use rtdb_domain::scope::RowAccess;

    let candidate = admitted_text_epochs(head, erasures, key, place, system_time, at);
    let Some(epochs) = step::readable_epochs(access == RowAccess::All, candidate) else {
        return Ok(None);
    };
    let lineage = head.snapshot().lineage_keys();
    let terms: Vec<_> = terms.iter().map(|term| lineage.text_statistics_term(&key.identity, place, term)).collect();
    let allowed = None::<Vec<rtdb_text_epochs::epochs::TextLabel>>;
    epochs.select(at, clock.0, allowed, &terms, limit)
}

fn admitted_text_epochs<'a>(
    head: &'a HeadState, erasures: &LineageErasures, key: &rtdb_index::section::SectionKey,
    place: &[u8], system_time: Timestamp, at: Version,
) -> Option<&'a rtdb_text_epochs::epochs::PlaceEpochs> {
    if !head.meta.admits_text_statistics(&key.table, erasures) {
        return None;
    }
    if masks_text_statistics(erasures, key, system_time, at) || named_erase_after_cut(head, erasures, key, at) {
        return None;
    }
    let visibility = head.meta.definition_at_version(&key.table, at).and_then(|table| table.visibility.as_ref())
        .map(|held| held.column.as_str());
    head.meta.text_epochs(key, place).filter(|epochs| epochs.matches_visibility(visibility))
}

fn masks_text_statistics(
    erasures: &LineageErasures, key: &rtdb_index::section::SectionKey, system_time: Timestamp, at: Version,
) -> bool {
    // An issuer's coordinates cannot certify a fork's historical text epochs.
    // Exact summaries net the signed entries under the captured unit mask.
    if step::inherited_mask_blocks(erasures.has_inherited_unit_masks(), crate::erasure::unit_mask_columns(erasures, &key.table).len()) {
        return true;
    }
    erasures.table(&key.table).is_some_and(|table| {
        table.exact().any(|(_, _, (time, version))| step::erase_after(time.0, version, system_time.0, at.0))
            || table.marks().any(|(_, mark)| step::erase_after(mark.time.0, mark.version, system_time.0, at.0))
    })
}

fn named_erase_after_cut(
    head: &HeadState, erasures: &LineageErasures, key: &rtdb_index::section::SectionKey, at: Version,
) -> bool {
    // An unreadable ledger or an erase outside this history requires the exact summary.
    let later = |issuer, position| {
        let version = head.meta.erase_on_history(issuer, position);
        read_w50_step::outside_cut(version.map(|v| v.0), at.0)
    };
    let named = erasures.named_rows(&key.table, |left| later(left.issuer, left.position));
    step::ledger_blocks(named.map(|rows| {
        rows.is_some_and(|rows| rows.values().flatten().any(|boundary| later(boundary.issuer, boundary.version.0)))
    }))
}

impl Read {
    pub fn cut(&self) -> ReadCut { self.cut }

    pub fn floor_held(&self, floor: Cut) -> FloorHeld<Anomaly> { session_floor(&self.head, self.cut, floor) }

    pub fn require_floor(&self, floor: Cut) -> Result<()> {
        match self.floor_held(floor) {
            FloorHeld::Held => Ok(()),
            FloorHeld::Undone(undone) => Err(undone),
            FloorHeld::HeadBehind | FloorHeld::AskedBefore => Err(crate::persisted::basis_ahead()),
        }
    }

    /// The filtered head a resolver decides against.
    pub fn head(&self) -> &HeadState { &self.head }

    pub fn snapshot(&self) -> &Snapshot { self.head.snapshot() }

    pub fn into_snapshot(self) -> Snapshot { self.head.into_snapshot() }

    /// Refuses a table whose files the catalog holds and this read did not open. Its snapshot lists none of them, so a scan
    /// would answer as if they were not there.
    pub fn check_opened(&self, table: &TableRef) -> Result<()> {
        if step::none_left(self.head.unresident([table]).len()) { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::RANGE_SEEK_UNRESIDENT, format!("The read did not open the files of table {table}")))
    }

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
    fn erase_head(&self) -> (rtdb_storage_encoding::coord::Cut, Option<rtdb_storage_encoding::coord::Version>) {
        rtdb_fold_core::erasure::EraseBasis::erase_head(self.head())
    }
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
/// have punctured the page's key while the snapshot's read of the ancestor's mark was still leased. Where the masks left rows
/// of old erases in the ledger, `asked` reads those of the table before the page counts as lost.
pub async fn explain_missing_page_remasked(
    snapshot: &Snapshot, table: &TableRef, page: &MissingPage, asked: &AskedLedger, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    if snapshot.lineage_erasures().explains(table, page) { return Ok(()); }
    if snapshot.remasked().await?.is_some_and(|remasked| remasked.explains(table, page)) { return Ok(()); }
    let (left, refused) = match asked.rows(snapshot, table, memory).await {
        Ok(None) => (LeftRows::Nothing, missing_page(table)),
        Ok(Some(rows)) => (LeftRows::Read(rows.explains(table, page)), missing_page(table)),
        Err(unread) => (LeftRows::NotKnown, unread),
    };
    match judged(false, left) {
        KeylessPage::Erased => Ok(()),
        KeylessPage::Lost | KeylessPage::NotKnown => Err(refused),
    }
}

/// The ledger as one question over one table reads it: once, however many pages without a key it meets, and dropped with it.
/// A failed read is not kept.
#[derive(Debug, Default)]
pub struct AskedLedger(async_lock::OnceCell<Option<crate::snapshot::LeftRows>>);

/// One head under the whole masks of each table that one question asks of ([`HeadState::whole`]). Each table is read once, and all
/// of them are dropped with the question. A failed read is not kept.
#[derive(Debug, Default)]
pub struct WholeHeads(async_lock::Mutex<BTreeMap<TableRef, (Arc<HeadState>, crate::snapshot::LeftRows)>>);

impl WholeHeads {
    /// `head`, always the same one, under the whole masks of `table`. `None` where it holds them already.
    pub async fn of(&self, head: &HeadState, table: &TableRef, memory: &Arc<MemoryBudget>) -> Result<Option<Arc<HeadState>>> {
        let asked = [table.clone()].into();
        if step::none_left(masks(head).left_out(Some(&asked)).len()) { return Ok(None); }
        let mut read = self.0.lock().await;
        if let Some((whole, _)) = read.get(table) { return Ok(Some(Arc::clone(whole))); }
        let (whole, left) = head.whole(&asked, memory).await?;
        let Some(left) = left else { return Ok(None) };
        let whole = Arc::new(whole.into_owned());
        read.insert(table.clone(), (Arc::clone(&whole), left));
        Ok(Some(whole))
    }
}

impl AskedLedger {
    async fn rows(&self, snapshot: &Snapshot, table: &TableRef, memory: &Arc<MemoryBudget>) -> Result<Option<&crate::snapshot::LeftRows>> {
        self.0.get_or_try_init(|| async { snapshot.left_rows(Some(&[table.clone()].into()), memory).await }).await.map(Option::as_ref)
    }
}

fn missing_page(table: &TableRef) -> Anomaly {
    Anomaly::from_code(rtdb_blob::error::UNIT_UNREADABLE, format!("A page of {table} lost its key and its erases do not mask every version it may hold"))
}

/// Refuses `rtdb/history-window` for a cut below `floor`, the oldest system time from which the files still hold
/// every version.
pub fn within_floor(cut: TimedCut, floor: Timestamp) -> Result<()> {
    if !floor_step::has_passed(floor.0, Some(cut.system_time.0)) { return Ok(()); }
    Err(history_window(floor))
}

fn check_read_floor(head: &HeadState, cut: ReadCut) -> Result<()> {
    let floor = head.catalog().fold().read_floor();
    if floor_step::has_passed(floor.0, cut.recorded_time.map(|time| time.0)) {
        return Err(history_window(floor));
    }
    check_single_log_floor(&head.meta, cut.basis)
}

/// Refuses `rtdb.adapter/cut-retired` for a cut the history floor of `root` has passed: the floor of [`read`], for
/// evidence that names a cut and reads no row at it.
pub fn require_retained_cut(root: &HeadState, cut: TimedCut) -> Result<()> {
    check_read_floor(root, ReadCut::row_fold(root, cut)).map_err(|_| {
        Anomaly::from_code(crate::errors::CUT_RETIRED, "The cut is below the history floor")
            .with_context("position", cut.basis.position().into())
            .with_context("system-time", cut.system_time.0.into())
    })
}

/// On a placed read the raised version gates the global selection.
/// The owner batch contributing its rows may precede the global version.
fn check_single_log_floor(meta: &DbHead, cut: Cut) -> Result<()> {
    if !meta.placed() {
        meta.check_retained_version(cut.version())?;
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
/// A read of `snapshot` alone, under an empty catalog over an in-memory store and empty fold metadata: no floor,
/// definition, cap or revocation of a real database applies beyond what the snapshot carries.
/// Above a floor the metadata stands at the time of the snapshot's last transaction, so the floor has a time to judge.
/// It scans a snapshot built by hand through the one read entry; a served database is never read this way.
#[allow(clippy::expect_used, reason = "Only a snapshot built by hand is read this way. It took each archive validated, and the read is at its own floor and cut.")]
pub fn over_bare_snapshot(snapshot: Snapshot) -> Read {
    let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
    let catalog = crate::catalog::BoundedCatalog::empty(
        rtdb_storage_encoding::coord::SpaceId([0; 32]), snapshot.table_catalog().clone(), store, snapshot.lineage_keys().object_names().clone(),
        crate::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
    ).with_floor_raised(snapshot.read_floor());
    let mut meta = DbHead::genesis([0; 16]);
    for (table, archive) in snapshot.trie_catalog().cold_archives() {
        meta = meta.with_cold_archive(table.clone(), archive.clone()).expect("snapshot cold archive is valid");
    }
    if step::floor_raised(snapshot.read_floor().0) && let Some(last) = snapshot.tx_basis() {
        let cut = TimedCut { basis: Cut::new([0; 16], 1), system_time: last.system_time };
        meta = meta.advance(cut).expect("the first cut follows genesis");
    }
    let root = HeadState::new(snapshot, Arc::new(catalog), Arc::new(meta));
    read(&root, None, root.cut()).expect("a bare snapshot is read at or above the floor it carries")
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::HISTORY_WINDOW;

    use {rtdb_storage_encoding::{id::Iid, coord::Cut as Basis}, rtdb_storage_encoding::coord::SpaceId};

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
    fn published_statistics_need_table_access_and_a_readable_ledger() {
        assert_eq!(step::readable_epochs(true, Some(7)), Some(7));
        assert_eq!(step::readable_epochs(false, Some(7)), None);
        assert_eq!(step::readable_epochs(true, None::<u64>), None);
        assert!(step::ledger_blocks(Err(())));
        assert!(step::ledger_blocks(Ok::<_, ()>(true)));
        assert!(!step::ledger_blocks(Ok::<_, ()>(false)));
    }

    #[test]
    fn inherited_unit_masks_and_erase_order_bound_the_published_epoch() {
        assert!(!step::inherited_mask_blocks(true, 0));
        assert!(!step::inherited_mask_blocks(false, 1));
        assert!(step::inherited_mask_blocks(true, 1));
        assert!(!step::erase_after(-2, u64::MAX, -1, 0));
        assert!(!step::erase_after(-1, 4, -1, 4));
        assert!(step::erase_after(-1, 5, -1, 4));
        assert!(step::erase_after(0, 0, -1, 4));
    }

    #[test]
    fn only_a_durable_read_can_revisit_a_prefix_below_the_head() {
        assert!(matches!(step::prefix_check(false, true), PrefixCheck::AtHead));
        assert!(matches!(step::prefix_check(true, true), PrefixCheck::AtHead));
        assert!(matches!(step::prefix_check(false, false), PrefixCheck::CheckUndo));
        assert!(matches!(step::prefix_check(true, false), PrefixCheck::RefuseSuffix));
        assert!(matches!(step::row_prefix(4, 5, None::<Timestamp>), RowPrefix::Capped { position: 4, time: None }));
        assert!(matches!(step::row_prefix(5, 5, Some(Timestamp(10))), RowPrefix::Whole));
        assert!(matches!(step::row_prefix(6, 5, Some(Timestamp(10))), RowPrefix::Whole));
        assert_eq!(step::label_version(Version(4), None), Version(4));
        assert_eq!(step::label_version(Version(4), Some(Version(6))), Version(6));
    }

    #[test]
    fn empty_and_populated_transaction_reads_preserve_the_base_observation() -> Result<()> {
        use rtdb_fold_core::erasure::EraseBasis;
        use rtdb_storage_encoding::position::{TransactionKey, TxId};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        let mut masks = LineageErasures::default();
        masks.close_units([[1; 32]], Timestamp(99));
        let root = head().with_lineage_erasures(Arc::new(masks));
        let base = read(&root, None, root.cut())?;
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(20) };
        let mut writes = TransactionBuffer::new(base.snapshot().clone(), key, rtdb_budget::memory::MemoryBudget::new(1 << 20))?;
        let empty = with_own_writes(&base, &writes)?;
        writes.put(docs(), StructFields::from([("_id".into(), Value::I64(7))]), Interval::ALL)?;
        let populated = with_own_writes(&base, &writes)?;
        assert!(!empty.snapshot().has_overlays());
        assert!(populated.snapshot().has_overlays());
        for private in [empty, populated] {
            assert_eq!(private.cut(), base.cut());
            private.require_floor(base.cut().basis)?;
            assert_eq!(private.require_floor(Basis::new([7; 16], 1)).unwrap_err().code, rtdb_value::errors::BASIS_AHEAD);
            assert_eq!(private.require_floor(Basis::new([8; 16], 0)).unwrap_err().code, rtdb_value::errors::BASIS_AHEAD);
            assert_eq!(private.erase_head(), base.erase_head());
            assert!(Arc::ptr_eq(&private.erase_masks(), &base.erase_masks()));
            assert!(private.erase_masks().closes_in_memory(&[1; 32]));
            assert_eq!(private.snapshot().tx_basis(), Some(key));
            assert_eq!(private.snapshot().system_time_cap(), Some(key.system_time));
            assert!(private.snapshot().check_system_time_cap(Some(Timestamp(21))).is_err());
        }
        Ok(())
    }

    #[test]
    fn a_cut_below_the_floor_is_refused_history_window() {
        let cut = |time| TimedCut { basis: Basis::new([1; 16], 3), system_time: Timestamp(time) };
        within_floor(cut(500), Timestamp(500)).unwrap();
        let refused = within_floor(cut(499), Timestamp(500)).unwrap_err();
        assert_eq!(refused.code.name, HISTORY_WINDOW);
        assert_eq!(refused.context["earliest-system-time"], 500);
    }

    #[test]
    fn a_raised_floor_refuses_an_earlier_exact_version_at_the_same_time() -> Result<()> {
        use crate::sections::HistoryFloorRaised;
        use rtdb_storage_encoding::{coord::Version, schema::Framed};

        let timed = |position| TimedCut { basis: Basis::new([7; 16], position), system_time: Timestamp(100) };
        let raise = Framed::encode(&HistoryFloorRaised { position: Version(2), time: 100 })?;
        let meta = DbHead::genesis([7; 16]).advance(timed(1))?.advance(timed(2))?.fold_control(&raise, 3)?;
        let root = head();
        let catalog = Arc::new(root.catalog().with_floor_raised(Timestamp(100)));
        let root = root.with_meta(Arc::new(meta)).with_catalog(catalog);

        assert_eq!(read(&root, None, timed(1)).unwrap_err().code, crate::errors::CUT_RETIRED);
        assert_eq!(AdmittedCut::from_head(root.clone(), ReadCut::row_fold(&root, timed(1)), None).unwrap_err().code, crate::errors::CUT_RETIRED);
        assert!(read(&root, None, timed(2)).is_ok());
        assert!(AdmittedCut::from_head(root.clone(), ReadCut::row_fold(&root, timed(2)), None).is_ok());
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
        use rtdb_storage_encoding::position::{TransactionKey, TxId};
        let timed = |position, time| TimedCut { basis: Basis::new([7; 16], position), system_time: Timestamp(time) };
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

    #[tokio::test]
    async fn a_tied_sql_cut_keeps_its_label_declaration_and_excludes_later_assertions() -> Result<()> {
        use crate::live::LiveIndex;
        use {rtdb_domain::scope::ScopeTagColumn, rtdb_storage_encoding::{position::{TransactionKey, TxId}, time::{EventHeader, EventOp, EventPosition}}, rtdb_value::time::Interval};

        let timed = |position| TimedCut { basis: Basis::new([7; 16], position), system_time: Timestamp(100) };
        let definition = |column: &str| BranchTable {
            visibility: Some(ScopeTagColumn { column: column.into() }), ..BranchTable::default()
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
        let admitted = AdmittedCut::from_head(root.clone(), read.cut(), None)?;
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let catalog = admitted.unloaded(Arc::clone(&storage))?;
        let opened = admitted.open(&[docs()], storage).await?;
        for selected in [&read, catalog.read(), opened.read()] {
            assert_eq!(selected.snapshot().label_column(&docs()), Some("old"));
            assert!(selected.snapshot().admits_event_position(&event(1, EventOp::Put)));
            assert!(!selected.snapshot().admits_event_position(&event(2, EventOp::Delete)));
            assert!(selected.snapshot().admits_event_position(&event(2, EventOp::Erase)));
        }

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
        erased.add(&ErasedSubjects { t_e: Timestamp(20), version: 1, tables: BTreeMap::from([(docs(), BTreeMap::from([(Iid([5; 16]), u64::MAX)]))]), versions: BTreeMap::new() });
        let read = read(&head.with_lineage_erasures(Arc::new(erased)), None, head.cut()).unwrap();
        read.explain_missing_page(&docs(), &page(5, 5, (10, 19))).unwrap();
        let unreadable = |page: MissingPage| read.explain_missing_page(&docs(), &page).unwrap_err().code.name;
        assert_eq!(unreadable(page(6, 6, (10, 19))), UNIT_UNREADABLE, "no erase names the page's iid");
        assert_eq!(unreadable(page(5, 5, (10, 20))), UNIT_UNREADABLE, "the page may hold a later version at the same time");
        assert_eq!(unreadable(page(5, 5, (10, 21))), UNIT_UNREADABLE, "a version was written after the erase");
        assert_eq!(unreadable(page(0, 9, (10, 19))), UNIT_UNREADABLE,
            "the erase masks only some of the page's versions, and a lost key forbids decrypting the rest");
        assert_eq!(read.explain_missing_page(&TableRef::new("public", "notes"), &page(5, 5, (10, 19))).unwrap_err().code.name,
            UNIT_UNREADABLE, "an erase names its table");
    }

    /// Unrun. The erase that explains the page is settled and its rows stay in the ledger, which this head cannot read.
    #[tokio::test]
    async fn a_punctured_page_whose_erase_stays_in_the_ledger_is_not_known_without_it() {
        let head = head();
        let mut short = LineageErasures::default();
        short.leave_out([1; 16], 4, Timestamp(20), [&docs()]);
        let read = read(&head.with_lineage_erasures(Arc::new(short)), None, head.cut()).unwrap();
        let (asked, memory) = (AskedLedger::default(), MemoryBudget::new(1 << 20));
        let refused = async |table: TableRef| explain_missing_page_remasked(read.snapshot(), &table, &page(5, 5, (10, 19)), &asked, &memory).await.unwrap_err().code;
        assert_eq!(refused(docs()).await, rtdb_erase_ledger::errors::ERASES_NOT_KNOWN);
        assert_eq!(refused(TableRef::new("public", "notes")).await.name, UNIT_UNREADABLE, "no erase of this table was left out");
    }
}
