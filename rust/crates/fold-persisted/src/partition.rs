#[path = "partition_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod partition_step;
use partition_step as step;

use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use parking_lot::RwLock;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, position::{TransactionKey, TxId}},
    rtdb_keys::lineage::LineageKeys,
};

use crate::head::HeadState;
use crate::snapshot::{Snapshot, SnapshotMasks};
use crate::catalog::BoundedCatalog;
use rtdb_catalog::TrieCatalog;
#[cfg(any(test, feature = "test-support"))]
use {rtdb_catalog::CatalogTrie, rtdb_value::id::TableRef};
use crate::live::{FrozenLive, LiveIndex, StagedWrite};
use crate::history::DbHead;
use rtdb_catalog::TableCatalog;

/// One generation of a partition's head: the live index above the catalog's flushed cut, the scan views derived from the
/// catalog, and, once installed, the catalog root and fold metadata a `HeadState` decides against.
#[derive(Clone, Debug)]
pub struct PartitionValue {
    trie_catalog: Arc<TrieCatalog>,
    table_catalog: Arc<TableCatalog>,
    live: Arc<LiveIndex>,
    live_snapshot: Option<Arc<LiveIndex>>,
    head: Option<Root>,
    lineage_keys: LineageKeys,
}

/// The catalog root and fold metadata a partition's reads decide against, with the lineage erasures they apply.
#[derive(Clone, Debug)]
struct Root {
    catalog: Arc<BoundedCatalog>,
    meta: Arc<DbHead>,
    masks: SnapshotMasks,
}

impl Root {
    fn over(&self, snapshot: Snapshot) -> HeadState {
        HeadState::new(snapshot.with_masks(self.masks.clone()), Arc::clone(&self.catalog), Arc::clone(&self.meta))
    }
}

impl PartitionValue {
    /// A partition over a catalog whose rows run through `flushed`, in a database of the lineage `lineage_keys` keys.
    pub fn loaded(trie_catalog: TrieCatalog, table_catalog: TableCatalog, flushed: Option<TransactionKey>, config: TrieConfig, lineage_keys: LineageKeys) -> Self {
        Self { trie_catalog: Arc::new(trie_catalog), table_catalog: Arc::new(table_catalog),
            live: Arc::new(LiveIndex::new(flushed, config)), live_snapshot: None,
            head: None, lineage_keys }
    }

    /// A partition over the files `head` reads, with no live rows above them but those through `flushed`, whose reads
    /// decide against `head`'s root and fold metadata and apply its lineage erasures.
    pub fn at_head(head: &HeadState, flushed: Option<TransactionKey>, config: TrieConfig) -> Self {
        Self { trie_catalog: Arc::clone(head.snapshot().trie_catalog_ref()), table_catalog: Arc::clone(head.catalog().table_catalog()),
            live: Arc::new(LiveIndex::new(flushed, config)), live_snapshot: None,
            head: Some(Root { catalog: Arc::clone(head.catalog()), meta: Arc::clone(&head.meta), masks: head.snapshot().masks() }),
            lineage_keys: head.snapshot().lineage_keys().clone() }
    }
    pub fn trie_catalog(&self) -> &Arc<TrieCatalog> { &self.trie_catalog }
    pub fn table_catalog(&self) -> &Arc<TableCatalog> { &self.table_catalog }
    pub fn live(&self) -> &Arc<LiveIndex> { &self.live }
    #[cfg(test)]
    pub fn live_row_count(&self) -> u64 { self.live.row_count() }
    pub fn live_batch_bytes(&self) -> u64 { self.live.live_batch_bytes() }
    pub fn snapshot(&self) -> Snapshot { self.snapshot_with_live(&self.live) }

    /// The head a writer decides against; refused until a catalog root is installed.
    pub fn head(&self) -> Result<HeadState> {
        Ok(self.root()?.over(self.snapshot()))
    }

    /// A read, through the read law, of `snapshot`, a capture of this partition, under the catalog root and fold
    /// metadata installed on it; refused until a root is installed, since a partition with none has no floor or
    /// definitions to read under.
    pub fn read(&self, snapshot: Snapshot) -> Result<crate::read::Read> {
        let root = self.root()?.over(snapshot);
        crate::read::read(&root, None, root.cut())
    }

    fn root(&self) -> Result<&Root> {
        step::installed(self.head.as_ref()).map_err(|()| invalid("No catalog root is installed on this partition"))
    }

    fn cached_snapshot(&self, minimum: Option<TxId>) -> Option<Snapshot> {
        let live = self.live_snapshot.as_ref()?;
        let basis = minimum.and_then(|_| live.latest_completed_tx().map(|key| key.tx_id.0));
        step::fresh_enough(basis, minimum.map(|id| id.0)).then(|| self.snapshot_with_live(live))
    }

    fn snapshot_with_live(&self, live: &Arc<LiveIndex>) -> Snapshot {
        Snapshot::new(Arc::clone(&self.trie_catalog), Arc::clone(&self.table_catalog), Arc::clone(live), self.lineage_keys.clone())
    }
}

#[derive(Debug)]
pub struct PartitionState {
    value: RwLock<Arc<PartitionValue>>,
}

impl PartitionState {
    pub fn new(initial: PartitionValue) -> Self {
        Self {
            value: RwLock::new(Arc::new(initial)),
        }
    }
    pub fn empty(config: TrieConfig, lineage_keys: LineageKeys) -> Result<Self> {
        Ok(Self::new(PartitionValue::loaded(TrieCatalog::default(), TableCatalog::default().with_system_tables()?, None, config, lineage_keys)))
    }
    pub fn value(&self) -> Arc<PartitionValue> { Arc::clone(&self.value.read()) }

    /// A read of `snapshot`, a capture of this partition, under its installed root: see [`PartitionValue::read`].
    pub fn read(&self, snapshot: Snapshot) -> Result<crate::read::Read> { self.value().read(snapshot) }

    /// Captures the latest applied state for a reader, including transaction resolution.
    pub fn snapshot(&self) -> Snapshot {
        self.value.read().snapshot()
    }

    /// The caller's basis barrier runs before this capture; this passive object never waits for log progress.
    pub fn open_snapshot(&self, minimum: Option<TxId>) -> Snapshot {
        if let Some(snapshot) = self.value.read().cached_snapshot(minimum) { return snapshot; }
        let mut value = self.value.write();
        if let Some(snapshot) = value.cached_snapshot(minimum) { return snapshot; }
        let mut next = value.as_ref().clone();
        next.live_snapshot = step::cached(Arc::clone(&next.live));
        let snapshot = next.snapshot();
        *value = Arc::new(next);
        snapshot
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn resolving_snapshot(&self, predecessors: &[Arc<StagedWrite>]) -> Result<Snapshot> { self.snapshot().with_staged(predecessors) }

    /// Builds the next live index and table catalog from a captured value, so readers opening snapshots are not held behind the
    /// build, and installs them if neither changed meanwhile. Only that conflict applies again under the lock: a build that
    /// fails against an unchanged value would fail the same way there, so its error is returned.
    pub fn apply(&self, write: &StagedWrite) -> Result<()> {
        let captured = self.value();
        let built = captured.live.apply(write).and_then(|live| {
            Ok((live, register_tables(&captured.table_catalog, write)?))
        });
        let mut value = self.value.write();
        let current = step::unchanged(Arc::ptr_eq(&value.live, &captured.live),
            Arc::ptr_eq(&value.table_catalog, &captured.table_catalog));
        let (live, table_catalog) = match step::publish(built, current) {
            Ok(answer) => answer?,
            Err(built) => {
                drop((value, built));
                return self.apply_locked(write);
            }
        };
        let mut next = value.as_ref().clone();
        next.live = Arc::new(live);
        next.table_catalog = table_catalog;
        *value = Arc::new(next);
        Ok(())
    }

    fn apply_locked(&self, write: &StagedWrite) -> Result<()> {
        let mut value = self.value.write();
        let live = value.live.apply(write)?;
        let table_catalog = register_tables(&value.table_catalog, write)?;
        let mut next = value.as_ref().clone();
        next.live = Arc::new(live);
        next.table_catalog = table_catalog;
        *value = Arc::new(next);
        Ok(())
    }

    /// Replaces the live scan view of a table in a partition loaded with published descriptors.
    #[cfg(any(test, feature = "test-support"))]
    pub fn replace_live_tries(&self, table: TableRef, tries: impl IntoIterator<Item = CatalogTrie>) -> Result<()> {
        let mut value = self.value.write();
        let trie_catalog = value.trie_catalog.with_live_tries(table, tries)?;
        let mut next = value.as_ref().clone();
        next.trie_catalog = Arc::new(trie_catalog);
        *value = Arc::new(next);
        Ok(())
    }

    /// Installs the catalog root and fold metadata a writer decides against, with the scan views derived from them.
    pub fn install_head(&self, catalog: Arc<BoundedCatalog>, meta: Arc<DbHead>, trie_catalog: Arc<TrieCatalog>) {
        let mut value = self.value.write();
        let mut next = value.as_ref().clone();
        next.trie_catalog = trie_catalog;
        (next.table_catalog, next.head) = step::with_root(Arc::clone(catalog.table_catalog()),
            Root { catalog, meta, masks: SnapshotMasks::none() });
        *value = Arc::new(next);
    }

    /// Seals the live index at its head and freezes that cut for a flush; applies continue into a new segment.
    pub fn freeze(&self) -> Result<FrozenLive> {
        let mut value = self.value.write();
        let hi = step::flush_cut(value.live.latest_completed_tx()).map_err(|()| invalid("An empty partition has no cut to flush"))?;
        let sealed = value.live.seal();
        let frozen = sealed.freeze(hi)?;
        let mut next = value.as_ref().clone();
        (next.live, next.live_snapshot) = step::sealed(Arc::new(sealed), next.live_snapshot);
        *value = Arc::new(next);
        Ok(frozen)
    }

    /// Drops the live rows at or below `hi`, for a test that applies the flush of the cut by hand.
    #[cfg(any(test, feature = "test-support"))]
    pub fn absorb(&self, hi: TransactionKey) -> Result<()> {
        let mut value = self.value.write();
        let live = value.live.absorb(hi)?;
        let mut next = value.as_ref().clone();
        (next.live, next.live_snapshot) = step::sealed(Arc::new(live), next.live_snapshot);
        *value = Arc::new(next);
        Ok(())
    }
}

/// `catalog` with entries for `tables`, sharing it when every table already has one: a catalog is replaced rather than
/// changed, and its identity keys the memos built from it.
fn register_tables(catalog: &Arc<TableCatalog>, write: &StagedWrite) -> Result<Arc<TableCatalog>> {
    if step::share_catalog(write.registers_tables(catalog)) { return Ok(Arc::clone(catalog)); }
    write.register_tables(catalog).map(Arc::new)
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_PARTITION_TRANSITION, message.to_string()) }

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn a_capture_reads_through_the_read_law_under_the_installed_root() {
        let flushed = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1_000) };
        let state = PartitionState::new(PartitionValue::loaded(TrieCatalog::default(), TableCatalog::default().with_system_tables().unwrap(),
            Some(flushed), TrieConfig::default(), rtdb_keys::memory::lineage_keys()));
        assert!(state.read(state.snapshot()).is_err(), "a partition with no installed root has no floor to read under");

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut fold = crate::catalog::FoldImage::default();
        fold.fold_publish(Timestamp(1_000), std::time::Duration::from_micros(500), None);
        let catalog = BoundedCatalog::empty(
            rtdb_value::coord::SpaceId([7; 32]), state.value().table_catalog().as_ref().clone(), store.clone(),
            rtdb_keys::memory::lineage_keys().object_names().clone(), crate::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        ).with_fold(fold);
        let meta = DbHead::genesis([7; 16])
            .advance(rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([7; 16], 1), system_time: Timestamp(1_000) }).unwrap();
        state.install_head(Arc::new(catalog), Arc::new(meta), Arc::clone(state.value().trie_catalog()));
        let read = state.read(state.snapshot()).unwrap();
        assert_eq!(read.clone().with_system_time_cap(Some(Timestamp(499))).unwrap_err().code.name, rtdb_value::error::HISTORY_WINDOW,
            "SQL `SNAPSHOT_TIME` below the floor is refused on the classic path too");
        assert_eq!(read.clone().with_system_time_cap(Some(Timestamp(1_001))).unwrap_err().code.name, "rtdb.index/future-read-basis");
        read.with_system_time_cap(Some(Timestamp(500))).unwrap();
    }

    #[test]
    fn a_frozen_cut_is_absorbed_while_later_writes_stay_live() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_value::{time::Interval, ordered::StructFields, value::Value};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let write = |id: i64| {
            let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(10 + id) };
            let mut tx = crate::live::TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
            tx.put(table.clone(), StructFields::from([("_id".into(), Value::I64(id))]), Interval::ALL).unwrap();
            state.apply(&tx.stage().unwrap()).unwrap();
        };
        write(0);
        let frozen = state.freeze().unwrap();
        write(1);
        state.absorb(frozen.hi()).unwrap();
        assert_eq!(state.value().live_row_count(), 1);
        assert_eq!(state.snapshot().segments(&table).len(), 1);
    }

    #[test]
    fn a_reader_of_a_superseded_catalog_never_protects_a_garbage_trie() {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let reader = state.snapshot();
        let current = state.value();
        assert!(Arc::ptr_eq(current.trie_catalog(), reader.trie_catalog_ref()),
            "a collection selects from the current catalog alone");
        drop(current);
        assert!(state.value().trie_catalog().tables().next().is_none());
    }

    #[test]
    fn moving_an_index_name_between_tables_resolves_the_installed_index_declaration() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let declaration = |table: &str| IndexDeclaration {
            table: TableRef::new("public", table),
            name: "body_search".into(),
            kind: KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![],
        };
        for (from, to) in [("drafts", "posts"), ("posts", "drafts")] {
            let old = declaration(from);
            let new = declaration(to);
            let base = state.snapshot().with_index_declaration(old.clone()).unwrap();
            let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
            let mut tx = crate::live::TransactionBuffer::new(base, key, MemoryBudget::new(1 << 24)).unwrap();
            tx.drop_index(old.table, old.name).unwrap();
            assert_eq!(tx.index_declaration_by_name(&new.name), None);
            tx.declare_index(new.clone()).unwrap();
            assert_eq!(tx.index_declaration_by_name(&new.name).as_ref(), Some(&new));
            assert_eq!(tx.snapshot().unwrap().index_declarations().collect::<Vec<_>>(), vec![&new]);
        }
    }

    #[test]
    fn a_transaction_keeps_the_edits_of_an_index_in_their_order() {
        use crate::side_index_stage::SideIndexStage;
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"), name: "body_search".into(), kind: KindId::literal("search"),
            columns: vec!["body".into()], partition_columns: Vec::new(), generation: 1, spec: vec![],
        };
        let base = state.snapshot().with_index_declaration(declaration.clone()).unwrap();
        let begun = || {
            let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
            crate::live::TransactionBuffer::new(base.clone(), key, MemoryBudget::new(1 << 24)).unwrap()
        };
        let stage = || SideIndexStage::new(declaration.clone(), b"build".to_vec(), 100);

        let changed = IndexDeclaration { columns: vec!["title".into()], ..declaration.clone() };
        let key = || (declaration.table.clone(), declaration.name.clone());
        let edits = |tx: &crate::live::TransactionBuffer<_>| tx.stage().unwrap().index_changes().iter().map(|(_, change)| match change {
            crate::live::SqlIndexEdit::Install(declaration) => declaration.columns.join(","),
            crate::live::SqlIndexEdit::Prepare(_) => "prepare".to_owned(),
            crate::live::SqlIndexEdit::Drop => "drop".to_owned(),
        }).collect::<Vec<_>>();

        let mut replaced = begun();
        replaced.drop_index(key().0, key().1).unwrap();
        replaced.declare_index(changed.clone()).unwrap();
        assert_eq!(replaced.index_declaration_by_name(&declaration.name).as_ref(), Some(&changed));
        assert_eq!(replaced.snapshot().unwrap().index_declarations().collect::<Vec<_>>(), vec![&changed]);
        assert_eq!(edits(&replaced), ["drop", "title"]);
        replaced.drop_index(key().0, key().1).unwrap();
        assert_eq!(replaced.index_declaration_by_name(&declaration.name), None);
        assert_eq!(replaced.snapshot().unwrap().index_declarations().count(), 0);

        let mut dropped = begun();
        dropped.drop_index(key().0, key().1).unwrap();
        dropped.prepare_index(stage()).unwrap();
        assert_eq!(edits(&dropped), ["drop", "prepare"]);
        assert_eq!(dropped.index_declaration_by_name(&declaration.name), None);
        assert_eq!(dropped.snapshot().unwrap().index_declarations().count(), 0);

        let mut prepared = begun();
        prepared.prepare_index(stage()).unwrap();
        assert_eq!(prepared.index_declaration_by_name(&declaration.name).as_ref(), Some(&declaration));
        assert!(prepared.prepare_index(stage()).unwrap_err().message.unwrap().starts_with("The PREPARE of index body_search"));
        assert!(prepared.drop_index(key().0, key().1).unwrap_err().message.unwrap().starts_with("The DROP of index body_search"));
        prepared.declare_index(declaration.clone()).unwrap();
        assert_eq!(edits(&prepared), ["prepare", "body"]);
    }

    #[test]
    fn staged_index_declarations_apply_and_drop_on_the_table_catalog() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let decl = |name: &str, generation: u64| IndexDeclaration {
            table: table.clone(),
            name: name.into(),
            kind: KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            generation,
            spec: vec![1, 0, 0],
        };
        let mut staged: Vec<Arc<crate::live::StagedWrite>> = Vec::new();
        for (id, change) in [(0, Some(decl("body", 1))), (1, Some(decl("title", 2))), (2, None), (3, Some(decl("body", 4)))] {
            let base = state.resolving_snapshot(&staged).unwrap();
            let mut tx = crate::live::TransactionBuffer::new(
                base,
                TransactionKey { tx_id: TxId(id), system_time: Timestamp(10 + id) },
                MemoryBudget::new(1 << 24),
            ).unwrap();
            match change {
                Some(declaration) => tx.declare_index(declaration).unwrap(),
                None => tx.drop_index(table.clone(), "body".into()).unwrap(),
            }
            staged.push(Arc::new(tx.stage().unwrap()));
        }
        for write in &staged { state.apply(write).unwrap(); }
        let catalog = state.value().snapshot().table_catalog().clone();
        assert_eq!(catalog.index_declaration(&table, "body").map(|d| d.generation), Some(4));
        assert_eq!(catalog.index_declaration(&table, "title").map(|d| d.generation), Some(2));
        assert_eq!(catalog.table_index_declarations(&table).count(), 2);
    }

    #[test]
    fn a_write_that_no_longer_follows_the_live_index_is_refused_and_leaves_it_unchanged() {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_value::{time::Interval, ordered::StructFields, value::Value};
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(10) };
        let mut transaction = crate::live::TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
        let document = StructFields::from([("_id".into(), Value::I64(1))]);
        transaction.put(table, document, Interval::new(Timestamp(10), Timestamp::MAX).unwrap()).unwrap();
        let staged = transaction.stage().unwrap();
        state.apply(&staged).unwrap();
        let applied = state.value();
        let refused = state.apply(&staged).unwrap_err();
        assert_eq!(refused.code.name, "rtdb.index/invalid-live-index", "{refused:?}");
        assert!(Arc::ptr_eq(&state.value(), &applied), "a refused write installs nothing");
    }
}

#[cfg(test)]
#[test]
fn column_types_are_joined_again_under_another_table_catalog() {
    use rtdb_catalog::TableCatalog;
    use rtdb_catalog::TrieCatalog;
    use rtdb_value::ordered::StructFields;

    let state = crate::PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let key = TransactionKey { tx_id: rtdb_value::position::TxId(0), system_time: Timestamp(10) };
    let mut transaction = crate::live::TransactionBuffer::new(state.value().snapshot(), key, rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
    let table = TableRef::new("public", "docs");
    transaction.put(table.clone(), StructFields::from([("_id".into(), rtdb_value::value::Value::I64(1)), ("v".into(), rtdb_value::value::Value::I64(2))]), rtdb_value::time::Interval::default()).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    let applied = state.value().snapshot();
    let types = applied.column_types(&table);
    assert_eq!(types, applied.column_types_for(&table, applied.column_names(&table)));
    assert!(types.get("v").is_some());
    let other = Snapshot::new(Arc::new(TrieCatalog::default()), Arc::new(TableCatalog::default()), Arc::clone(applied.live_ref()), rtdb_keys::memory::lineage_keys());
    assert_eq!(other.column_types(&table), other.column_types_for(&table, other.column_names(&table)));
}
