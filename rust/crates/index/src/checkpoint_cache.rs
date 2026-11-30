use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

use arrow_schema::SchemaRef;
use rtdb_format::{hll::EventSketches, ipc::{PreparedArrowPage, schema_translation_bound}, metadata::PreparedLeafMetadata};
use rtdb_trie::TrieNode;
use rtdb_types::{Anomaly, BlockIndex, MemoryBudget, MemoryReservation, Result, TableRef};

use crate::{BlockPages, IndexBatch, LiveIndex, LiveRowProof, LiveTable};

pub struct PreparedLiveBlock {
    block: BlockIndex,
    tables: BTreeMap<TableRef, Arc<PreparedLiveTable>>,
}

pub struct PreparedLiveTable {
    table: Weak<LiveTable>,
    rows: u32,
    lineage: LiveRowProof,
    batches: Vec<Weak<IndexBatch>>,
    schema: SchemaRef,
    aligned: bool,
    leaves: HashMap<usize, PreparedLeaf>,
    sketches: EventSketches,
    _inventory: Arc<MemoryReservation>,
}

struct PreparedLeaf {
    node: Weak<TrieNode>,
    last_row: u32,
    metadata: PreparedLeafMetadata,
    encoded: Option<PreparedArrowPage>,
}

pub struct PreparedPages<'a> {
    table: &'a PreparedLiveTable,
    shared_rows: u32,
}

impl PreparedLiveBlock {
    pub fn prepare(live: &LiveIndex, previous: Option<&Self>, memory: &Arc<MemoryBudget>, cancelled: impl Fn() -> bool) -> Self {
        Self::prepare_with_ipc(live, previous, memory, cancelled, checkpoint_ipc_cache_enabled())
    }

    fn prepare_with_ipc(
        live: &LiveIndex, previous: Option<&Self>, memory: &Arc<MemoryBudget>, cancelled: impl Fn() -> bool,
        prepare_ipc: bool,
    ) -> Self {
        let block = live.block_index();
        let previous = previous.filter(|previous| previous.block == block);
        let mut tables = BTreeMap::new();
        for (name, table) in live.tables() {
            if cancelled() { break; }
            if table.row_count() == 0 { continue; }
            let old = previous.and_then(|previous| previous.tables.get(name));
            let prepared = if let Some(old) = old.filter(|old| old.table.as_ptr() == Arc::as_ptr(table)) {
                Some(Arc::clone(old))
            } else {
                PreparedLiveTable::prepare(table, old.map(Arc::as_ref), memory, &cancelled, prepare_ipc).ok().map(Arc::new)
            };
            if let Some(prepared) = prepared.or_else(|| old.cloned()) {
                tables.insert(name.clone(), prepared);
            }
        }
        Self { block, tables }
    }

    pub fn block_index(&self) -> BlockIndex { self.block }

    pub fn table(&self, table: &TableRef) -> Option<&PreparedLiveTable> { self.tables.get(table).map(Arc::as_ref) }
}

impl PreparedLiveTable {
    fn prepare(table: &Arc<LiveTable>, previous: Option<&Self>, memory: &Arc<MemoryBudget>, cancelled: &impl Fn() -> bool, prepare_ipc: bool) -> Result<Self> {
        let pages = table.block_pages(memory)?;
        let previous_pages = previous.and_then(|previous| previous.pages_for(&pages));
        let bound = schema_translation_bound(pages.schema())?.checked_add(table.batches().count().saturating_mul(32))
            .ok_or_else(preparation_size)?;
        let inventory = memory.reserve(bound)?;
        let sketches = match previous.filter(|previous| previous.sketch_prefix(table)) {
            Some(previous) => previous.sketches.extend(table.batches_from(previous.rows)
                .map(|(batch, start)| (batch.arrow(), start..batch.len())), memory)?,
            None => EventSketches::new(table.batches().map(|batch| (batch.arrow(), 0..batch.len())), memory)?,
        };
        let mut leaves = HashMap::new();
        Self::prepare_leaves(table.trie().root(), &pages, previous_pages.as_ref(), &mut leaves, memory, cancelled, prepare_ipc)?;
        Ok(Self { table: Arc::downgrade(table), rows: table.row_count(), lineage: table.row_lineage().proof(),
            batches: table.batches().map(Arc::downgrade).collect(), schema: Arc::clone(pages.schema()), aligned: pages.uses_aligned_sources(),
            leaves, sketches, _inventory: inventory })
    }

    fn prepare_leaves(
        node: &Arc<TrieNode>, pages: &BlockPages<'_>, previous: Option<&PreparedPages<'_>>,
        leaves: &mut HashMap<usize, PreparedLeaf>, memory: &Arc<MemoryBudget>, cancelled: &impl Fn() -> bool,
        prepare_ipc: bool,
    ) -> Result<()> {
        if cancelled() { return Ok(()); }
        match node.as_ref() {
            TrieNode::Branch { children, .. } => {
                for child in children.iter().flatten() {
                    Self::prepare_leaves(child, pages, previous, leaves, memory, cancelled, prepare_ipc)?;
                }
            }
            TrieNode::Leaf(leaf) => {
                let (last_row, metadata, encoded) = if let Some(prepared) = previous.and_then(|previous| previous.leaf(node)) {
                    (prepared.last_row, prepared.metadata.clone(), prepared.encoded.clone())
                } else {
                    let (rows, _order) = leaf.sorted_rows_in(pages.live_table(), memory)?;
                    let Some(&last_row) = rows.iter().max() else { return Ok(()); };
                    let batch = pages.copy(&rows)?;
                    let metadata = PreparedLeafMetadata::new(batch.batch(), memory)?;
                    let encoded = if prepare_ipc { PreparedArrowPage::encode(batch.batch(), memory).ok() } else { None };
                    (last_row, metadata, encoded)
                };
                leaves.insert(Arc::as_ptr(node) as usize, PreparedLeaf { node: Arc::downgrade(node), last_row, metadata, encoded });
            }
        }
        Ok(())
    }

    fn shared_rows(&self, table: &LiveTable) -> u32 {
        if self.table.as_ptr() == std::ptr::from_ref(table) { return self.rows; }
        if !self.lineage.is_prefix_of(table.row_lineage()) { return 0; }
        self.batches.iter().zip(table.batches()).take_while(|(old, new)| old.as_ptr() == Arc::as_ptr(new))
            .map(|(_, batch)| batch.len() as u32).sum()
    }

    pub fn pages_for<'a>(&'a self, pages: &BlockPages<'_>) -> Option<PreparedPages<'a>> {
        if self.schema != *pages.schema() || self.aligned != pages.uses_aligned_sources() { return None; }
        let shared_rows = self.shared_rows(pages.live_table());
        (shared_rows > 0).then_some(PreparedPages { table: self, shared_rows })
    }

    fn sketch_prefix(&self, table: &LiveTable) -> bool { self.shared_rows(table) == self.rows }

    pub(crate) fn sketches_for(&self, table: &LiveTable) -> Option<(&EventSketches, u32)> {
        self.sketch_prefix(table).then_some((&self.sketches, self.rows))
    }
}

#[cfg(feature = "checkpoint-bench")]
fn checkpoint_ipc_cache_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("RTDB_BENCH_IPC_CACHE").as_deref() != Ok("false"))
}

#[cfg(not(feature = "checkpoint-bench"))]
const fn checkpoint_ipc_cache_enabled() -> bool { true }

impl std::fmt::Debug for PreparedLiveBlock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PreparedLiveBlock").field("block", &self.block).finish_non_exhaustive()
    }
}

impl PreparedPages<'_> {
    fn leaf(&self, node: &Arc<TrieNode>) -> Option<&PreparedLeaf> {
        self.table.leaves.get(&(Arc::as_ptr(node) as usize))
            .filter(|leaf| leaf.node.as_ptr() == Arc::as_ptr(node) && leaf.last_row < self.shared_rows)
    }

    pub fn metadata(&self, node: &Arc<TrieNode>) -> Option<&PreparedLeafMetadata> {
        self.leaf(node).map(|leaf| &leaf.metadata)
    }

    pub fn encoded(&self, node: &Arc<TrieNode>) -> Option<(&PreparedArrowPage, &PreparedLeafMetadata)> {
        let leaf = self.leaf(node)?;
        Some((leaf.encoded.as_ref()?, &leaf.metadata))
    }
}

fn preparation_size() -> Anomaly {
    Anomaly::incorrect("rtdb/checkpoint-preparation-size", "Checkpoint preparation exceeds addressable memory")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::metadata::MetadataBuilder;
    use rtdb_trie::TrieConfig;
    use rtdb_types::{Interval, StructFields, Timestamp, TransactionKey, TxId, Value};

    use crate::{PartitionState, TransactionBuffer};

    #[test]
    fn checkpoint_preparation_matches_fresh_nested_metadata_and_advances_sketches() {
        let memory = MemoryBudget::new(64 << 20);
        let state = PartitionState::empty(TrieConfig::new(2, 4).unwrap()).unwrap();
        let table = TableRef::new("public", "checkpoint_docs");
        let apply = |tx_id, ids: std::ops::Range<i64>, text| {
            let key = TransactionKey { tx_id: TxId(tx_id), system_time: Timestamp(tx_id + 1) };
            let mut tx = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
            for id in ids {
                let nested = Value::Struct(StructFields::from([
                    ("value".into(), if text { Value::Utf8("new".into()) } else { Value::I64(id) }),
                ]));
                tx.put(table.clone(), StructFields::from([("_id".into(), Value::I64(id)), ("nested".into(), nested)]), Interval::ALL).unwrap();
            }
            state.apply(&tx.stage().unwrap()).unwrap();
        };
        apply(0, 0..32, false);
        let value = state.value();
        let live = &value.live().tables()[&table];
        let warm = Arc::new(PreparedLiveBlock::prepare_with_ipc(value.live(), None, &memory, || false, false));
        let prepared = warm.table(&table).unwrap();
        let pages = live.block_pages(&memory).unwrap();
        let prepared_pages = prepared.pages_for(&pages).unwrap();
        let mut fresh = MetadataBuilder::new(false, false);
        let mut earlier = MetadataBuilder::new(false, false);
        let mut reservations = Vec::new();
        fn add_leaves(
            node: &Arc<TrieNode>, pages: &BlockPages<'_>, prepared: &PreparedPages<'_>,
            fresh: &mut MetadataBuilder, earlier: &mut MetadataBuilder, memory: &Arc<MemoryBudget>,
            reservations: &mut Vec<Arc<MemoryReservation>>,
        ) -> usize {
            match node.as_ref() {
                TrieNode::Branch { children, .. } => {
                    let names = children.each_ref().map(|child| child.as_ref()
                        .map(|child| add_leaves(child, pages, prepared, fresh, earlier, memory, reservations)));
                    let index = fresh.write_iid_branch(names).unwrap();
                    assert_eq!(index, earlier.write_iid_branch(names).unwrap());
                    index
                }
                TrieNode::Leaf(leaf) => {
                    assert!(prepared.encoded(node).is_none());
                    let rows = leaf.sorted_rows(pages.live_table()).unwrap();
                    let page = pages.copy(&rows).unwrap();
                    let index = fresh.write_leaf(page.batch()).unwrap();
                    let (actual, charge) = earlier.write_prepared_leaf(prepared.metadata(node).unwrap(), memory).unwrap();
                    reservations.push(charge);
                    assert_eq!(index, actual);
                    index
                }
            }
        }
        add_leaves(live.trie().root(), &pages, &prepared_pages, &mut fresh, &mut earlier, &memory, &mut reservations);
        let (fresh, summary) = fresh.finish().unwrap();
        let (earlier, earlier_summary) = earlier.finish().unwrap();
        assert_eq!(fresh.write().unwrap(), earlier.write().unwrap());
        assert_eq!(summary, earlier_summary);

        apply(1, 32..33, true);
        let next = state.value();
        let live = &next.live().tables()[&table];
        let next_pages = live.block_pages(&memory).unwrap();
        assert!(prepared.pages_for(&next_pages).is_none());
        assert!(prepared.sketches_for(live).is_some(), "the physical prefix survived the append");
        let cold = state.prepare_block().unwrap().table_blocks(&BTreeMap::new(), Timestamp(2)).unwrap();
        let warm = state.capture_block().unwrap().with_live_preparation(Some(warm))
            .table_blocks(&BTreeMap::new(), Timestamp(2)).unwrap();
        assert_eq!(cold[&table].encode(), warm[&table].encode());
    }
}
