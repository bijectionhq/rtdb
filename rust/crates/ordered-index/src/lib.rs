#![recursion_limit = "256"]

mod accelerate;
mod checkpoint;
mod correction;
mod domain;
mod effects;
mod ipc;
mod key;
mod lane;
mod maintenance;
mod pack;
pub mod plugin;
mod postings;
mod projection;
mod references;
mod replay_coverage;
mod seek;
mod tree;
mod usage;

use std::{mem::size_of, sync::Arc};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_query::DatabaseSnapshot;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use rtdb_value::instant_text::Instant;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

pub use accelerate::OrderedIndexAccelerator;
pub use effects::{
    CacheSynchronization, DecodeScheduler, DecodeWork, ExclusiveState, ExclusiveValue,
    MemoLoad, MemoSlot, MemoValue, OrderedIndexRuntime,
};
pub use tree::DecodedPage;
pub use lane::OrderedIndexArtefacts;
pub use maintenance::OrderedIndexMaintenance;
pub use plugin::{DESCRIPTOR as ORDERED_DESCRIPTOR, ORDERED_FORMAT, ORDERED_KIND, ordered_index_plugin};
pub use usage::Inventory;

const LEAF_LAYOUT_VERSION: u8 = 11;
const PAGE_LAYOUT_VERSION: u8 = 15;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Definition {
    name: String,
    table: TableRef,
    columns: Vec<String>,
    version: i64,
}

impl Definition {
    /// The artefact id its packs are recorded under: a digest of the definition and the page layout, never its name.
    fn artefact_id(&self) -> Result<rtdb_columnar::object_keys::ArtefactId> {
        let mut digest = Sha256::new();
        serde_json::to_writer(
            &mut digest,
            &(
                &self.table.schema,
                &self.table.table,
                &self.name,
                &self.columns,
                self.version,
                PAGE_LAYOUT_VERSION,
            ),
        )
        .map_err(format_error)?;
        let digest = hex::encode(&digest.finalize()[..16]);
        Ok(rtdb_columnar::object_keys::ArtefactId::built_in(format!("oi{PAGE_LAYOUT_VERSION}h{digest}")))
    }

    fn payload_bytes_for(&self, table: &TableRef) -> Result<usize> {
        definition_payload_bytes(
            &self.name, &table.schema, &table.table,
            self.columns.iter().map(|column| Ok(column.as_str())),
        )
    }
}

struct DefinitionSet {
    rows: Vec<Definition>,
    reservation: Arc<MemoryReservation>,
}

impl DefinitionSet {
    fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { rows: Vec::new(), reservation: memory.reserve(256)? })
    }

    fn iter(&self) -> std::slice::Iter<'_, Definition> {
        self.rows.iter()
    }

    fn push_declaration(&mut self, declaration: &rtdb_format::derived::IndexDeclaration) -> Result<()> {
        let version = i64::try_from(declaration.generation)
            .map_err(|_| format_error("Expected an ordered index version in i64 range"))?;
        let bytes = definition_payload_bytes(
            &declaration.name,
            &declaration.table.schema,
            &declaration.table.table,
            declaration.columns.iter().map(|column| Ok(column.as_str())),
        )?;
        self.reserve_row(bytes)?;
        self.rows.push(Definition {
            name: declaration.name.clone(),
            table: declaration.table.clone(),
            columns: declaration.columns.clone(),
            version,
        });
        Ok(())
    }


    fn reserve_row(&mut self, bytes: usize) -> Result<()> {
        let capacity = self.rows.capacity();
        let lease = Arc::get_mut(&mut self.reservation).expect("The catalog builder owns its reservation");
        let retained = lease.bytes().checked_add(bytes).ok_or_else(definition_allocation_overflow)?;
        if self.rows.len() == capacity {
            let next = capacity.checked_mul(2).ok_or_else(definition_allocation_overflow)?.max(1);
            let allocation = next.checked_mul(size_of::<Definition>()).ok_or_else(definition_allocation_overflow)?;
            lease.grow_to(retained.checked_add(allocation).ok_or_else(definition_allocation_overflow)?)?;
            self.rows.try_reserve_exact(next - capacity).map_err(format_error)?;
            lease.shrink_to(lease.bytes() - capacity * size_of::<Definition>())?;
        } else {
            lease.grow_to(retained)?;
        }
        Ok(())
    }
}

fn definition_payload_bytes<'a>(
    name: &str, schema: &str, table: &str,
    mut columns: impl ExactSizeIterator<Item = Result<&'a str>>,
) -> Result<usize> {
    let bytes = columns.len().checked_mul(size_of::<String>())
        .and_then(|bytes| bytes.checked_add(name.len()))
        .and_then(|bytes| bytes.checked_add(schema.len()))
        .and_then(|bytes| bytes.checked_add(table.len()))
        .ok_or_else(definition_allocation_overflow)?;
    columns.try_fold(bytes, |bytes, column| {
        bytes.checked_add(column?.len()).ok_or_else(definition_allocation_overflow)
    })
}

fn definition_allocation_overflow() -> Anomaly {
    Anomaly::incorrect("rtdb/allocation-overflow", "Ordered index definitions exceed addressable memory").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded)
}

/// The ordered-index declarations in force in `read`'s captured table catalog (no `DefinitionCache`, SQL query, or clock).
async fn definitions(
    _database: &str, read: &DatabaseSnapshot, memory: &Arc<MemoryBudget>,
    _now: Instant, cancellation: &CancellationToken, _caches: &'static dyn CacheSynchronization,
) -> Result<Option<Arc<DefinitionSet>>> {
    let [snapshot] = read.partitions() else {
        return Err(format_error("Ordered index definitions are read from one partition"));
    };
    if cancellation.is_cancelled() { return Err(maintenance::cancelled()); }
    let mut definitions = DefinitionSet::new(memory)?;
    for declaration in snapshot.index_declarations() {
        if declaration.kind == plugin::ORDERED_KIND {
            definitions.push_declaration(declaration)?;
        }
    }
    if definitions.rows.is_empty() {
        return Ok(None);
    }
    definitions.rows.sort_unstable();
    Ok(Some(Arc::new(definitions)))
}

fn format_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/format", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{inventory::TrieCatalog, live::LiveIndex, read::Read, snapshot::Snapshot, table_catalog::TableCatalog};
    use rtdb_format::derived::IndexDeclaration;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cache::BufferPool;

    #[tokio::test]
    async fn ordered_definitions_come_directly_from_captured_snapshot_declarations() -> Result<()> {
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "events"),
            name: "by_key".into(),
            kind: plugin::ORDERED_KIND,
            columns: vec!["key".into(), "_id".into()],
            partition_columns: vec![],
            generation: 12,
            spec: vec![1],
        };
        let snapshot = Snapshot::new(
            Arc::new(TrieCatalog::default()),
            Arc::new(TableCatalog::default().with_index_declaration(declaration)?),
            Arc::new(LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())),
            rtdb_testkit::keys::lineage_keys(),
        );
        let pool = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let read = DatabaseSnapshot::from_read(Read::new(snapshot, None), pool, rtdb_query::open_source);
        let memory = MemoryBudget::new(4096);
        let found = definitions("xtdb", &read, &memory, rtdb_value::timestamp::Timestamp(0).into(), &CancellationToken::new(), crate::effects::test::RUNTIME.caches)
            .await?.unwrap();
        assert_eq!(found.rows.as_slice(), &[Definition {
            name: "by_key".into(),
            table: TableRef::new("public", "events"),
            columns: vec!["key".into(), "_id".into()],
            version: 12,
        }]);
        Ok(())
    }

    #[test]
    fn the_artefact_id_changes_with_the_page_layout_and_names_no_index() -> Result<()> {
        let definition = Definition {
            name: "path / \\ \" é".into(),
            table: TableRef::new("quoted\n", "表"),
            columns: vec!["key".into(), "_id".into()],
            version: 12345,
        };
        let id = definition.artefact_id()?;
        assert_eq!(id.ordinal, rtdb_columnar::object_keys::BUILT_IN_ARTEFACT_ORDINAL);
        assert!(id.encoding.starts_with(&format!("oi{PAGE_LAYOUT_VERSION}h")));
        assert!(!id.encoding.contains("path") && !id.encoding.contains("key"));
        let other = Definition { version: 12346, ..definition.clone() };
        assert_ne!(other.artefact_id()?, id);
        Ok(())
    }
}
