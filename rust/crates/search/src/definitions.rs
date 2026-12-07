use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::object_keys::ArtefactId;
use rtdb_format::derived::IndexDeclaration;
use rtdb_query::{DatabaseSnapshot, QueryContext};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, instant_text::Instant};
use tokio_util::sync::CancellationToken;

use crate::plugin::{SEARCH_KIND, SearchSpec};

/// One version of a search index declaration, read directly from the captured table catalog.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SearchDefinition {
    pub name: String,
    pub ordinal: u32,
    pub table: TableRef,
    pub columns: Vec<String>,
    pub analyzer: rtdb_text::Analyzer,
    pub version: i64,
    pub history: bool,
}

impl SearchDefinition {
    pub fn from_declaration(declaration: &IndexDeclaration) -> Result<Self> {
        if declaration.kind != SEARCH_KIND {
            return Err(malformed("kind"));
        }
        let spec = SearchSpec::decode(&declaration.spec).map_err(|_| malformed("spec"))?;
        let version = i64::try_from(declaration.generation).map_err(|_| malformed("generation"))?;
        Ok(Self {
            name: declaration.name.clone(),
            ordinal: declaration.generation as u32,
            table: declaration.table.clone(),
            columns: declaration.columns.clone(),
            analyzer: spec.analyzer,
            version,
            history: spec.history,
        })
    }

    /// The artefact ID for the default paged writer and the definition's analyzer at its current version.
    pub fn artefact_id(&self) -> ArtefactId { self.artefact_id_for(crate::file::FORMAT_VERSION) }

    pub(crate) fn artefact_id_for(&self, format: i32) -> ArtefactId {
        ArtefactId::new(self.ordinal, format!("{}.a{}p2f{}", self.analyzer, rtdb_text::ANALYZER_VERSION, format))
    }

    /// Whether the definition's files answer `query` on `column`: they hold the column's tokens under the query's analyzer.
    pub fn serves(&self, table: &TableRef, column: &str, analyzer: rtdb_text::Analyzer) -> bool {
        &self.table == table && self.analyzer == analyzer && self.columns.iter().any(|indexed| indexed == column)
    }
}

/// The search declarations in force in `read`'s captured table catalog (no clock or fixed-plan query).
pub async fn definitions_in(
    _database: &str,
    read: DatabaseSnapshot,
    _memory: Arc<MemoryBudget>,
    _now: Instant,
    cancellation: &CancellationToken,
) -> Result<Vec<SearchDefinition>> {
    if cancellation.is_cancelled() {
        return Err(Anomaly::interrupted("rtdb.search/cancelled", "Search definition read cancelled"));
    }
    let mut definitions = Vec::new();
    for snapshot in read.listed_partitions() {
        for declaration in snapshot.index_declarations() {
            if declaration.kind == SEARCH_KIND {
                definitions.push(SearchDefinition::from_declaration(declaration)?);
            }
        }
    }
    definitions.sort();
    definitions.dedup();
    Ok(definitions)
}

pub(crate) async fn committed_native_definition(
    context: Arc<QueryContext>,
    table: &TableRef,
    name: &str,
) -> Result<Option<SearchDefinition>> {
    let database = context.catalog.database(context.catalog.default_database())?;
    for snapshot in database.listed_partitions() {
        if let Some(declaration) = snapshot.table_catalog().index_declaration(table, name)
            && declaration.kind == SEARCH_KIND
        {
            return Ok(Some(SearchDefinition::from_declaration(declaration)?));
        }
    }
    Ok(None)
}

fn malformed(column: &str) -> Anomaly {
    Anomaly::fault("rtdb.search/malformed-definition", format!("Malformed search index definition in {column}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{inventory::TrieCatalog, live::LiveIndex, read::Read, snapshot::Snapshot, table_catalog::TableCatalog};
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::timestamp::Timestamp;

    #[tokio::test]
    async fn search_definitions_come_directly_from_captured_snapshot_declarations() -> Result<()> {
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "docs_body".into(),
            kind: SEARCH_KIND,
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 7,
            spec: SearchSpec { analyzer: rtdb_text::Analyzer::English, history: true }.encode(),
        };
        let snapshot = Snapshot::new(
            Arc::new(TrieCatalog::default()),
            Arc::new(TableCatalog::default().with_index_declaration(declaration)?),
            Arc::new(LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())),
            rtdb_testkit::keys::lineage_keys(),
        );
        let pool = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let read = DatabaseSnapshot::from_read(Read::new(snapshot, None), pool, rtdb_query::open_source);
        let found = definitions_in("xtdb", read, MemoryBudget::new(1 << 20), Timestamp(0).into(), &CancellationToken::new()).await?;
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].name, "docs_body");
        assert_eq!(found[0].analyzer, rtdb_text::Analyzer::English);
        assert!(found[0].history);
        assert_eq!(found[0].version, 7);
        Ok(())
    }
}
