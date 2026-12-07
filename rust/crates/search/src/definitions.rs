
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{BooleanArray, Int64Array};
use rtdb_columnar::{TextCell, from_field, selected_cell, text_cell, utf8_list};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::object_keys::ArtefactId;
use rtdb_plan::{Catalog, IndexDefinitionRead, index_definitions_relation};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, value::Value};
use rtdb_value::instant_text::Instant;
use tokio_util::sync::CancellationToken;

/// One version of a search index definition, as `xt.search_indexes` holds it (fts.allium: SearchIndexDefinition).
/// `ordinal` is the one the table registry gave its row; artefacts name the definition by it, never by `name`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SearchDefinition {
    pub name: String, pub ordinal: u32, pub table: TableRef, pub columns: Vec<String>, pub analyzer: rtdb_text::Analyzer, pub version: i64, pub history: bool,
}

impl SearchDefinition {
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

pub const DEFINITIONS: (&str, &str) = ("xt", "search_indexes");
const DEFINITION_FIELDS: &[&str] = &["schema_name", "table_name", "columns", "version", "history", "analyzer"];


/// The definitions in force in `read`, as of `now` in valid time.
pub async fn definitions_in(database: &str, read: DatabaseSnapshot, memory: Arc<MemoryBudget>, now: Instant, cancellation: &CancellationToken) -> Result<Vec<SearchDefinition>> {
    let table = TableRef::new(DEFINITIONS.0, DEFINITIONS.1);
    if !read.partitions().iter().any(|snapshot| snapshot.contains_table(&table)) { return Ok(Vec::new()); }
    let catalog = CatalogSnapshot::new(database, BTreeMap::from([(database.to_string(), read)]), false)?;
    let context = QueryContext::new(catalog, Arc::clone(&memory), now, "UTC", QueryOptions::default(), cancellation)?;
    read_catalog_definitions(context, &table, IndexDefinitionRead::Declared, Vec::new()).await
}

pub(crate) async fn native_build_definitions(
    database: &str, read: DatabaseSnapshot, memory: &Arc<MemoryBudget>, now: Instant, cancellation: &CancellationToken,
) -> Result<Vec<SearchDefinition>> {
    let table = TableRef::new("xt", rtdb_fold_persisted::ranked_build::SEARCH_BUILD_CATALOG);
    if !read.partitions().iter().any(|snapshot| snapshot.contains_table(&table)) { return Ok(Vec::new()); }
    let catalog = CatalogSnapshot::new(database, BTreeMap::from([(database.to_owned(), read)]), false)?;
    let context = QueryContext::new(catalog, Arc::clone(memory), now, "UTC", QueryOptions::default(), cancellation)?;
    read_native_definitions(context, &table, None).await
}

pub(crate) async fn committed_native_definition(
    context: Arc<QueryContext>, table: &TableRef, name: &str,
) -> Result<Option<SearchDefinition>> {
    let catalog = TableRef::new("xt", rtdb_fold_persisted::ranked_build::SEARCH_BUILD_CATALOG);
    if !context.catalog.database(context.catalog.default_database())?.partitions().iter()
        .any(|snapshot| snapshot.contains_table(&catalog))
    {
        return Ok(None);
    }
    let id = rtdb_fold_persisted::ranked_build::ranked_build_id(table, name);
    let mut definitions = read_native_definitions(context, &catalog, Some(id)).await?;
    Ok(definitions.pop().filter(|definition| definitions.is_empty()
        && &definition.table == table && definition.name == format!("{name}~native")))
}

async fn read_native_definitions(context: Arc<QueryContext>, table: &TableRef, id: Option<String>) -> Result<Vec<SearchDefinition>> {
    let read = IndexDefinitionRead::Native { required: &["history", "analyzer"], by_id: id.is_some() };
    read_catalog_definitions(context, table, read, id.into_iter().map(Value::Utf8).collect()).await
}

async fn read_catalog_definitions(
    context: Arc<QueryContext>, table: &TableRef, read: IndexDefinitionRead<'_>, arguments: Vec<Value>,
) -> Result<Vec<SearchDefinition>> {
    let relation = index_definitions_relation(&context.catalog, table, DEFINITION_FIELDS, read)?;
    let cursor = PreparedQuery::new_in(relation, &context.memory)?.execute(Arc::clone(&context), arguments).await?;
    read_definitions(&context, cursor).await
}



/// `context` is the read's: the registry at its cut gives each definition version's ordinal.
async fn read_definitions(
    context: &QueryContext, mut cursor: rtdb_query::QueryCursor,
) -> Result<Vec<SearchDefinition>> {
    let mut definitions = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.batch();
        let schema = batch.schema_ref();
        for row in 0..batch.num_rows() {
            let cell = |column: usize| (schema.field(column), batch.column(column).as_ref());
            let text = |column| {
                let (field, array) = cell(column);
                let logical = from_field(field)?;
                match text_cell(&logical, field, array, row)? {
                    TextCell::Utf8(text) => Ok(text),
                    _ => Err(malformed(field.name())),
                }
            };
            let (field, array) = cell(3);
            let columns = utf8_list(field, array, row)?.ok_or_else(|| malformed("columns"))?
                .map(|text| text.map(str::to_owned)).collect::<Result<Vec<_>>>()?;
            let (field, array) = cell(4);
            let (_, version, position) = selected_cell(field, array, row)?.ok_or_else(|| malformed("version"))?;
            let version = version.as_any().downcast_ref::<Int64Array>().ok_or_else(|| malformed("version"))?.value(position);
            let table = TableRef::new(text(1)?, text(2)?);
            let (field, array) = cell(5);
            let history = match selected_cell(field, array, row)? {
                None => true,
                Some((_, history, position)) => history.as_any().downcast_ref::<BooleanArray>()
                    .ok_or_else(|| malformed("history"))?.value(position),
            };
            let analyzer = optional_analyzer(cell(6), row)?;
            let key = rtdb_fold_persisted::table_catalog::DefinitionKey {
                scope: "xt".to_owned(), id: text(7)?.to_owned(), version,
            };
            let ordinal = rtdb_query::definition_ordinal(context, &key)?.ok_or_else(|| malformed("ordinal"))?;
            definitions.push(SearchDefinition { name: text(0)?.to_owned(), ordinal, table, columns, analyzer, version, history });
        }
    }
    definitions.sort();
    Ok(definitions)
}

/// A definition without an analyzer uses the simple one.
fn optional_analyzer((field, array): (&arrow_schema::Field, &dyn arrow_array::Array), row: usize) -> Result<rtdb_text::Analyzer> {
    match text_cell(&from_field(field)?, field, array, row)? {
        TextCell::Utf8(name) => rtdb_text::Analyzer::parse(name).ok_or_else(|| malformed("analyzer")),
        TextCell::Missing => Ok(rtdb_text::Analyzer::Simple),
        TextCell::Other => Err(malformed("analyzer")),
    }
}

fn malformed(column: &str) -> Anomaly {
    Anomaly::fault("rtdb.search/malformed-definition", format!("Malformed search index definition in {column}"))
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use std::collections::BTreeMap;

    use rtdb_fold_persisted::{HeadState, PartitionState};
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_fold_persisted::pages::{BoundedCatalog, PageCache};
    use rtdb_value::coord::TimedCut as Cut;
    use rtdb_fold_persisted::meta::{FoldMeta};
    use rtdb_fold_core::erase_mask::{LineageErasures, ErasedSubjects};
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::ObjectStore;
    use rtdb_unit_store::cache::BufferPool;
    use {
        rtdb_value::{id::EntityId, time::Interval, ordered::StructFields, timestamp::Timestamp, coord::Cut as Basis, position::{TransactionKey, TxId}, value::Value},
        rtdb_budget::kernel::DatabaseId,
    };

    use super::*;

    async fn read_definitions(head: &HeadState, storage: &Arc<BufferPool>) -> Result<Vec<SearchDefinition>> {
        let read = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::read(head, None, head.cut())?], Arc::clone(storage), rtdb_query::open_source);
        definitions_in("xtdb", read, MemoryBudget::new(1 << 26), Timestamp(1_000).into(), &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn a_definition_naming_an_erased_entity_is_not_read() -> Result<()> {
        let keys = rtdb_testkit::keys::lineage_keys();
        let table = TableRef::new(DEFINITIONS.0, DEFINITIONS.1);
        let state = PartitionState::empty(Default::default(), keys.clone())?;
        let mut tx = TransactionBuffer::new(state.snapshot(), TransactionKey { tx_id: TxId(1), system_time: Timestamp(1_000) },
            MemoryBudget::new(1 << 24))?;
        tx.put(table.clone(), StructFields::from([
            ("_id".into(), Value::Utf8("docs_body".into())), ("schema_name".into(), Value::Utf8("public".into())),
            ("table_name".into(), Value::Utf8("docs".into())), ("columns".into(), Value::list(vec![Value::Utf8("body".into())])),
            ("version".into(), Value::I64(1)), ("history".into(), Value::Bool(true)), ("analyzer".into(), Value::Utf8("english".into())),
        ]), Interval::ALL)?;
        state.apply(&tx.stage()?)?;

        let snapshot = state.snapshot();
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(DatabaseId([7; 32]), snapshot.table_catalog().clone(), store.clone(),
            keys.object_names().clone(), PageCache::new(MemoryBudget::new(1 << 20)));
        let meta = FoldMeta::new([7; 16]).advance(Cut { basis: Basis::new([7; 16], 1), system_time: Timestamp(1_000) })?;
        let head = HeadState { snapshot, catalog: Arc::new(catalog), meta: Arc::new(meta) };
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        assert_eq!(read_definitions(&head, &storage).await?.len(), 1, "no erase names the definition");

        let mut erased = LineageErasures::default();
        erased.add(&ErasedSubjects { t_e: Timestamp(1_000), tables: BTreeMap::from([
            (table.clone(), BTreeMap::from([(keys.table(&table).of(&EntityId::String("docs_body".into())), u64::MAX)])),
        ]) });
        assert!(read_definitions(&head.with_lineage_erasures(Arc::new(erased)), &storage).await?.is_empty());
        Ok(())
    }
}
