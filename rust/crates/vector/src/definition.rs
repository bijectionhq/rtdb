use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::object_keys::ArtefactId;
use rtdb_fold_persisted::derived::ArtefactDefinition;
use rtdb_format::derived::IndexDeclaration;
use rtdb_query::{DatabaseSnapshot, QueryContext};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, instant_text::Instant};
use tokio_util::sync::CancellationToken;

use crate::{plugin::{VECTOR_KIND, VectorSpec}, shortlist::admit_growth};

/// The artefact kind of approximate vector generations (vector.allium: VectorGeneration).
pub const KIND: &str = "vector";
/// The generation file layout; it participates in every artefact address.
pub(crate) const FILE_VERSION: u32 = 1;

/// How an approximate index selects candidates.
/// IVF is the only method: each generation is a pure function of its trie, so it is byte-deterministic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Method { Ivf }

impl Method {
    pub fn name(self) -> &'static str { match self { Self::Ivf => "ivf" } }

    pub fn parse(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "ivf" => Ok(Self::Ivf),
            _ => Err(Anomaly::incorrect("rtdb.vector/method", format!("Unknown approximate method {name}; the supported method is ivf"))),
        }
    }
}

/// The declared approximate route: its method and the recall it targets.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Approximate { pub method: Method, pub recall: f64 }

impl Approximate {
    pub fn new(method: Method, recall: f64) -> Result<Self> {
        if !(recall.is_finite() && recall > 0.0 && recall <= 1.0) {
            return Err(Anomaly::incorrect("rtdb.vector/recall", "An approximate recall target lies in (0, 1]"));
        }
        Ok(Self { method, recall })
    }
}

/// One generation of a vector index declaration, read directly from the captured table catalog.
#[derive(Clone, Debug, PartialEq)]
pub struct VectorDefinition {
    pub name: String,
    pub ordinal: u32,
    pub table: TableRef,
    pub column: String,
    pub partition: Vec<String>,
    pub dimensions: usize,
    pub approximate: Approximate,
    pub generation: i64,
}

impl VectorDefinition {
    pub fn from_declaration(declaration: &IndexDeclaration) -> Result<Self> {
        if declaration.kind != VECTOR_KIND {
            return Err(malformed("kind"));
        }
        let spec = VectorSpec::decode(&declaration.spec).map_err(|_| malformed("spec"))?;
        let column = declaration.columns.first().cloned().ok_or_else(|| malformed("column_name"))?;
        let generation = i64::try_from(declaration.generation).map_err(|_| malformed("generation"))?;
        Ok(Self {
            name: declaration.name.clone(),
            ordinal: declaration.generation as u32,
            table: declaration.table.clone(),
            column,
            partition: declaration.partition_columns.clone(),
            dimensions: spec.dimensions as usize,
            approximate: Approximate::new(spec.method, spec.recall)?,
            generation,
        })
    }

    /// The artefact ID: the definition's ordinal, its method and the file layout.
    pub fn artefact_id(&self) -> ArtefactId {
        ArtefactId::new(self.ordinal, format!("{}f{}", self.approximate.method.name(), FILE_VERSION))
    }

    /// Generations cover current tries; history and temporal ranges take the exact route.
    pub fn artefact(&self) -> ArtefactDefinition {
        ArtefactDefinition {
            table: self.table.clone(), kind: KIND.into(), id: self.artefact_id(), version: self.generation,
            historical: false, group_bytes: None, packed: false,
        }
    }

    /// The columns a generation build projects from each put.
    pub(crate) fn put_columns(&self) -> Vec<String> {
        let mut columns = self.partition.clone();
        columns.push(self.column.clone());
        columns
    }
}

/// Catalog metadata with its retained allocation grant.
pub struct CatalogDefinition {
    definition: VectorDefinition,
    _allocation: Arc<MemoryReservation>,
}

impl std::ops::Deref for CatalogDefinition {
    type Target = VectorDefinition;

    fn deref(&self) -> &VectorDefinition { &self.definition }
}

pub struct Definitions {
    rows: Vec<CatalogDefinition>,
    allocation: Arc<MemoryReservation>,
}

impl Definitions {
    fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { rows: Vec::new(), allocation: memory.reserve(0)? })
    }

    fn push(&mut self, row: CatalogDefinition) -> Result<()> {
        admit_growth(&mut self.rows, 0, Arc::get_mut(&mut self.allocation).expect("vector catalog owns its allocation"))?;
        self.rows.push(row);
        Ok(())
    }

    pub fn rows(&self) -> &[CatalogDefinition] { &self.rows }

    fn sort(&mut self, memory: &Arc<MemoryBudget>) -> Result<()> {
        let _sort = memory.reserve(self.rows.len().saturating_mul(std::mem::size_of::<CatalogDefinition>()))?;
        self.rows.sort_by(|left, right| (&left.table, &left.name, left.generation).cmp(&(&right.table, &right.name, right.generation)));
        Ok(())
    }

    pub(crate) fn take(&mut self, matches: impl Fn(&VectorDefinition) -> bool) -> Option<CatalogDefinition> {
        let index = self.rows.iter().position(|definition| matches(definition))?;
        Some(self.rows.swap_remove(index))
    }
}

/// The vector declarations in force in `read`'s captured table catalog (no clock or fixed-plan query).
pub async fn definitions_in(
    _database: &str,
    read: DatabaseSnapshot,
    memory: Arc<MemoryBudget>,
    _now: impl Into<Instant>,
    cancellation: &CancellationToken,
) -> Result<Definitions> {
    if cancellation.is_cancelled() {
        return Err(Anomaly::interrupted("rtdb.vector/cancelled", "Vector definition read cancelled"));
    }
    let mut definitions = Definitions::new(&memory)?;
    for snapshot in read.listed_partitions() {
        for declaration in snapshot.index_declarations() {
            if declaration.kind == VECTOR_KIND {
                let definition = VectorDefinition::from_declaration(declaration)?;
                let allocation = memory.reserve(definition_bytes(&definition))?;
                definitions.push(CatalogDefinition { definition, _allocation: allocation })?;
            }
        }
    }
    definitions.sort(&memory)?;
    Ok(definitions)
}

pub(crate) async fn committed_native_definition(
    context: Arc<QueryContext>,
    table: &TableRef,
    name: &str,
) -> Result<Option<CatalogDefinition>> {
    let database = context.catalog.database(context.catalog.default_database())?;
    for snapshot in database.listed_partitions() {
        if let Some(declaration) = snapshot.table_catalog().index_declaration(table, name)
            && declaration.kind == VECTOR_KIND
        {
            let definition = VectorDefinition::from_declaration(declaration)?;
            let allocation = context.memory.reserve(definition_bytes(&definition))?;
            return Ok(Some(CatalogDefinition { definition, _allocation: allocation }));
        }
    }
    Ok(None)
}

pub(crate) async fn declared_definition_for(
    context: &rtdb_query::ScanRequest<'_>,
    table: &TableRef,
    column: &str,
) -> Result<Option<CatalogDefinition>> {
    let mut found: Option<VectorDefinition> = None;
    for snapshot in context.read.listed_partitions() {
        for declaration in snapshot.table_index_declarations(table) {
            if declaration.kind != VECTOR_KIND { continue; }
            let definition = VectorDefinition::from_declaration(declaration)?;
            if definition.column == column
                && found.as_ref().is_none_or(|prev| (&definition.name, definition.generation) < (&prev.name, prev.generation))
            {
                found = Some(definition);
            }
        }
    }
    match found {
        Some(definition) => {
            let allocation = context.memory.reserve(definition_bytes(&definition))?;
            Ok(Some(CatalogDefinition { definition, _allocation: allocation }))
        }
        None => Ok(None),
    }
}

fn definition_bytes(definition: &VectorDefinition) -> usize {
    [
        128,
        definition.name.capacity(),
        definition.table.schema.capacity(),
        definition.table.table.capacity(),
        definition.column.capacity(),
        definition.partition.capacity().saturating_mul(std::mem::size_of::<String>()),
    ].into_iter().chain(definition.partition.iter().map(String::capacity)).fold(0, usize::saturating_add)
}

fn malformed(column: &str) -> Anomaly {
    Anomaly::fault("rtdb.vector/malformed-definition", format!("Malformed vector index definition in {column}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{inventory::TrieCatalog, live::LiveIndex, read::Read, snapshot::Snapshot, table_catalog::TableCatalog};
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::timestamp::Timestamp;

    #[tokio::test]
    async fn vector_definitions_come_directly_from_captured_snapshot_declarations() -> Result<()> {
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "docs_emb".into(),
            kind: VECTOR_KIND,
            columns: vec!["embedding".into()],
            partition_columns: vec!["tenant".into()],
            generation: 5,
            spec: VectorSpec { dimensions: 64, method: Method::Ivf, recall: 0.9 }.encode(),
        };
        let snapshot = Snapshot::new(
            Arc::new(TrieCatalog::default()),
            Arc::new(TableCatalog::default().with_index_declaration(declaration)?),
            Arc::new(LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())),
            rtdb_testkit::keys::lineage_keys(),
        );
        let pool = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let read = DatabaseSnapshot::from_read(Read::new(snapshot, None), pool, rtdb_query::open_source);
        let defs = definitions_in("xtdb", read, MemoryBudget::new(1 << 20), Timestamp(0), &CancellationToken::new()).await?;
        assert_eq!(defs.rows().len(), 1);
        assert_eq!(defs.rows()[0].dimensions, 64);
        assert_eq!(defs.rows()[0].partition, ["tenant"]);
        Ok(())
    }
}
