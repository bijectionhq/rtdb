use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::object_keys::spatial_posting_id;
use rtdb_fold_persisted::derived::ArtefactDefinition;
use rtdb_format::derived::IndexDeclaration;
use rtdb_query::{DatabaseSnapshot, QueryContext};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use tokio_util::sync::CancellationToken;

use crate::plugin::{SPATIAL_KIND, SpatialSpec};

pub(crate) use rtdb_columnar::object_keys::SPATIAL_ARTEFACT_KIND as KIND;

pub(crate) struct Definition {
    pub(crate) name: String,
    pub(crate) ordinal: u32,
    pub(crate) table: TableRef,
    pub(crate) geometry: String,
    pub(crate) partition: Vec<String>,
    pub(crate) generation: i64,
    pub(crate) reservation: Arc<MemoryReservation>,
}

impl Definition {
    pub(crate) fn from_declaration(declaration: &IndexDeclaration, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if declaration.kind != SPATIAL_KIND || SpatialSpec::decode(&declaration.spec).is_err() {
            return Err(malformed());
        }
        let geometry = declaration.columns.first().cloned().ok_or_else(malformed)?;
        let generation = i64::try_from(declaration.generation).map_err(|_| malformed())?;
        let bytes = 2 * std::mem::size_of::<Definition>() + 256
            + declaration.table.schema.len() + declaration.table.table.len()
            + declaration.name.len() + geometry.len()
            + declaration.partition_columns.iter().map(String::len).sum::<usize>();
        let reservation = memory.reserve(bytes)?;
        Ok(Self {
            name: declaration.name.clone(),
            ordinal: declaration.generation as u32,
            table: declaration.table.clone(),
            geometry,
            partition: declaration.partition_columns.clone(),
            generation,
            reservation,
        })
    }

    pub(crate) fn artefact_id(&self) -> rtdb_columnar::object_keys::ArtefactId {
        spatial_posting_id(self.ordinal)
    }

    pub(crate) fn artefact(&self) -> ArtefactDefinition {
        ArtefactDefinition {
            table: self.table.clone(),
            kind: KIND.into(),
            id: self.artefact_id(),
            version: self.generation,
            historical: true,
            group_bytes: None,
            packed: false,
        }
    }
}

/// The spatial declarations in force in `read`'s captured table catalog (no clock or fixed-plan query).
pub(crate) async fn definitions(
    _database: &str,
    read: DatabaseSnapshot,
    memory: Arc<MemoryBudget>,
    _now: rtdb_value::instant_text::Instant,
    cancellation: &CancellationToken,
) -> Result<Vec<Definition>> {
    if cancellation.is_cancelled() {
        return Err(Anomaly::interrupted("rtdb.spatial/cancelled", "Spatial definition read cancelled"));
    }
    let mut output = Vec::new();
    for snapshot in read.listed_partitions() {
        for declaration in snapshot.index_declarations() {
            if declaration.kind == SPATIAL_KIND {
                output.push(Definition::from_declaration(declaration, &memory)?);
            }
        }
    }
    Ok(output)
}

pub(crate) async fn committed_native_definition(
    context: Arc<QueryContext>,
    table: &TableRef,
    name: &str,
) -> Result<Option<Definition>> {
    let database = context.catalog.database(context.catalog.default_database())?;
    for snapshot in database.listed_partitions() {
        if let Some(declaration) = snapshot.table_catalog().index_declaration(table, name)
            && declaration.kind == SPATIAL_KIND
        {
            return Ok(Some(Definition::from_declaration(declaration, &context.memory)?));
        }
    }
    Ok(None)
}

fn malformed() -> Anomaly {
    Anomaly::fault("rtdb.spatial/path-catalog", "The spatial path catalog contains an invalid declaration")
}
