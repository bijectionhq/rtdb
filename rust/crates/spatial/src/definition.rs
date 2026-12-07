use std::{collections::BTreeMap, sync::Arc};

use rtdb_columnar::ArrowCell;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::object_keys::spatial_posting_id;
use rtdb_fold_persisted::artefact_contracts::ArtefactDefinition;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryCursor, QueryOptions};
use rtdb_value::{error::{Anomaly, Result}, spatial_geometry::SpatialGeometryEncoding, id::TableRef, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

pub(crate) use rtdb_columnar::object_keys::SPATIAL_ARTEFACT_KIND as KIND;

pub(crate) struct Definition {
    pub(crate) name: String,
    /// The ordinal its row was allocated; artefacts name the definition by it, never by `name`.
    pub(crate) ordinal: u32,
    pub(crate) table: TableRef,
    pub(crate) geometry: String,
    pub(crate) encoding: SpatialGeometryEncoding,
    pub(crate) partition: Vec<String>,
    pub(crate) generation: i64,
    pub(crate) reservation: Arc<MemoryReservation>,
}

impl Definition {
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

/// The definitions in force in `read`, as of `now` in valid time.
pub(crate) async fn definitions(
    database: &str,
    read: DatabaseSnapshot,
    memory: Arc<MemoryBudget>,
    now: rtdb_value::instant_text::Instant,
    cancellation: &CancellationToken,
) -> Result<Vec<Definition>> {
    let native = TableRef::new("xt", rtdb_fold_persisted::ranked_build::SPATIAL_BUILD_CATALOG);
    if !read.partitions().iter().any(|snapshot| snapshot.contains_table(&native)) {
        return Ok(Vec::new());
    }
    let catalog = CatalogSnapshot::new(database, BTreeMap::from([(database.to_owned(), read)]), false)?;
    let context = QueryContext::new(
        catalog,
        memory,
        now,
        "UTC",
        QueryOptions::default(),
        cancellation,
    )?;
    let mut output = Vec::new();
    if let Some(cursor) = rtdb_query::open_native_spatial_builds(Arc::clone(&context), None).await? {
        visit(&context, cursor, &context.memory, |definition| {
            output.reserve_exact(1);
            output.push(definition);
        }).await?;
    }
    Ok(output)
}

pub(crate) async fn committed_native_definition(
    context: Arc<QueryContext>, table: &TableRef, name: &str,
) -> Result<Option<Definition>> {
    let _id = context.memory.reserve(table.schema.len() + table.table.len() + name.len() + 64)?;
    let id = rtdb_fold_persisted::ranked_build::ranked_build_id(table, name);
    let Some(cursor) = rtdb_query::open_native_spatial_builds(Arc::clone(&context), Some(&id)).await? else { return Ok(None); };
    let (definition, duplicate) = select(&context, cursor, &context.memory).await?;
    Ok(definition.filter(|definition| !duplicate && &definition.table == table
        && definition.name.strip_suffix("~native") == Some(name)))
}



fn malformed() -> Anomaly {
    Anomaly::fault("rtdb.spatial/path-catalog", "The spatial path catalog contains an invalid declaration")
}

async fn select(
    context: &QueryContext, cursor: QueryCursor, memory: &Arc<MemoryBudget>,
) -> Result<(Option<Definition>, bool)> {
    let mut definition = None;
    let mut duplicate = false;
    visit(context, cursor, memory, |candidate| {
        if definition.is_some() {
            duplicate = true;
        } else {
            definition = Some(candidate);
        }
    }).await?;
    Ok((definition, duplicate))
}

/// Each row's ordinal is the one the registry at `context`'s cut gave its definition version.
async fn visit(
    context: &QueryContext, mut cursor: QueryCursor, memory: &Arc<MemoryBudget>, mut accept: impl FnMut(Definition),
) -> Result<()> {
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            let cell = |name| ArrowCell::named(batch, name, row);
            let text = |name| cell(name).and_then(ArrowCell::utf8).ok_or_else(malformed);
            let name = text("index_name")?;
            let schema = text("schema_name")?;
            let table = text("table_name")?;
            let columns = cell("columns")
                .and_then(ArrowCell::list)
                .ok_or_else(malformed)?;
            let generation = cell("version")
                .and_then(ArrowCell::int64)
                .ok_or_else(malformed)?;
            let key = rtdb_fold_persisted::table_catalog::DefinitionKey {
                scope: "xt".into(),
                id: text("_id")?.to_owned(), version: generation,
            };
            let ordinal = rtdb_query::definition_ordinal(context, &key)?.ok_or_else(malformed)?;
            let encoding = SpatialGeometryEncoding::parse(text("geometry_encoding")?)?;
            let suffix = "~native";
            if !(1..=16).contains(&columns.len()) {
                return Err(malformed());
            }
            let base = 2 * size_of::<Definition>() + 256 + 2 * (schema.len() + table.len() + name.len() + suffix.len());
            let mut reservation = memory.reserve(base)?;
            let table = TableRef::new(schema, table);
            if text("_id")? != rtdb_fold_persisted::ranked_build::ranked_build_id(&table, name)
            {
                return Err(malformed());
            }
            let count = columns.len();
            let mut names = [""; 16];
            for (target, column) in names.iter_mut().zip(columns) {
                *target = column.utf8().ok_or_else(malformed)?;
            }
            let partition = &names[1..count];
            let bytes = base.checked_add((count - 1) * size_of::<String>())
                .and_then(|bytes| names[..count].iter().try_fold(bytes, |sum, name| sum.checked_add(name.len())))
                .ok_or_else(crate::postings::work_limit)?;
            Arc::get_mut(&mut reservation).expect("catalog row owns its reservation").grow_to(bytes)?;
            accept(Definition {
                name: [name, suffix].concat(),
                ordinal,
                table,
                geometry: names[0].to_owned(),
                encoding,
                partition: partition.iter().map(|name| (*name).to_owned()).collect(),
                generation,
                reservation,
            });
        }
    }
    Ok(())
}
