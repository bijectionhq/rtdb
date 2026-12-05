use std::sync::Arc;

use rtdb_columnar::OwnedBatch;
use rtdb_plan::{Catalog, QualifiedTable};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, time::Interval, logical::TimeUnit, timestamp::Timestamp, value::Value};

use crate::{
    QueryContext, range_evidence::{evidence_row_revision, open_evidence_point},
};

/// Exhaust one exact ordinary control cell over its installed epoch interval.
/// A new table is not an absence until the installed catalog covers it.
pub async fn read_funded_control_point(
    context: Arc<QueryContext>,
    table: TableRef,
    id: &EntityId,
    include_payload: bool,
) -> Result<Option<(OwnedBatch, Timestamp)>> {
    if table.schema != "public"
        || !matches!(table.table.as_str(), "bj_installation" | "bj_fact_root_admission" | rtdb_format::funded_control::FUNDED_RECEIPTS_TABLE)
        || !matches!(id, EntityId::String(text) if !text.is_empty() && text.len() <= 4096)
    {
        return Err(Anomaly::incorrect(
            "rtdb.clock/funded-control",
            "Invalid funded control point",
        ));
    }
    let catalog = QualifiedTable {
        database: context.catalog.default_database().into(),
        table: table.clone(),
    };
    let table_binding = context.catalog.table(&catalog)?.ok_or_else(unavailable)?;
    let mut columns = vec!["_valid_from", "_valid_to"];
    if include_payload {
        for name in table_binding
            .columns
            .keys()
            .filter(|name| !name.starts_with('_'))
        {
            if columns.len() >= 129 {
                return Err(unavailable());
            }
            columns.push(name.as_str());
        }
    }
    let valid = Interval::new(Timestamp(0), Timestamp::MAX)?;
    let mut cursor = open_evidence_point(
        context.clone(),
        table,
        id,
        Some(valid),
        &columns,
    )
    .await?
    .ok_or_else(unavailable)?;
    let mut row = None;
    while let Some(batch) = cursor.next_batch().await? {
        let data = batch.batch();
        if data.num_rows() == 0 {
            continue;
        }
        if data.num_rows() != 1 || row.is_some() {
            return Err(unavailable());
        }
        let column = |name| {
            let (slot, field) = data
                .schema_ref()
                .column_with_name(name)
                .ok_or_else(unavailable)?;
            rtdb_columnar::read_value(field, data.column(slot).as_ref(), 0)
        };
        if !matches!(
            column("_valid_from")?,
            Value::Timestamp {
                value: 0,
                unit: TimeUnit::Microsecond,
                ..
            }
        ) || column("_valid_to")? != Value::Null
        {
            return Err(unavailable());
        }
        let revision = evidence_row_revision(data, 0, id, &context.memory)?;
        row = Some((batch, revision));
    }
    context.check_cancelled()?;
    Ok(row)
}

fn unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.clock/funded-control-scope",
        "The installed funded control does not cover one complete epoch slice",
    )
}
