use std::sync::Arc;

use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Catalog, ColumnId, Field, QualifiedTable, Scan, TemporalFilter};
use rtdb_query_columnar::{FragmentBytes, encode_batch};
use rtdb_query_scan::ScanFragment;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, logical::TimeUnit, position::TransactionKey, value::Value};

use crate::context::{Execution, QueryContext, cancelled};
use rtdb_query_operators::expression_execution::OuterRows;
use crate::invalid;

/// Evaluates a delegated scan at the coordinator's exact captured transaction head.
pub async fn evaluate_fragment(context: Arc<QueryContext>, fragment: &ScanFragment) -> Result<Vec<u8>> {
    Ok(evaluate_fragment_retained(context, fragment).await?.into_bytes())
}

/// Evaluates a fragment and keeps the wire allocation charged while the caller sends it.
pub async fn evaluate_fragment_retained(context: Arc<QueryContext>, fragment: &ScanFragment) -> Result<FragmentBytes> {
    let cancellation = context.cancellation.clone();
    let owner = context.owner_cancellation.clone();
    let work = evaluate_retained_fragment(Arc::clone(&context), fragment);
    let work = owner.run_until_cancelled(cancellation.run_until_cancelled(work));
    context.reading(async { work.await.flatten().ok_or_else(cancelled)? }).await
}

async fn evaluate_retained_fragment(context: Arc<QueryContext>, fragment: &ScanFragment) -> Result<FragmentBytes> {
    let database = context.catalog.database(fragment.database())?.clone();
    let [snapshot] = database.partitions() else { return Err(invalid("fragment-partitions", "A fragment reads a database of one partition")) };
    let memory = Arc::clone(&context.memory);
    let mut arguments = rtdb_query_functions::parameters::BoundParameters::new(Vec::new(), Vec::new(), &memory)?;
    arguments.use_execution_budget(&memory);
    let execution = Execution { parameters: Arc::new(arguments), outer: OuterRows::empty(&memory)?, context, bindings: None, analysis: None };
    if snapshot.has_overlays() || snapshot.system_time_cap() != Some(fragment.basis.system_time)
        || !Box::pin(records_transaction(snapshot, &database.storage, &execution, fragment.database(), fragment.basis)).await?
    {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.query/fragment-basis", format!("This node cannot serve the fragment's basis {:?}", fragment.basis)));
    }
    let mut batches = crate::scan::open_fragment(snapshot.clone(), Arc::clone(&database.storage), fragment, execution)?;
    let mut encoded = FragmentBytes::new(&memory)?;
    while let Some(batch) = batches.next_batch().await? { encode_batch(&batch, &memory, &mut encoded)?; }
    Ok(encoded)
}

/// Whether `basis` names a transaction, committed or aborted, that `xt.txs` records in `snapshot`, read at its cut.
async fn records_transaction(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, execution: &Execution, database: &str, basis: TransactionKey,
) -> Result<bool> {
    let txs = TableRef::new("xt", "txs");
    let qualified = QualifiedTable { database: database.to_owned(), table: txs.clone() };
    let Some(table) = execution.context.catalog.table(&qualified)? else { return Ok(false); };
    let column = Field {
        id: ColumnId(0), name: "system_time".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: table.scan_column_type("system_time"),
    };
    let iids = [snapshot.iids(&txs).of(&EntityId::Integer(basis.tx_id.0))].into();
    let scan = Scan {
        table, columns: vec![column], valid_time: TemporalFilter::All, system_time: TemporalFilter::Default, clamp_valid_time: false,
        access: rtdb_plan::ScanAccess::from_points(Some(iids)), predicates: Vec::new(), nullness: Default::default(),
    };
    let mut cursor = crate::scan::open_partition(snapshot.clone(), Arc::clone(storage), scan, execution.clone()).await?;
    while let Some(page) = Box::pin(cursor.next_batch()).await? {
        for row in 0..page.len {
            if let Value::Timestamp { value, unit: TimeUnit::Microsecond, .. } = page.columns[0].value(row)?
                && value == basis.system_time.0
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
