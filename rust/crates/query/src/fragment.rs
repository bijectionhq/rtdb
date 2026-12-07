use std::sync::Arc;

use rtdb_format::{FragmentBytes, encode_batch};
use rtdb_query_scan::ScanFragment;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::context::{Execution, QueryContext, cancelled};
use crate::invalid;
use rtdb_query_operators::expression_execution::OuterRows;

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
    let mut arguments = rtdb_eval::parameters::BoundParameters::new(Vec::new(), Vec::new(), &memory)?;
    arguments.use_execution_budget(&memory);
    let execution = Execution { parameters: Arc::new(arguments), outer: OuterRows::empty(&memory)?, context: Arc::clone(&context), bindings: None, analysis: None };
    if snapshot.has_overlays() || snapshot.system_time_cap() != Some(fragment.basis.system_time)
        || !snapshot.records_transaction(&database.storage, &memory, &context.cancellation, fragment.basis).await?
    {
        return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.query/fragment-basis", format!("This node cannot serve the fragment's basis {:?}", fragment.basis)));
    }
    let mut batches = crate::scan::open_fragment(snapshot.clone(), Arc::clone(&database.storage), fragment, execution)?;
    let mut encoded = FragmentBytes::new(&memory)?;
    while let Some(batch) = batches.next_batch().await? { encode_batch(&batch, &memory, &mut encoded)?; }
    Ok(encoded)
}
