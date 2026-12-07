use std::{future::Future, sync::{Arc, Weak}};

use rtdb_cell::database_handle::read_progress::InflightBasis;
use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_query::{QueryContext, QueryDeliveryGuard};
use rtdb_value::{error::{Anomaly, Result}, instant_text::Instant};

use crate::{CaptureResidency, LogQueryCapture, QueryCapture, QueryHead, query_view::cap_database_read};

/// Opens the read session from its capture or the attachment's fresh query head.
pub async fn open_captured_context<A, Open>(
    held: &Arc<A>, database: &str, clock: Instant, capture: Option<&QueryCapture<A, QueryHead>>,
    open: impl FnOnce() -> Open, build: impl FnOnce(DatabaseRead) -> Result<Arc<QueryContext>>,
    delivery: impl FnOnce(Weak<A>, InflightBasis) -> Arc<dyn QueryDeliveryGuard>,
    lost_placement: impl FnOnce() -> Anomaly,
) -> Result<Arc<QueryContext>>
where
    A: Send + Sync + 'static,
    Open: Future<Output = Result<LogQueryCapture<A, QueryHead>>>,
{
    let log_capture = match capture {
        Some(QueryCapture::Log(capture)) => {
            if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(held)) { return Err(lost_placement()); }
            Arc::clone(capture)
        }
        Some(QueryCapture::Transaction(capture)) => {
            if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(held)) { return Err(lost_placement()); }
            let read = cap_database_read(capture.read.clone(), capture.current_time)?;
            let context = build(read)?.with_clock(clock, false);
            // Reads include the transaction's writes above its captured snapshot.
            let guard = delivery(capture.attachment.clone(), capture.inflight.clone());
            return Ok(context.with_delivery_guard(guard).with_claim_reads(Some(Arc::clone(&capture.claim_reads))));
        }
        None => Arc::new(open().await?),
    };
    let read = &log_capture.read;
    let unloaded = cap_database_read(read.unloaded().await?, read.cut.system_time)?;
    let context = build(unloaded)?.with_clock(clock, false);
    let guard = delivery(log_capture.attachment.clone(), InflightBasis::of(&read.head));
    let mut context = context.with_delivery_guard(guard);
    let residency = CaptureResidency::new(Arc::clone(&log_capture), database, context.catalog.database_names());
    let catalog = &mut Arc::make_mut(&mut context).catalog;
    *catalog = catalog.clone().with_statement_residency(Arc::new(residency));
    Ok(context)
}
