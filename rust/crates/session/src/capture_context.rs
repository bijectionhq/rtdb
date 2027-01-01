use std::{future::Future, sync::Arc};

use rtdb_database::read_progress::InflightBasis;
use rtdb_adapter_feeds::read_files::DatabaseFiles;
use rtdb_query::{DatabaseSnapshot, QueryAdmission, QueryDeliveryGuard};
use rtdb_value::error::{Anomaly, Result};

use crate::{capture::TransactionCapture, LogQueryCapture, QueryCapture, engine_snapshot::admitted_snapshot};

/// Opens the snapshot of an open transaction with its own writes.
async fn open_transaction_context<A: Send + Sync + 'static>(
    held: &Arc<A>, transaction: &TransactionCapture<A>,
    build: impl FnOnce(DatabaseSnapshot, Option<&rtdb_database::held_read::HeldRead>, Arc<dyn QueryDeliveryGuard>) -> Result<QueryAdmission>,
    delivery: impl FnOnce(InflightBasis) -> Arc<dyn QueryDeliveryGuard>,
    lost_placement: impl FnOnce() -> Anomaly,
) -> Result<QueryAdmission> {
    if !std::ptr::eq(transaction.attachment.as_ptr(), Arc::as_ptr(held)) { return Err(lost_placement()); }
    let overlaid = &transaction.capture;
    overlaid.read().snapshot().check_system_time_cap(overlaid.cap())?;
    let guard = delivery(InflightBasis::of(overlaid.read()));
    build(DatabaseSnapshot::from_capture(overlaid.clone(), rtdb_query::open_source).with_definitions().await?, None, guard)
}

/// Opens the read session from its capture or the attachment's freshly admitted read. A log capture's statements each
/// open the stored tables they scan from its admitted read; a transaction's read its snapshot with its own writes.
/// `build` admits the snapshot with the guard its answer's delivery is checked against.
pub async fn open_captured_context<A, Open>(
    held: &Arc<A>, storage: &DatabaseFiles, capture: Option<&QueryCapture<A>>,
    open: impl FnOnce() -> Open,
    build: impl FnOnce(DatabaseSnapshot, Option<&rtdb_database::held_read::HeldRead>, Arc<dyn QueryDeliveryGuard>) -> Result<QueryAdmission>,
    delivery: impl FnOnce(InflightBasis) -> Arc<dyn QueryDeliveryGuard>,
    lost_placement: impl FnOnce() -> Anomaly,
) -> Result<QueryAdmission>
where
    A: Send + Sync + 'static,
    Open: Future<Output = Result<LogQueryCapture<A>>>,
{
    let fresh;
    let log_capture = match capture {
        Some(QueryCapture::Log(capture)) => capture.as_ref(),
        Some(QueryCapture::Transaction(transaction)) => {
            return open_transaction_context(held, transaction, build, delivery, lost_placement).await;
        }
        None => {
            fresh = open().await?;
            &fresh
        }
    };
    if !std::ptr::eq(log_capture.attachment.as_ptr(), Arc::as_ptr(held)) { return Err(lost_placement()); }
    let guard = delivery(InflightBasis::of(&log_capture.read));
    build(admitted_snapshot(log_capture.read.clone(), storage).await?, Some(&log_capture.read), guard)
}
