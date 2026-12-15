use std::{future::Future, sync::{Arc, Weak}};

use rtdb_database::read_progress::InflightBasis;
use rtdb_database::read_files::DatabaseFiles;
use rtdb_query::{DatabaseSnapshot, QueryAdmission, QueryDeliveryGuard};
use rtdb_value::error::{Anomaly, Result};

use crate::{LogQueryCapture, QueryCapture, capture::admitted_snapshot};

/// Opens the read session from its capture or the attachment's freshly admitted read. A log capture's statements each
/// open the stored tables they scan from its admitted read; a transaction's read its snapshot with its own writes.
/// `build` admits the snapshot with the guard its answer's delivery is checked against.
pub async fn open_captured_context<A, Open>(
    held: &Arc<A>, storage: &DatabaseFiles, capture: Option<&QueryCapture<A>>,
    open: impl FnOnce() -> Open,
    build: impl FnOnce(DatabaseSnapshot, Option<&rtdb_database::held_read::HeldRead>, Arc<dyn QueryDeliveryGuard>) -> Result<QueryAdmission>,
    delivery: impl FnOnce(Weak<A>, InflightBasis) -> Arc<dyn QueryDeliveryGuard>,
    lost_placement: impl FnOnce() -> Anomaly,
) -> Result<QueryAdmission>
where
    A: Send + Sync + 'static,
    Open: Future<Output = Result<LogQueryCapture<A>>>,
{
    let log_capture = match capture {
        Some(QueryCapture::Log(capture)) => {
            if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(held)) { return Err(lost_placement()); }
            Arc::clone(capture)
        }
        Some(QueryCapture::Transaction(capture)) => {
            if !std::ptr::eq(capture.attachment.as_ptr(), Arc::as_ptr(held)) { return Err(lost_placement()); }
            let overlaid = if capture.capture.has_basis() {
                capture.capture.clone().with_system_time_cap(Some(capture.current_time))?
            } else {
                capture.capture.clone()
            };
            // Reads include the transaction's writes above its captured snapshot.
            let guard = delivery(capture.attachment.clone(), capture.inflight.clone());
            return build(DatabaseSnapshot::from_capture(overlaid.capture().clone(), rtdb_query::open_source), None, guard);
        }
        None => Arc::new(open().await?),
    };
    let guard = delivery(log_capture.attachment.clone(), InflightBasis::of(&log_capture.read));
    build(admitted_snapshot(log_capture.read.clone(), storage)?, Some(&log_capture.read), guard)
}
