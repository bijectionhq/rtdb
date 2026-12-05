use std::{collections::BTreeSet, future::Future, sync::{Arc, Weak}};

use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_cell::database_handle::read_progress::InflightBasis;
use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_query::{QueryContext, QueryDeliveryGuard};
use {rtdb_value::{error::{Anomaly, Result}, instant_text::Instant, timestamp::Timestamp}, rtdb_log::selection::At};

use crate::{CaptureResidency, LogQueryCapture, connection::QueryBasis, QueryCapture, QueryHead};

#[derive(Clone, Copy)]
pub enum CatalogReadCut {
    Current,
    CurrentWriter,
    Single,
}

impl CatalogReadCut {
    pub fn fresh_read<C>(self, basis: &QueryBasis<C>) -> Result<(At, Timestamp)> {
        let time = basis.snapshot_time.unwrap_or(basis.current_time.as_micros()?);
        let at = if matches!(self, Self::CurrentWriter) { At::Linearizable } else { At::AsOf(time) };
        Ok((at, time))
    }
}

/// Opens the read session from its capture or the attachment's fresh query head.
pub async fn open_captured_context<A, Open>(
    held: &Arc<A>, database: &str, clock: Instant, capture: Option<&QueryCapture<A, QueryHead>>,
    open: impl FnOnce() -> Open, build: impl FnOnce(DatabaseRead) -> Result<Arc<QueryContext>>,
    delivery: impl FnOnce(Weak<A>, BTreeSet<CustodyGroupId>, InflightBasis) -> Arc<dyn QueryDeliveryGuard>,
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
            let context = build(capture.read.clone())?;
            // Reads include the transaction's writes above its captured snapshot.
            let guard = delivery(capture.attachment.clone(), capture.groups.clone(), capture.inflight.clone());
            return Ok(context.with_wire_snapshot_store(capture.read.clone().into_engine_read(), None, capture.current_time, clock)?
                .with_delivery_guard(guard).with_claim_reads(Some(Arc::clone(&capture.claim_reads))));
        }
        None => Arc::new(open().await?),
    };
    let read = &log_capture.read;
    let unloaded = read.head.read(read.cut, &[]).await?;
    let context = build(unloaded.clone())?;
    let guard = delivery(log_capture.attachment.clone(), read.custody_groups.clone(), InflightBasis::of(&read.head));
    let mut context = context.with_wire_snapshot_store(unloaded.into_engine_read(), None, read.cut.system_time, clock)?.with_delivery_guard(guard);
    if let Some(scan) = &read.custody_scan {
        context = scan.install(database, context)?;
    }
    let residency = CaptureResidency::new(Arc::clone(&log_capture), database, context.catalog.database_names());
    let catalog = &mut Arc::make_mut(&mut context).catalog;
    *catalog = catalog.clone().with_statement_residency(Arc::new(residency));
    Ok(context)
}
