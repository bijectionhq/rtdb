use std::sync::Arc;

use logkeeper_contract::Head;
use rtdb_log::log_error;
use rtdb_store::directory::Db;

use crate::{databases::WriterDatabases, lifecycle::CellLifecycle};
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, Timestamp,
    adapter::{AdapterHandoff, AdapterReceipt, AdapterWriter, Submit, SubmitSeal},
    adapter_erase::{EraseRows, ErasedRows},
    applied_cut::Cut,
    writer_seal::WriterSeal,
};

use super::DatabaseHandle;

pub(super) struct ReaderScope {
    cell: Arc<CellLifecycle>,
    db: Db,
}

impl ReaderScope {
    async fn check(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.cell.check_adapter_reader_scope(self.db, writer_epoch, pool).await
    }
}

impl CellLifecycle {
    pub async fn open_adapter_reader(
        self: &Arc<Self>, databases: &dyn WriterDatabases, db_id: rtdb_types::lineage::LineageDbId,
    ) -> Result<DatabaseHandle> {
        let db = Db(db_id.0);
        self.registers().shared().quarantines().require_clear(self.cell(), db).await?;
        let log = self.db_log(db);
        let head = log.head().await.map_err(log_error)?;
        let storage = databases.storage();
        let buffers = storage.buffers();
        let database = storage.reader_at_head(log, head, buffers.object_store().as_ref(), None).await?;
        Ok(DatabaseHandle::open_with_reader(database, Some(ReaderScope { cell: Arc::clone(self), db })))
    }

    async fn check_adapter_reader_scope(&self, db: Db, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        if pool.is_some_and(|pool| pool != self.pool().as_str()) {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                "The workload grant names a different writer pool"));
        }
        let log = self.db_log(db);
        let (head, epoch) = log.head_with_epoch().await.map_err(log_error)?;
        if matches!(head.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(Anomaly::ended());
        }
        if matches!(head.value, Head::End { .. }) {
            return Err(Anomaly::gone("The database has ended"));
        }
        self.registers().shared().quarantines().require_clear(self.cell(), db).await?;
        self.registers().shared().suspensions().admission(self.cell(), db).await?.require_scope(&log.db, epoch, writer_epoch)
    }
}

impl DatabaseHandle {
    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.database.lock().await.writes().adapter_writer().await
    }

    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: Submit, seal: SubmitSeal, grant_expiry: Option<Timestamp>,
    ) -> Result<(AdapterReceipt, Option<WriterSeal>)> {
        let (receipt, seal) = self.writes.adapter_submit(epoch, principal, submit, seal, grant_expiry).await?;
        Ok((AdapterReceipt {
            basis: receipt.basis, system_time: receipt.system_time, adapter: receipt.adapter,
        }, seal))
    }

    pub async fn adapter_handoff(&self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.database.lock().await.seat_lifecycle().adapter_handoff(from_epoch).await
    }

    pub async fn adapter_tip_seal(&self) -> Result<Option<WriterSeal>> {
        self.database.lock().await.write_view().tip_seal().await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        let database = self.database.lock().await;
        let view = database.write_view();
        if let Some(seal) = view.exact_seal(position).await? {
            return Ok(Some(seal));
        }
        Ok(view.adapter_cut_evidence(position).await?.map(|(_, seal)| seal))
    }

    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        self.database.lock().await.write_view().adapter_frame_digest(position).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        self.database.lock().await.write_view().adapter_cut_evidence(position).await
    }

    pub async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        match &self.reader {
            Some(reader) => reader.check(writer_epoch, pool).await,
            None => self.database.lock().await.require_scope_in_pool(writer_epoch, pool).await,
        }
    }

    pub async fn hold_feed(&self, name: &str, after: u64, until: Timestamp) -> Result<Cut> {
        self.database.lock().await.forks().hold_feed(name, after, until).await
    }

    pub async fn erase_rows(&self, request: EraseRows) -> Result<ErasedRows> {
        self.database.lock().await.erase_rows(request).await
    }
}
