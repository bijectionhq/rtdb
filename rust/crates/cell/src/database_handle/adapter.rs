use rtdb_types::{
    Result, Timestamp,
    adapter::{AdapterHandoff, AdapterReceipt, AdapterWriter, Submit},
    adapter_erase::{EraseRows, ErasedRows},
    applied_cut::Cut,
    writer_seal::WriterSeal,
};

use super::DatabaseHandle;

impl DatabaseHandle {
    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.database.lock().await.writes().adapter_writer().await
    }

    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: Submit, exact: bool, grant_expiry: Option<Timestamp>,
    ) -> Result<(AdapterReceipt, Option<WriterSeal>)> {
        let (receipt, seal) = self.writes.adapter_submit(epoch, principal, submit, exact, grant_expiry).await?;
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
        self.database.lock().await.require_scope_in_pool(writer_epoch, pool).await
    }

    pub async fn hold_feed(&self, name: &str, after: u64, until: Timestamp) -> Result<Cut> {
        self.database.lock().await.forks().hold_feed(name, after, until).await
    }

    pub async fn erase_rows(&self, request: EraseRows) -> Result<ErasedRows> {
        self.database.lock().await.erase_rows(request).await
    }
}
