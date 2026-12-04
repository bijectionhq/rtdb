use rtdb_tx::transact::{ROW_CUSTODY, ScopedTransact, prepare_custody, workload};
use rtdb_types::{
    Result, Timestamp, kernel::LabelScope, rtdb_v1::Basis, store::writer::StoreWriterHandoff,
};

use super::DatabaseHandle;
use crate::transaction::{OrderedReceipt, OrderedTransaction};
use crate::store_writer::StoreWriterSettlement;

impl DatabaseHandle {
    pub async fn transact(&self, request: OrderedTransaction) -> Result<OrderedReceipt> {
        let mut request = request.into_kernel_request();
        if request.uses_custody() && self.features.contains(&ROW_CUSTODY) {
            let head = self.current_head().await?;
            let vault = self.tokens.custody_vault().with_origins(head.fold().meta.custody().origins());
            prepare_custody(&mut request, &vault).await?;
        }
        self.writes.transact(request).await.map(Into::into)
    }

    pub async fn transact_scoped(
        &self, request: OrderedTransaction, labels: LabelScope, receipt_namespace: [u8; 32],
    ) -> Result<OrderedReceipt> {
        self.writes.transact_scoped(request.into_kernel_request(), labels, receipt_namespace).await.map(Into::into)
    }

    pub async fn transact_at_epoch(&self, request: OrderedTransaction, epoch: u64, expiry: Timestamp) -> Result<OrderedReceipt> {
        self.writes.transact_at_epoch(request.into_kernel_request(), epoch, expiry).await.map(Into::into)
    }

    pub async fn submit_response(&self, request: OrderedTransaction) -> Result<OrderedReceipt> {
        let request = request.into_kernel_request();
        if !request.is_response_release() {
            return Err(crate::custody_retirement::release_unavailable());
        }
        self.writes.transact(request).await.map(Into::into)
    }

    pub async fn tx_status(&self, key: &[u8]) -> Result<OrderedReceipt> {
        self.database.lock().await.writes().tx_status(key).await.map(Into::into)
    }

    pub async fn tx_status_scoped(&self, key: &[u8], scope: ScopedTransact<'_>) -> Result<OrderedReceipt> {
        self.database.lock().await.writes().tx_status_scoped(key, scope).await.map(Into::into)
    }

    pub async fn original_custody_receipt(&self, key: &[u8], basis: Basis) -> Result<OrderedReceipt> {
        self.database.lock().await.writes().original_custody_receipt(key, basis).await.map(Into::into)
    }

    pub async fn original_writer_receipt(&self, key: &[u8], basis: Basis) -> Result<OrderedReceipt> {
        self.database.lock().await.writes().original_writer_receipt(key, basis).await.map(Into::into)
    }

    pub async fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff) -> Result<StoreWriterSettlement> {
        self.database.lock().await.writes().store_writer_handoff_receipt(handoff).await.map(Into::into)
    }

    pub async fn workload(&self, request: workload::Request) -> Result<workload::Reply> {
        self.writes.workload(request).await
    }

    pub async fn managed_appointment_ready(&self, appointment: &workload::ManagedAppointment) -> Result<bool> {
        self.database.lock().await.writes().managed_appointment_ready(appointment).await
    }

    pub async fn managed_appointment_status(&self, appointment: &workload::ManagedAppointment, key: &[u8]) -> Result<OrderedReceipt> {
        self.database.lock().await.writes().managed_appointment_status(appointment, key).await.map(Into::into)
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_placed_handle_reads_back_its_ordered_transaction_receipt() {
    let cell = rtdb_testkit::placed::TestCell::new(std::sync::Arc::new(|| Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let handle = DatabaseHandle::open(cell.writer(id, 1).await);
    let key = vec![1; 16];
    let settled = handle.transact(rtdb_tx::transact::Transact {
        key: key.clone(),
        require: vec![],
        window: Default::default(),
        requires: vec![],
        guards: vec![],
        ops: vec![],
        otherwise: vec![],
        custody_request_digest: None,
        request_memory: None,
    }.into()).await.unwrap();
    let stored = handle.tx_status(&key).await.unwrap();
    assert_eq!(stored.basis, settled.basis);
    assert_eq!(stored.key, key);
}
