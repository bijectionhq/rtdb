use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_tx::transact::prepare_custody;
use rtdb_tx::transaction_api::ROW_CUSTODY;
use {rtdb_value::{error::Result, timestamp::Timestamp, position::WireBasis as Basis}, rtdb_budget::kernel::LabelScope, rtdb_store::writer::StoreWriterHandoff};

use super::DatabaseHandle;
use super::transaction::{OrderedReceipt, OrderedTransaction};
use super::store_writer::StoreWriterSettlement;

impl DatabaseHandle {
    /// `request` as the writer takes it, anchored at the place its client's anchor names in this database's lineage.
    /// A request with no client anchor reads no head.
    async fn kernel_request(&self, request: OrderedTransaction) -> Result<rtdb_tx::transact::Transact> {
        if request.anchor().is_none() { return Ok(request.into_kernel_request()); }
        let head = self.current_head().await?;
        Ok(request.anchored(head.fold().snapshot.lineage_keys()))
    }

    pub async fn transact(&self, request: OrderedTransaction) -> Result<OrderedReceipt> {
        let mut request = self.kernel_request(request).await?;
        if request.uses_custody() && self.features.contains(&ROW_CUSTODY) {
            let head = self.current_head().await?;
            let vault = self.tokens.custody_vault().with_origins(head.fold().meta.custody_origins());
            prepare_custody(&mut request, &vault).await?;
        }
        self.writes.transact(request).await.map(Into::into)
    }

    pub async fn transact_scoped(
        &self, request: OrderedTransaction, labels: LabelScope, receipt_namespace: [u8; 32],
    ) -> Result<OrderedReceipt> {
        self.writes.transact_scoped(self.kernel_request(request).await?, labels, receipt_namespace).await.map(Into::into)
    }

    pub async fn transact_at_epoch(&self, request: OrderedTransaction, epoch: u64, expiry: Timestamp) -> Result<OrderedReceipt> {
        self.writes.transact_at_epoch(self.kernel_request(request).await?, epoch, expiry).await.map(Into::into)
    }

    pub async fn submit_response(&self, request: OrderedTransaction) -> Result<OrderedReceipt> {
        let request = request.into_kernel_request();
        if !request.is_response_release() {
            return Err(crate::custody_retirement::release_unavailable());
        }
        self.writes.transact(request).await.map(Into::into)
    }

    pub async fn tx_status(&self, key: &[u8]) -> Result<OrderedReceipt> {
        self.writes.tx_status(key).await.map(Into::into)
    }

    /// `TxStatus` for a receipt its request anchored at `anchor`: across shards it is read at the shard owning that
    /// place (SHARD-v1 §7); at `Home` it is [`Self::tx_status`].
    pub async fn tx_status_at(&self, key: &[u8], anchor: rtdb_value::id::Place) -> Result<OrderedReceipt> {
        self.writes.tx_status_at(key, anchor).await.map(Into::into)
    }

    /// `TxStatus` for a receipt anchored at the place a client's `anchor` names in this database's lineage (SHARD-v1
    /// §7, §11 F8), read as [`Self::tx_status_at`].
    pub async fn tx_status_anchored(&self, key: &[u8], anchor: &rtdb_tx::transaction_api::request::Anchor) -> Result<OrderedReceipt> {
        let head = self.current_head().await?;
        let place = anchor.place(head.fold().snapshot.lineage_keys());
        self.tx_status_at(key, place).await
    }

    pub async fn tx_status_scoped(&self, key: &[u8], labels: &LabelScope, receipt_namespace: [u8; 32]) -> Result<OrderedReceipt> {
        self.writes.tx_status_scoped(key, labels, receipt_namespace).await.map(Into::into)
    }

    pub async fn original_custody_receipt(&self, key: &[u8], basis: Basis) -> Result<OrderedReceipt> {
        self.writes.original_custody_receipt(key, basis).await.map(Into::into)
    }

    pub async fn original_writer_receipt(&self, key: &[u8], basis: Basis) -> Result<OrderedReceipt> {
        self.writes.original_writer_receipt(key, basis).await.map(Into::into)
    }

    pub async fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff) -> Result<StoreWriterSettlement> {
        self.writes.store_writer_handoff_receipt(handoff).await.map(Into::into)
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
        request_memory: None, anchor: Default::default(),
    }.into()).await.unwrap();
    let stored = handle.tx_status(&key).await.unwrap();
    assert_eq!(stored.basis, settled.basis);
    assert_eq!(stored.key, key);
}
