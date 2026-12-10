use rtdb_value::{labels::{LabelScope, ReaderScope}, error::Result, timestamp::Timestamp};

use super::DatabaseHandle;
use super::transaction::{OrderedReceipt, OrderedTransaction};

impl DatabaseHandle {
    /// `request` as the writer takes it, anchored at the place its client's anchor names in this database's lineage.
    /// A request with no client anchor reads no head.
    async fn kernel_request(&self, request: OrderedTransaction) -> Result<rtdb_tx::transact::GuardedWrite> {
        if request.anchor().is_none() { return Ok(request.into_kernel_request()); }
        let head = self.current_head().await?;
        Ok(request.anchored(head.fold().snapshot().lineage_keys()))
    }

    pub async fn transact(&self, mut request: OrderedTransaction) -> Result<OrderedReceipt> {
        let visibility = request.take_visibility();
        let request = self.kernel_request(request).await?;
        match visibility {
            Some(visibility) => self.writes.transact_admitted(request, visibility).await,
            None => self.writes.transact(request).await,
        }.map(Into::into)
    }

    pub async fn transact_scoped(
        &self, mut request: OrderedTransaction, labels: LabelScope, receipt_namespace: [u8; 32],
    ) -> Result<OrderedReceipt> {
        let visibility = request.take_visibility().unwrap_or_else(|| ReaderScope::scoped(labels.clone()).for_decision());
        self.writes.transact_scoped(self.kernel_request(request).await?, labels, receipt_namespace, visibility)
            .await.map(Into::into)
    }

    pub async fn transact_at_epoch(&self, request: OrderedTransaction, epoch: u64, expiry: Timestamp) -> Result<OrderedReceipt> {
        request.require_unrestricted_decision()?;
        self.writes.transact_at_epoch(self.kernel_request(request).await?, epoch, expiry).await.map(Into::into)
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
        let place = anchor.place(head.fold().snapshot().lineage_keys());
        self.tx_status_at(key, place).await
    }

    pub async fn tx_status_scoped(&self, key: &[u8], labels: &LabelScope, receipt_namespace: [u8; 32]) -> Result<OrderedReceipt> {
        self.writes.tx_status_scoped(key, labels, receipt_namespace).await.map(Into::into)
    }
    /// Read-path status lookup for `key` over `rtdb$receipts` at a captured read (Pass E §3.3).
    ///
    /// Answerable on any replica without contacting the writer.
    pub async fn receipt_status(
        &self,
        key: &rtdb_tx::ledger::LedgerKey,
        witnessed_lower: Timestamp,
    ) -> Result<rtdb_tx::ledger::StatusRead> {
        let head = self.current_head().await?;
        self.receipt_status_at(head.fold(), key, witnessed_lower).await
    }

    /// Read-path status lookup for `key` over `rtdb$receipts` at an explicit captured `head`.
    pub async fn receipt_status_at(
        &self,
        head: &rtdb_fold_persisted::head::HeadState,
        key: &rtdb_tx::ledger::LedgerKey,
        witnessed_lower: Timestamp,
    ) -> Result<rtdb_tx::ledger::StatusRead> {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&memory)?;
        let initial = std::collections::BTreeSet::from([key.read_key(), key.raw_read_key()]);
        let (status, _) = rtdb_tx::transact::read_until(
            head,
            &self.buffers,
            &mut admission,
            initial,
            |reads| rtdb_tx::ledger::read_receipt_status(head, reads, key, witnessed_lower),
        )
        .await?;
        Ok(status)
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_placed_handle_reads_back_its_ordered_transaction_receipt() {
    use rtdb_tx::ledger::{LedgerKey, PrincipalKey, ReceiptStatus, RetryKey};

    let cell = crate::test_support::placed_cell::PlacedCell::new(std::sync::Arc::new(|| Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let handle = DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await));
    let key = vec![1; 16];
    let not_after = Timestamp(10 + 60_000_000);
    let settled = handle.transact(rtdb_tx::transact::GuardedWrite {
        key: key.clone(),
        require: vec![],
        window: rtdb_tx::transact::Window { not_before: None, before: None, not_after: Some(not_after) },
        requires: vec![],
        guards: vec![],
        then: rtdb_tx::transact::Effects::default(),
        otherwise: rtdb_tx::transact::Effects::default(),
        adapter: None,
        request_digest: None,
        request_memory: None, anchor: Default::default(),
    }.into()).await.unwrap();
    let stored = handle.tx_status(&key).await.unwrap();
    assert_eq!(stored.basis, settled.basis);
    assert_eq!(stored.key, key);

    let ledger_key = LedgerKey::new(PrincipalKey::ANONYMOUS, RetryKey::client(key.clone()).unwrap());
    let live = handle.receipt_status(&ledger_key, Timestamp(10)).await.unwrap();
    assert!(matches!(live.status, ReceiptStatus::Decided(ref r) if r.basis == settled.basis && r.replayed));
    let expired = handle.receipt_status(&ledger_key, not_after).await.unwrap();
    assert_eq!(expired.status, ReceiptStatus::NotDecided);
    let session_key = LedgerKey::new(PrincipalKey::ANONYMOUS, RetryKey::session([1; 16]));
    assert_eq!(handle.receipt_status(&session_key, Timestamp(10)).await.unwrap().status, ReceiptStatus::NotDecided);
}
