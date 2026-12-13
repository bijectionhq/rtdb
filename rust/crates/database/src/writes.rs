use rtdb_tx::transact::Receipt;
use rtdb_value::{labels::{LabelScope, ReaderScope}, error::Result, id::Place, timestamp::Timestamp};

use super::DatabaseHandle;
use super::transaction::{AnchorRouter, AnchoredRequest, OrderedReceipt, OrderedTransaction};

impl DatabaseHandle {
    /// `request` as the writer takes it, anchored at the place its client's anchor names in this database's lineage.
    /// A request with no client anchor reads no head.
    async fn kernel_request(&self, request: OrderedTransaction) -> Result<rtdb_tx::transact::GuardedWrite> {
        if request.anchor().is_none() { return Ok(request.into_kernel_request()); }
        let head = self.current_head().await?;
        Ok(request.anchored(head.fold().snapshot().lineage_keys()))
    }

    pub async fn transact(&self, request: OrderedTransaction) -> Result<OrderedReceipt> {
        self.transact_via(request, None).await
    }

    pub async fn transact_via(
        &self, mut request: OrderedTransaction, route: Option<(&dyn AnchorRouter, &str)>,
    ) -> Result<OrderedReceipt> {
        let visibility = request.take_visibility();
        let namespace = request.receipt_namespace();
        let request = self.kernel_request(request).await?;
        let place = request.anchor;
        // Declarations and adapter submissions keep home's admission and settlement rules.
        let routed = !place.is_home() && request.adapter.is_none()
            && request.then.catalog.is_empty() && request.otherwise.catalog.is_empty();
        let request = match namespace {
            Some(namespace) => AnchoredRequest::Transact {
                request, namespace, visibility: visibility.unwrap_or_else(rtdb_value::labels::DecisionVisibility::unrestricted),
            },
            None => AnchoredRequest::InternalTransact { request, visibility },
        };
        match route.filter(|_| routed) {
            Some((router, pool)) => router.route(self, pool, place, request).await,
            None => self.execute_at_home(place, request).await,
        }.map(Into::into)
    }

    pub async fn execute_at_home(&self, place: Place, request: AnchoredRequest) -> Result<Receipt> {
        match request {
            AnchoredRequest::Transact { request, visibility, namespace } =>
                self.writes.transact_admitted(request, visibility, Some(namespace)).await,
            AnchoredRequest::Status { key, namespace } =>
                self.writes.anchored_receipt(&key, Some(namespace), place, rtdb_tx::transact::ReceiptMatch::Key).await,
            AnchoredRequest::InternalTransact { request, visibility: Some(visibility) } =>
                self.writes.transact_admitted(request, visibility, None).await,
            AnchoredRequest::InternalTransact { request, visibility: None } =>
                self.writes.transact(request).await,
        }
    }

    /// An erase receipt from a seated writer has the same home-side settlement as a local shard's.
    pub async fn settle_seated_receipt(&self, receipt: Receipt) -> Result<Receipt> {
        if receipt.erasure.is_some() {
            return self.writes.settle_shard_erase(receipt).await;
        }
        Ok(receipt)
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
        self.tx_status_at_via(key, None, anchor, None).await
    }

    pub async fn tx_status_at_via(
        &self, key: &[u8], namespace: Option<[u8; 32]>, anchor: Place, route: Option<(&dyn AnchorRouter, &str)>,
    ) -> Result<OrderedReceipt> {
        if let (Some((router, pool)), Some(namespace)) = (route, namespace) && !anchor.is_home() {
            return router.route(self, pool, anchor, AnchoredRequest::Status { key: key.to_vec(), namespace }).await.map(Into::into);
        }
        self.writes.anchored_receipt(key, namespace, anchor, rtdb_tx::transact::ReceiptMatch::Key).await.map(Into::into)
    }

    /// `TxStatus` for a receipt anchored at the place a client's `anchor` names in this database's lineage (SHARD-v1
    /// §7, §11 F8), read as [`Self::tx_status_at`].
    pub async fn tx_status_anchored(&self, key: &[u8], anchor: &rtdb_tx::transaction_api::request::Anchor) -> Result<OrderedReceipt> {
        self.tx_status_anchored_via(key, None, anchor, None).await
    }

    pub async fn tx_status_anchored_via(
        &self, key: &[u8], namespace: Option<[u8; 32]>, anchor: &rtdb_tx::transaction_api::request::Anchor, route: Option<(&dyn AnchorRouter, &str)>,
    ) -> Result<OrderedReceipt> {
        let head = self.current_head().await?;
        let place = anchor.place(head.fold().snapshot().lineage_keys());
        self.tx_status_at_via(key, namespace, place, route).await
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
        let initial = std::collections::BTreeSet::from([key.read_key()]);
        let (status, _) = rtdb_tx::transact::read_until(
            head,
            &self.buffers,
            &mut admission,
            initial,
            |reads| rtdb_tx::ledger::read_receipt_status(head, reads, key, witnessed_lower, self.record_facts()),
        )
        .await?;
        Ok(status)
    }
}
