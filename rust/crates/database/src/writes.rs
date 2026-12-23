use rtdb_tx::transact::Receipt;
use rtdb_value::{labels::{LabelScope, ReaderScope}, error::Result, id::Place, timestamp::Timestamp};

use super::DatabaseHandle;
use super::transaction::{AnchorRouter, AnchoredRequest, OrderedTransaction};

impl DatabaseHandle {
    /// `request` as the writer takes it, anchored at the place its client's anchor names in this database's lineage.
    fn kernel_request(&self, request: OrderedTransaction) -> rtdb_tx::transact::GuardedWrite {
        request.anchored(&self.lineage_keys)
    }

    pub async fn transact(&self, request: OrderedTransaction) -> Result<Receipt> {
        self.transact_via(request, None).await
    }

    pub async fn transact_via(
        &self, mut request: OrderedTransaction, route: Option<(&dyn AnchorRouter, &str)>,
    ) -> Result<Receipt> {
        let visibility = request.take_visibility();
        let namespace = request.receipt_namespace();
        let request = self.kernel_request(request);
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
        }.map(Receipt::into_answer)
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

    pub async fn transact_scoped(
        &self, mut request: OrderedTransaction, labels: LabelScope, receipt_namespace: [u8; 32],
    ) -> Result<Receipt> {
        let visibility = request.take_visibility().unwrap_or_else(|| ReaderScope::scoped(labels.clone()).for_decision());
        self.writes.transact_scoped(self.kernel_request(request), labels, receipt_namespace, visibility)
            .await.map(Receipt::into_answer)
    }

    pub async fn transact_at_epoch(&self, request: OrderedTransaction, epoch: u64, expiry: Timestamp) -> Result<Receipt> {
        request.require_unrestricted_decision()?;
        self.writes.transact_at_epoch(self.kernel_request(request), epoch, expiry).await.map(Receipt::into_answer)
    }

    pub async fn tx_status(&self, key: &rtdb_value::retry_identity::RetryIdentity) -> Result<Receipt> {
        self.writes.tx_status(key).await.map(Receipt::into_answer)
    }

    /// `TxStatus` for a receipt its request anchored at `anchor`: across shards it is read at the shard owning that
    /// place (SHARD-v1 §7); at `Home` it is [`Self::tx_status`].
    pub async fn tx_status_at(&self, key: &rtdb_value::retry_identity::RetryIdentity, anchor: rtdb_value::id::Place) -> Result<Receipt> {
        self.tx_status_at_via(key, None, anchor, None).await
    }

    pub async fn tx_status_at_via(
        &self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: Place, route: Option<(&dyn AnchorRouter, &str)>,
    ) -> Result<Receipt> {
        if let (Some((router, pool)), Some(namespace)) = (route, namespace) && !anchor.is_home() {
            return router.route(self, pool, anchor, AnchoredRequest::Status { key: key.clone(), namespace }).await.map(Receipt::into_answer);
        }
        self.writes.anchored_receipt(key, namespace, anchor, rtdb_tx::transact::ReceiptMatch::Key).await.map(Receipt::into_answer)
    }

    /// `TxStatus` for a receipt anchored at the place a client's `anchor` names in this database's lineage (SHARD-v1
    /// §7, §11 F8), read as [`Self::tx_status_at`].
    pub async fn tx_status_anchored(&self, key: &rtdb_value::retry_identity::RetryIdentity, anchor: &rtdb_tx::transaction_api::request::Anchor) -> Result<Receipt> {
        self.tx_status_anchored_via(key, None, anchor, None).await
    }

    pub async fn tx_status_anchored_via(
        &self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: &rtdb_tx::transaction_api::request::Anchor, route: Option<(&dyn AnchorRouter, &str)>,
    ) -> Result<Receipt> {
        let place = anchor.place(&self.lineage_keys);
        self.tx_status_at_via(key, namespace, place, route).await
    }

    /// The place that a client's `anchor` names in this database's lineage, `Home` where it names none.
    pub fn place_of(&self, anchor: Option<&rtdb_tx::transaction_api::request::Anchor>) -> Place {
        anchor.map_or(Place::Home, |anchor| anchor.place(&self.lineage_keys))
    }

    /// Refuses unless this database's log holds the receipt that the request with `fingerprint` got under `key`.
    pub async fn require_recorded(
        &self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: [u8; 32], place: Place, fingerprint: [u8; 32],
    ) -> Result<()> {
        self.writes.anchored_receipt(key, Some(namespace), place, rtdb_tx::transact::ReceiptMatch::WriteFingerprint(fingerprint)).await.map(drop)
    }

    pub async fn tx_status_scoped(&self, key: &rtdb_value::retry_identity::RetryIdentity, labels: &LabelScope, receipt_namespace: [u8; 32]) -> Result<Receipt> {
        self.writes.tx_status_scoped(key, labels, receipt_namespace).await.map(Receipt::into_answer)
    }
}
