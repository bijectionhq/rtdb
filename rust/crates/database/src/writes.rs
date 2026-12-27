use rtdb_tx_contract::receipt::Receipt;
use {rtdb_domain::scope::{DecisionScope, ScopeGrant, ScopeFilter}, rtdb_value::{error::Result, id::Place, timestamp::Timestamp}};

use super::DatabaseHandle;
use super::transaction::{OrderedTransaction, ScopedVisibility, anchor_place, local_admission, scoped_visibility};

impl DatabaseHandle {
    /// `request` as the writer takes it, anchored at the place its client's anchor names in this database's lineage.
    fn kernel_request(&self, request: OrderedTransaction) -> rtdb_tx::transact::GuardedWrite {
        request.anchored(&self.lineage_keys)
    }

    /// Has the writer decide `request`. Its receipt stands at the place of its anchor, where [`Self::tx_status_at`] finds it:
    /// a write and its status go to the one writer of this database, wherever the anchor lies.
    pub async fn transact(&self, mut request: OrderedTransaction) -> Result<Receipt> {
        let visibility = request.take_visibility();
        let namespace = request.receipt_namespace();
        let request = self.kernel_request(request);
        match local_admission(namespace, visibility, DecisionScope::unrestricted()) {
            Some((namespace, visibility)) => self.writes.transact_admitted(request, visibility, namespace).await,
            None => self.writes.transact(request).await,
        }.map(Receipt::into_answer)
    }

    pub async fn transact_scoped(
        &self, mut request: OrderedTransaction, labels: ScopeGrant, receipt_namespace: [u8; 32],
    ) -> Result<Receipt> {
        let visibility = match scoped_visibility(request.take_visibility(), &labels) {
            ScopedVisibility::Admitted(value) => value,
            ScopedVisibility::FromScope(scope) => ScopeFilter::scoped(scope.clone()).for_decision(),
        };
        self.writes.transact_scoped(self.kernel_request(request), labels, receipt_namespace, visibility)
            .await.map(Receipt::into_answer)
    }

    pub async fn transact_at_epoch(&self, request: OrderedTransaction, epoch: u64, expiry: Timestamp) -> Result<Receipt> {
        request.require_unrestricted_decision()?;
        self.writes.transact_at_epoch(self.kernel_request(request), epoch, expiry).await.map(Receipt::into_answer)
    }

    pub async fn tx_status(&self, key: &rtdb_domain::retry_identity::RetryIdentity) -> Result<Receipt> {
        self.writes.tx_status(key).await.map(Receipt::into_answer)
    }

    /// `TxStatus` for a receipt that its request anchored at `anchor`, in receipt `namespace`. The place is a part of the
    /// receipt's identity, so another place finds none.
    pub async fn tx_status_at(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: Place,
    ) -> Result<Receipt> {
        self.writes.anchored_receipt(key, namespace, anchor, rtdb_tx_contract::receipt::ReceiptMatch::Key).await.map(Receipt::into_answer)
    }

    /// [`Self::tx_status_at`] at the place that a client's `anchor` names in this database's lineage (SHARD-v1 §7, §11 F8).
    pub async fn tx_status_anchored(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: &rtdb_tx_contract::transaction_api::request::Anchor,
    ) -> Result<Receipt> {
        let place = crate::transaction::place_of(anchor, &self.lineage_keys);
        self.tx_status_at(key, namespace, place).await
    }

    /// The place that a client's `anchor` names in this database's lineage, `Home` where it names none.
    pub fn place_of(&self, anchor: Option<&rtdb_tx_contract::transaction_api::request::Anchor>) -> Place {
        anchor_place(anchor.map(|anchor| crate::transaction::place_of(anchor, &self.lineage_keys)), Place::Home)
    }

    /// Refuses unless this database's log holds the receipt that the request with `fingerprint` got under `key`.
    pub async fn require_recorded(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: [u8; 32], place: Place, fingerprint: [u8; 32],
    ) -> Result<()> {
        self.writes.anchored_receipt(key, Some(namespace), place, rtdb_tx_contract::receipt::ReceiptMatch::WriteFingerprint(fingerprint)).await.map(drop)
    }

    pub async fn tx_status_scoped(&self, key: &rtdb_domain::retry_identity::RetryIdentity, labels: &ScopeGrant, receipt_namespace: [u8; 32]) -> Result<Receipt> {
        self.writes.tx_status_scoped(key, labels, receipt_namespace).await.map(Receipt::into_answer)
    }
}
