use std::sync::Arc;

use {rtdb_budget::memory::MemoryReservation, rtdb_value::error::{Result, WriteEnd}};
use rtdb_database::transaction::{OrderedTransaction, native_receipt};
use rtdb_tx_contract::{receipt::Receipt, transaction_api::{NativeReceipt, request}};
use tokio_util::sync::CancellationToken;

use crate::serving::WritePort;

pub struct TransactionWriter<'a> {
    pub(crate) writer: WritePort<'a>,
    pub(crate) namespace: [u8; 32],
}

/// A native transaction admitted with the reservation for its decoded body.
pub struct NativeWrite(OrderedTransaction);

impl NativeWrite {
    pub fn from_request(request: request::ClientWrite, memory: Arc<MemoryReservation>) -> Result<Self> {
        OrderedTransaction::from_native(request, memory).map(Self)
    }

    pub(crate) fn uses_erasure(&self) -> bool { self.0.uses_erasure() }

    pub(crate) fn reads_rows(&self) -> bool { self.0.reads_rows() }

    pub(crate) fn uses_other_writes(&self) -> bool { self.0.uses_other_writes() }

}

impl TransactionWriter<'_> {
    /// The writer looks the key up before it decides, so its refusal speaks for the key.
    pub async fn transact(
        self, request: NativeWrite, visibility: rtdb_domain::scope::DecisionScope, cancellation: &CancellationToken,
    ) -> std::result::Result<NativeReceipt, WriteEnd> {
        let request = request.0.with_visibility(visibility);
        let receipt = self.writer.transact(request.with_receipt_namespace(self.namespace), cancellation)
            .await.map_err(WriteEnd::answered)?;
        Ok(native_receipt(receipt))
    }

    /// `TxStatus` for `key`, read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home` where it names
    /// none. Any other answer
    /// leaves the key open: the first send can still be on its way, or wait at the writer.
    pub async fn tx_status(
        self, key: &rtdb_domain::retry_identity::RetryIdentity, anchor: Option<&request::Anchor>, cancellation: &CancellationToken,
    ) -> std::result::Result<NativeReceipt, WriteEnd> {
        self.receipt(key, anchor, cancellation).await.map(native_receipt).map_err(WriteEnd::behind)
    }

    /// [`Self::tx_status`] before it takes its native form.
    pub(crate) async fn receipt(
        self, key: &rtdb_domain::retry_identity::RetryIdentity, anchor: Option<&request::Anchor>, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.writer.native_tx_status(key, self.namespace, anchor, cancellation).await
    }

    /// Refuses unless the log holds the receipt that this very `request` got under `key`.
    pub(crate) async fn require_recorded(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, request: &NativeWrite, cancellation: &CancellationToken,
    ) -> Result<()> {
        let (writer, namespace) = (&self.writer, self.namespace);
        let place = writer.place_of(request.0.anchor());
        writer.require_recorded(key, namespace, place, request.0.recorded_fingerprint(place)?, cancellation).await
    }
}
