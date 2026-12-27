use std::sync::Arc;

use {rtdb_budget::memory::MemoryReservation, rtdb_value::error::{Result, WriteEnd}};
use rtdb_database::transaction::{OrderedTransaction, native_receipt};
use rtdb_tx_contract::{receipt::Receipt, transaction_api::{NativeReceipt, request}};
use tokio_util::sync::CancellationToken;

use crate::{ServingScope, serving::WritePort};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

pub enum TransactionWriter<'a> {
    Unscoped { writer: WritePort<'a>, namespace: [u8; 32] },
    Scoped { writer: WritePort<'a>, scope: ServingScope },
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

    /// The request with the provenance of the Permit that admitted its writes. A client tag without that provenance
    /// is refused before ordering.
    pub(crate) fn admitted_by(self, provenance: Option<rtdb_domain::admission::PermitProvenance>) -> Result<Self> {
        let provenance = admission_step::admitted(provenance, self.0.carries_client_tag())
            .map_err(|()| rtdb_trust::principal::unrecorded_write_admission())?;
        Ok(Self(self.0.with_permit_provenance(provenance)?))
    }
}

impl TransactionWriter<'_> {
    /// The writer looks the key up before it decides, so its refusal speaks for the key.
    pub async fn transact(
        self, request: NativeWrite, visibility: rtdb_domain::scope::DecisionScope, cancellation: &CancellationToken,
    ) -> std::result::Result<NativeReceipt, WriteEnd> {
        let request = request.0.with_visibility(visibility);
        let receipt = match self {
            Self::Unscoped { writer, namespace } => writer.transact(request.with_receipt_namespace(namespace), cancellation).await,
            Self::Scoped { writer, scope } => writer.transact_scoped(request, scope, cancellation).await,
        }.map_err(WriteEnd::answered)?;
        Ok(native_receipt(receipt))
    }

    /// `TxStatus` for `key`, read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home` where it names
    /// none. A scoped receipt lies in its scope's namespace at `Home`, so a scoped status names no anchor. Any other answer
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
        match (self, anchor) {
            (Self::Unscoped { writer, namespace }, anchor) => writer.native_tx_status(key, namespace, anchor, cancellation).await,
            (Self::Scoped { writer, scope }, None) => writer.tx_status_scoped(key, &scope, cancellation).await,
            (Self::Scoped { .. }, Some(_)) => Err(rtdb_value::error::Anomaly::from_code(crate::errors::ANCHOR_UNSUPPORTED,
                "A scoped transaction's receipt is not anchored at a place")),
        }
    }

    /// The writer, and the namespace in which it keeps the receipts of this one.
    fn receipt_home(&self) -> (&WritePort<'_>, [u8; 32]) {
        match self {
            Self::Unscoped { writer, namespace } => (writer, *namespace),
            Self::Scoped { writer, scope } => (writer, scope.receipt_namespace),
        }
    }

    /// Refuses unless the log holds the receipt that this very `request` got under `key`.
    pub(crate) async fn require_recorded(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, request: &NativeWrite, cancellation: &CancellationToken,
    ) -> Result<()> {
        let (writer, namespace) = self.receipt_home();
        let place = writer.place_of(request.0.anchor());
        writer.require_recorded(key, namespace, place, request.0.recorded_fingerprint(place)?, cancellation).await
    }
}
