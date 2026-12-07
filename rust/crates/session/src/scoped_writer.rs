use std::sync::Arc;

use rtdb_tx::transaction_api::settlement::Outcome;
use {rtdb_budget::memory::MemoryReservation, rtdb_fold_persisted::scoped_hold::ScopedHoldCommand, rtdb_value::error::Result};
use rtdb_cell::database_handle::transaction::{OrderedTransaction, native_receipt, native_status};
use rtdb_tx::transaction_api::{NativeReceipt, NativeTxStatus, request};
use tokio_util::sync::CancellationToken;

use crate::{ServingScope, serving::WritePort};

pub enum TransactionWriter<'a> {
    Unscoped(WritePort<'a>),
    Scoped { writer: WritePort<'a>, scope: ServingScope },
}

/// A native transaction admitted with the reservation for its decoded body.
pub struct NativeWrite(OrderedTransaction);

impl NativeWrite {
    pub fn from_request(request: request::Transact, memory: Arc<MemoryReservation>) -> Result<Self> {
        OrderedTransaction::from_native(request, memory).map(Self)
    }
}

impl TransactionWriter<'_> {
    pub async fn transact(self, request: NativeWrite, cancellation: &CancellationToken) -> Result<NativeReceipt> {
        let receipt = match self {
            Self::Unscoped(writer) => writer.transact(request.0, cancellation).await,
            Self::Scoped { writer, scope } => writer.transact_scoped(request.0, scope, cancellation).await,
        }?;
        Ok(native_receipt(receipt))
    }

    /// `TxStatus` for `key`, read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home` where it names
    /// none. A scoped receipt lies in its scope's namespace at `Home`, so a scoped status names no anchor.
    pub async fn tx_status(
        self, key: &[u8], anchor: Option<&request::Anchor>, decision_owner: Option<[u8; 32]>, appointment_owner: Option<[u8; 32]>,
        cancellation: &CancellationToken,
    ) -> Result<NativeTxStatus> {
        let receipt = match (self, anchor) {
            (Self::Unscoped(writer), None) => writer.tx_status(key, cancellation).await,
            (Self::Unscoped(writer), Some(anchor)) => writer.tx_status_anchored(key, anchor, cancellation).await,
            (Self::Scoped { writer, scope }, None) => writer.tx_status_scoped(key, &scope, cancellation).await,
            (Self::Scoped { .. }, Some(_)) => Err(rtdb_value::error::Anomaly::incorrect(rtdb_tx::transact::ANCHOR_UNSUPPORTED,
                "A scoped transaction's receipt is not anchored at a place")),
        }?;
        Ok(native_status(receipt, decision_owner, appointment_owner))
    }
}

impl WritePort<'_> {
    /// Orders a scoped hold under the same labels used to read its publication.
    pub async fn order_scoped_hold(
        &self, command: ScopedHoldCommand, scope: &ServingScope, memory: Arc<MemoryReservation>,
        cancellation: &CancellationToken,
    ) -> Result<bool> {
        let request = OrderedTransaction::scoped_hold(command, memory);
        let receipt = self.transact_scoped(request, scope.clone(), cancellation).await?;
        match receipt.outcome {
            Outcome::Then => Ok(true),
            Outcome::Refused { error } => Err(error),
            Outcome::Otherwise { .. } | Outcome::StoreDenied | Outcome::StoreWriterClosed { .. } => Ok(false),
        }
    }
}
