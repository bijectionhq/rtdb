use std::sync::Arc;

use {rtdb_budget::memory::MemoryReservation, rtdb_value::error::Result};
use rtdb_cell::database_handle::transaction::{OrderedTransaction, native_receipt};
use rtdb_tx::transaction_api::{NativeReceipt, request};
use tokio_util::sync::CancellationToken;

use crate::{ServingScope, serving::WritePort};

pub enum TransactionWriter<'a> {
    Unscoped(WritePort<'a>),
    Scoped { writer: WritePort<'a>, scope: ServingScope },
}

/// A native transaction admitted with the reservation for its decoded body.
pub struct NativeWrite(OrderedTransaction);

impl NativeWrite {
    pub fn from_request(request: request::ClientWrite, memory: Arc<MemoryReservation>) -> Result<Self> {
        OrderedTransaction::from_native(request, memory).map(Self)
    }
}

impl TransactionWriter<'_> {
    pub async fn transact(
        self, request: NativeWrite, visibility: rtdb_value::labels::DecisionVisibility, cancellation: &CancellationToken,
    ) -> Result<NativeReceipt> {
        let request = request.0.with_visibility(visibility);
        let receipt = match self {
            Self::Unscoped(writer) => writer.transact(request, cancellation).await,
            Self::Scoped { writer, scope } => writer.transact_scoped(request, scope, cancellation).await,
        }?;
        Ok(native_receipt(receipt))
    }

    /// `TxStatus` for `key`, read at the shard owning the place `anchor` names (SHARD-v1 §7), at `Home` where it names
    /// none. A scoped receipt lies in its scope's namespace at `Home`, so a scoped status names no anchor.
    pub async fn tx_status(
        self, key: &[u8], anchor: Option<&request::Anchor>, cancellation: &CancellationToken,
    ) -> Result<NativeReceipt> {
        let receipt = match (self, anchor) {
            (Self::Unscoped(writer), None) => writer.tx_status(key, cancellation).await,
            (Self::Unscoped(writer), Some(anchor)) => writer.tx_status_anchored(key, anchor, cancellation).await,
            (Self::Scoped { writer, scope }, None) => writer.tx_status_scoped(key, &scope, cancellation).await,
            (Self::Scoped { .. }, Some(_)) => Err(rtdb_value::error::Anomaly::from_code(crate::errors::ANCHOR_UNSUPPORTED,
                "A scoped transaction's receipt is not anchored at a place")),
        }?;
        Ok(native_receipt(receipt))
    }
}
