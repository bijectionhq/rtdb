use std::sync::Arc;

use async_trait::async_trait;
use rtdb_types::transaction_api::settlement::Outcome;
use rtdb_types::{MemoryReservation, Result, Timestamp, scoped_hold::ScopedHoldCommand};
use rtdb_cell::transaction::OrderedReceipt;
use rtdb_cell::transaction::{OrderedTransaction, native_receipt, native_status};
use rtdb_types::transaction_api::{NativeReceipt, NativeTxStatus, request};
use tokio_util::sync::CancellationToken;

use crate::{ChangePage, Changes, QueryView, ServingScope, Writer, cut::QuerySource};

pub enum TransactionWriter<'a> {
    Unscoped(&'a dyn Writer),
    Scoped { visibility: &'a dyn RowVisibility, scope: ServingScope },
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
            Self::Scoped { visibility, scope } => visibility.transact_scoped(request.0, scope, cancellation).await,
        }?;
        Ok(native_receipt(receipt))
    }

    pub async fn tx_status(
        self, key: &[u8], decision_owner: Option<[u8; 32]>, appointment_owner: Option<[u8; 32]>,
        cancellation: &CancellationToken,
    ) -> Result<NativeTxStatus> {
        let receipt = match self {
            Self::Unscoped(writer) => writer.tx_status(key, cancellation).await,
            Self::Scoped { visibility, scope } => visibility.tx_status_scoped(key, &scope, cancellation).await,
        }?;
        Ok(native_status(receipt, decision_owner, appointment_owner))
    }
}

/// Reads and writes under a caller's row-visibility labels.
#[async_trait]
pub trait RowVisibility: Send + Sync {
    async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView>;

    async fn transact_scoped(&self, request: OrderedTransaction, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<OrderedReceipt>;

    async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<OrderedReceipt>;

    async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage>;
}


impl dyn RowVisibility + '_ {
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
