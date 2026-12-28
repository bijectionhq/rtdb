use std::future::Future;

use rtdb_tx_contract::{returned_rows::ReturnedRows, values::TxOp};
use rtdb_value::error::Result;

use crate::{QueryCapture, capture::HeldTransactionRead, node_runtime::Database, query_basis::QueryBasis, session_write::{FirstAttempt, PlacedWrite, ClaimedWrite}, txn::basis::{record_returning, settled}};

/// The staged write of a session and whether the client has read from it.
pub struct OpenWrite {
    staged: PlacedWrite,
    read: bool,
}

impl OpenWrite {
    pub fn new(staged: PlacedWrite) -> Self { Self { staged, read: false } }

    /// The read the transaction keeps between its statements.
    pub(crate) fn held_read(&self) -> &std::sync::Arc<HeldTransactionRead<Database>> { self.staged.held_read() }

    /// Whether this write opened against a quorum-confirmed linearizable read.
    pub fn is_confirmed(&self) -> bool { self.staged.is_confirmed() }

    /// Whether the transaction commits at the basis it has.
    pub(crate) fn is_settled(&self) -> bool { settled(self.staged.is_confirmed(), self.read) }

    /// The transaction's first resolution carries whether its client has already read from it.
    pub async fn resolve_first<Resolve>(self, resolve: impl FnOnce(PlacedWrite) -> Resolve) -> Result<FirstAttempt>
    where
        Resolve: Future<Output = Result<ClaimedWrite>>,
    {
        let resolved = resolve(self.staged).await?;
        Ok(if self.read { FirstAttempt::Read(resolved) } else { FirstAttempt::Unread(resolved) })
    }

    pub async fn apply(&mut self, operation: TxOp) -> Result<()> {
        self.staged.apply(operation).await
    }

    pub async fn apply_returning(&mut self, operation: &TxOp) -> Result<ReturnedRows> {
        let answer = self.staged.apply_returning(operation).await;
        record_returning(&mut self.read, answer)
    }

    /// What a read inside the transaction reads; the transaction's first resolution then knows its client read from it.
    pub fn read_basis(&mut self, timezone: String, search_path: Vec<String>, floor: Option<&crate::portable::ReadFloor>) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.read = true;
        self.staged.capture(timezone, search_path, floor)
    }

    pub fn prepare_basis(&self, timezone: String, search_path: Vec<String>, floor: Option<&crate::portable::ReadFloor>) -> Result<QueryBasis<QueryCapture<Database>>> {
        self.staged.capture(timezone, search_path, floor)
    }
}
