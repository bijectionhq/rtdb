use std::sync::{Arc, Weak};

use rtdb_adapter_feeds::read_capture::DatabaseCapture;
use rtdb_database::read_progress::InflightBasis;
use rtdb_database::resolution::ResolutionBatch;
use rtdb_domain::scope::DecisionScope;
use rtdb_tx_contract::{returned_rows::ReturnedRows, values::TxOp};
use rtdb_value::error::{Anomaly, Result};

use crate::node_runtime::Database;
use crate::query_basis::QueryBasis;
use crate::{QueryCapture, TransactionCapture, capture::HeldTransactionRead};

/// A session's write staged on its placed database, resolving as its statements run.
pub struct PlacedWrite {
    pub(super) attachment: Weak<Database>,
    pub(super) staged: Staged,
    pub(super) held: Arc<HeldTransactionRead<Database>>,
}

pub(super) struct Staged {
    pub(super) batch: Box<dyn ResolutionBatch>,
    /// What the batch's read is judged under while the transaction holds it.
    pub(super) inflight: InflightBasis,
    pub(super) visibility: DecisionScope,
    pub(super) confirmed: bool,
}

impl PlacedWrite {
    pub(crate) fn is_confirmed(&self) -> bool {
        self.staged.confirmed
    }

    pub(crate) fn held_read(&self) -> &Arc<HeldTransactionRead<Database>> { &self.held }

    pub(crate) async fn apply(&mut self, operation: TxOp) -> Result<()> {
        self.staged.batch.apply(operation).await
    }

    pub(crate) async fn apply_returning(&mut self, operation: &TxOp) -> Result<ReturnedRows> {
        let TxOp::Sql { sql, args, binding: Some(binding) } = operation else {
            return Err(Anomaly::from_code(crate::errors::STATEMENT_KIND, "RETURNING requires a SQL mutation"));
        };
        self.staged.batch.apply_returning(sql, binding, args.as_ref()).await
    }

    pub(crate) fn capture(&self, timezone: String, search_path: Vec<String>, floor: Option<&crate::portable::ReadFloor>) -> Result<QueryBasis<QueryCapture<Database>>> {
        let database = self.attachment.upgrade().ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ATTACHMENT, "The database was detached during the transaction"))?;
        let batch = self.staged.batch.as_ref();
        let read = batch.read()?;
        let key = read.snapshot().tx_basis().ok_or_else(|| Anomaly::from_code(
            crate::errors::TRANSACTION_STATE, "The transaction read has no staged transaction key",
        ))?;
        let capture = TransactionCapture {
            attachment: self.attachment.clone(),
            capture: DatabaseCapture::from_read(read, Arc::clone(database.storage().engine_files()))?,
            claim_reads: Arc::clone(batch.claim_reads()),
        };
        Ok(QueryBasis {
            snapshot: rtdb_storage_encoding::position::TimeBasis::default(), current_time: key.system_time.into(),
            capture: Some(QueryCapture::Transaction(Arc::new(capture))),
            resume_token: None, await_floor: floor.and_then(|floor| floor.basis_for(&database.database_id())),
            snapshot_time: None, timezone, search_path,
        })
    }
}
