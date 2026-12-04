use rtdb_index::snapshot::Snapshot;
use std::sync::Arc;

use rtdb_fold::live::TransactionBuffer;
use rtdb_index::read::Read;
use rtdb_fold::live::StagedWrite;
use rtdb_query::ClaimReads;
use rtdb_types::{Anomaly, Result, Timestamp, TransactionKey, TxId};

use super::{OpenTransaction, SqlResolve};
use rtdb_sql::PreparedDml;
use rtdb_tx::{ScheduledOperation, ScheduledWrite};
use rtdb_tx::source::Operation;
use rtdb_tx::system_time::{DEFAULT_SYSTEM_TIME_LEAD_MICROS, TimeReq, assign, time_refusal};
use rtdb_tx::{SubmitOptions, TxOp};

/// A session transaction's operations resolved, in order, against one read of a database its writer then decides.
/// Each operation reads the read with the writes of the operations before it, as [`Self::read`] does.
/// Its system time stands in for the writer's: `rtdb_tx::transact::session_ops` makes a valid-time bound at it relative.
pub struct WriterBatch {
    base: Read,
    /// Taken while an operation applies, and left empty by one that fails.
    buffer: Option<TransactionBuffer<Snapshot>>,
    options: SubmitOptions,
    resolve: Arc<SqlResolve>,
    reads: Arc<ClaimReads>,
}

impl WriterBatch {
    pub fn open(base: Read, clock: Timestamp, options: SubmitOptions, resolve: Arc<SqlResolve>) -> Result<Self> {
        if options.system_time.is_some() {
            return Err(Anomaly::unsupported("rtdb.multi/system-time", "A database's writer assigns every transaction's system time"));
        }
        let predecessor = base.snapshot().tx_basis();
        let id = super::next_provisional_id(predecessor)?;
        let system_time = assign(Some(DEFAULT_SYSTEM_TIME_LEAD_MICROS), predecessor.map(|key| key.system_time.0), TimeReq::Observed(clock.0))
            .map(Timestamp).map_err(time_refusal)?;
        let buffer = TransactionBuffer::new(base.snapshot().clone(), TransactionKey { tx_id: TxId(id), system_time }, Arc::clone(&resolve.context.memory))?;
        Ok(Self { base, buffer: Some(buffer), options, resolve, reads: Arc::default() })
    }

    /// The read the batch resolves against.
    pub fn base(&self) -> &Read { &self.base }

    pub fn claim_reads(&self) -> &Arc<ClaimReads> { &self.reads }

    /// The read with the batch's writes so far: what its next operation reads.
    pub fn read(&self) -> Result<Read> {
        rtdb_index::read::with_own_writes(&self.base, self.buffer.as_ref().ok_or_else(failed)?)
    }

    /// The system time standing in for the writer's, which its reads take as their clock.
    pub fn system_time(&self) -> Result<Timestamp> {
        self.buffer.as_ref().map(|buffer| buffer.tx_key().system_time).ok_or_else(failed)
    }

    pub async fn apply(&mut self, operation: ScheduledOperation<PreparedDml>) -> Result<()> {
        let operation = operation.into_operation();
        if !matches!(operation, TxOp::Sql { .. } | TxOp::SqlBytes { .. } | TxOp::InsertDocs { .. } | TxOp::PutDocs { .. }
            | TxOp::PutArrowDocs { .. } | TxOp::WriteArrowDocs { .. } | TxOp::PatchDocs { .. } | TxOp::DeleteDocs { .. }
            | TxOp::EraseDocs { .. })
        {
            return Err(Anomaly::unsupported("rtdb.multi/session-operation", "The operation is not served by a database's writer"));
        }
        let buffer = self.buffer.take().ok_or_else(failed)?;
        let mut tx = OpenTransaction::with_buffer(self.base.clone(), buffer, &self.options, &self.resolve.context);
        tx.reads.claim_reads = Some(Arc::clone(&self.reads));
        tx.apply(&Operation::Public(operation)).await?;
        self.buffer = Some(tx.writes.buffer);
        Ok(())
    }

    pub fn stage(self) -> Result<StagedWrite> { self.buffer.ok_or_else(failed)?.stage() }
}

fn failed() -> Anomaly {
    Anomaly::incorrect("rtdb.multi/session-write-failed", "An earlier operation of the transaction failed")
}
