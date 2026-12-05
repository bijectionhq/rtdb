use std::sync::Arc;

use rtdb_fold_persisted::read::Read;
use rtdb_keys::claim_reads::ClaimReads;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_keys::claims::ClaimEvidence, crate::transaction_api::submission::SubmitOptions};

use crate::{transact::Op, values::TxOp};

pub trait WriteResolver: Send + Sync {
    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]>;
    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions) -> Result<Box<dyn WriteBatch>>;
}

#[async_trait::async_trait]
pub trait WriteBatch: Send + Sync {
    async fn apply(&mut self, operation: TxOp) -> Result<()>;
    fn base(&self) -> &Read;
    fn read(&self) -> Result<Read>;
    fn system_time(&self) -> Result<Timestamp>;
    fn claim_reads(&self) -> &Arc<ClaimReads>;
    async fn materialize(self: Box<Self>) -> Result<(Vec<Op>, ClaimEvidence)>;
}
