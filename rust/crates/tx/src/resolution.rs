use std::sync::Arc;

use rtdb_fold_persisted::read::Read;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_keys::claims::ClaimEvidence;
use rtdb_value::{error::Result, timestamp::Timestamp};

use crate::{
    transact::Op,
    transaction_api::submission::SubmitOptions,
    values::TxOp,
};

pub trait Resolver: Send + Sync {
    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]>;
    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions) -> Result<Box<dyn ResolutionBatch>>;
}

#[async_trait::async_trait]
pub trait ResolutionBatch: Send + Sync {
    async fn apply(&mut self, operation: TxOp) -> Result<()>;
    /// The read the batch resolves against.
    fn base(&self) -> &Read;
    fn read(&self) -> Result<Read>;
    fn system_time(&self) -> Result<Timestamp>;
    fn claim_reads(&self) -> &Arc<ClaimReads>;
    /// Finishes a batch with the evidence its statements observed.
    async fn finish(self: Box<Self>) -> Result<ResolvedWrite> {
        let (effects, claim) = self.stage().await?;
        Ok(ResolvedWrite { effects, claim })
    }

    #[doc(hidden)]
    async fn stage(self: Box<Self>) -> Result<(Vec<Op>, ClaimEvidence)>;
}

/// The effects resolved at one capture and the evidence the session seals for ordering.
pub struct ResolvedWrite {
    effects: Vec<Op>,
    claim: ClaimEvidence,
}

impl ResolvedWrite {
    pub fn into_parts(self) -> (Vec<Op>, ClaimEvidence) { (self.effects, self.claim) }
}
