use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{meta::ShardPlacement, read::Read};
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_value::coord::TimedCut as Cut;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_keys::claims::ClaimEvidence, crate::transaction_api::submission::SubmitOptions};

use crate::{transact::Op, values::TxOp};

/// A session write's read of a database written across shards (SHARD-v1 §4): every shard's part at the read's version,
/// which the write resolves against as one read, each part serving the rows its shard owns by `placement`.
///
/// The write resolves at `cut`, the version the session holds, and its claim covers what it read there; the shard
/// writer deciding it at version `v` checks that claim against every shard read exactly at `v − 1` (§6.2, §6.3 step 3),
/// so it commits only as it would have resolved at `v − 1`.
#[derive(Clone, Debug)]
pub struct ShardBase {
    /// The read's version `v_r`, at the latest system time any part reads at.
    pub cut: Cut,
    pub placement: ShardPlacement,
    /// In shard order, home's first: home's part holds every definition (V6).
    pub parts: Vec<(ShardId, Read)>,
}

impl ShardBase {
    /// Home's part, whose catalog binds the write's statements and whose definitions key its rows.
    pub fn home(&self) -> Option<&Read> {
        self.parts.iter().find(|(shard, _)| *shard == ShardId::HOME).map(|(_, read)| read)
    }
}

pub trait Resolver: Send + Sync {
    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]>;
    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions) -> Result<Box<dyn ResolutionBatch>>;
    /// [`Self::open`] against a read across shards, which the batch reads as one: each operation reads every part with
    /// the writes of the operations before it.
    fn open_across(self: Arc<Self>, base: ShardBase, now: Timestamp, options: SubmitOptions) -> Result<Box<dyn ResolutionBatch>>;
}

#[async_trait::async_trait]
pub trait ResolutionBatch: Send + Sync {
    async fn apply(&mut self, operation: TxOp) -> Result<()>;
    /// The read the batch resolves against: across shards, home's part.
    fn base(&self) -> &Read;
    fn read(&self) -> Result<Read>;
    /// Across shards, every part with the batch's writes so far: what its next operation reads. `None` at one shard,
    /// whose read is [`Self::read`].
    fn shard_reads(&self) -> Result<Option<ShardBase>> { Ok(None) }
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
