use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{history::ShardPlacement, read::Read};
use rtdb_format::log_record::shard::ShardId;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_keys::claims::ClaimEvidence;
use rtdb_value::{coord::TimedCut as Cut, error::Result, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use crate::{
    transact::{CatalogEffect, RowEffect},
    transaction_api::submission::SubmitOptions,
    values::TxOp,
};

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

/// A buffered client write request as submitted: the canonical value fingerprinted
/// before resolution and re-resolved on conflict.
#[derive(Clone, Debug)]
pub struct WriteIntent {
    pub operations: Vec<TxOp>,
    pub options: SubmitOptions,
}

impl WriteIntent {
    pub fn new(operations: Vec<TxOp>, options: SubmitOptions) -> Self {
        Self { operations, options }
    }

    /// SHA-256 digest of the canonical submitted request, domain-tagged by kind, so every
    /// re-resolution of the same intent produces the same fingerprint.
    pub fn fingerprint(&self, memory: &Arc<MemoryBudget>) -> Result<[u8; 32]> {
        let encoded = crate::source::SourceTransaction::new(
            self.operations.clone(),
            self.options.clone(),
            memory,
        )?
        .encode()?;
        let mut hash = Sha256::new();
        hash.update(b"rtdb.write-intent.v1");
        hash.update(encoded.as_slice());
        Ok(hash.finalize().into())
    }
}

pub trait Resolver: Send + Sync {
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
    /// Finishes a batch with the resolved effects and the evidence its statements observed.
    async fn finish(self: Box<Self>) -> Result<ResolvedWrite>;
}

/// The typed catalog and row effects resolved at one capture and the evidence the session seals for ordering.
pub struct ResolvedWrite {
    catalog_effects: Vec<CatalogEffect>,
    row_effects: Vec<RowEffect>,
    claim: ClaimEvidence,
}

impl ResolvedWrite {
    pub fn new(
        catalog_effects: Vec<CatalogEffect>,
        row_effects: Vec<RowEffect>,
        claim: ClaimEvidence,
    ) -> Self {
        Self { catalog_effects, row_effects, claim }
    }

    pub fn catalog_effects(&self) -> &[CatalogEffect] { &self.catalog_effects }
    pub fn row_effects(&self) -> &[RowEffect] { &self.row_effects }
    pub fn claim(&self) -> &ClaimEvidence { &self.claim }

    pub fn into_parts(self) -> (Vec<CatalogEffect>, Vec<RowEffect>, ClaimEvidence) {
        (self.catalog_effects, self.row_effects, self.claim)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_intent_fingerprint_is_deterministic_and_sensitive_to_operations_and_options() {
        let memory = MemoryBudget::new(1 << 20);
        let first = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (1)".into(), None)],
            SubmitOptions::default(),
        );
        let same = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (1)".into(), None)],
            SubmitOptions::default(),
        );
        let other_op = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (2)".into(), None)],
            SubmitOptions::default(),
        );
        let other_tz = WriteIntent::new(
            vec![TxOp::sql("INSERT INTO docs (_id) VALUES (1)".into(), None)],
            SubmitOptions { default_tz: "America/New_York".into(), ..SubmitOptions::default() },
        );

        let digest = first.fingerprint(&memory).unwrap();
        assert_eq!(digest, same.fingerprint(&memory).unwrap());
        assert_ne!(digest, other_op.fingerprint(&memory).unwrap());
        assert_ne!(digest, other_tz.fingerprint(&memory).unwrap());
    }

    #[test]
    fn resolved_write_keeps_catalog_and_row_effects_typed_apart() {
        use rtdb_keys::claims::{ClaimBinding, ClaimFootprint};
        use rtdb_value::{coord::Cut, id::{EntityId, TableRef}};

        let table = TableRef::new("public", "docs");
        let catalog = vec![CatalogEffect::Declare {
            table: table.clone(),
            change: crate::transact::Declaration::Erasable,
        }];
        let rows = vec![RowEffect::Erase {
            table,
            ids: vec![EntityId::Integer(1)],
            permit_digest: None,
        }];
        let claim = ClaimEvidence {
            basis: Cut::new([1; 16], 1),
            footprint: ClaimFootprint::WholeDatabase,
            binding: ClaimBinding::Unbound,
        };
        let resolved = ResolvedWrite::new(catalog, rows, claim);
        assert_eq!(resolved.catalog_effects().len(), 1);
        assert_eq!(resolved.row_effects().len(), 1);
        let (catalog_out, row_out, _) = resolved.into_parts();
        assert!(matches!(catalog_out.as_slice(), [CatalogEffect::Declare { .. }]));
        assert!(matches!(row_out.as_slice(), [RowEffect::Erase { .. }]));
    }
}
