use std::sync::Arc;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedBatch;
use rtdb_fold_persisted::{history::ShardPlacement, read::Read};
use rtdb_format::log_record::shard::ShardId;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_keys::claims::ClaimEvidence;
use rtdb_value::{coord::TimedCut as Cut, error::Result, timestamp::Timestamp};
use rtdb_value::{error::Anomaly, id::TableRef, labels::DecisionVisibility};
use serde::Serialize;
use sha2::{Digest, Sha256};

use rtdb_columnar::documents::{ArrowDocuments, Documents};

use crate::{
    ArrowDocumentWrite,
    transact::{CatalogEffect, RowEffect},
    transaction_api::submission::{SubmitOptions, UserMetadata},
    values::{SqlArguments, TxOp},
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
    /// Every owner's pin at `cut`, held while the write's read lives (SHARD-v2 ix-cut), so a SQL scan of a placed table inside the
    /// write reads each owner under the pin its basis took; `None` where the cut could not be pinned.
    pub pins: Option<rtdb_fold_persisted::read::CapturePins>,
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

    /// SHA-256 of the intent's canonical value, under the `rtdb.write-intent.v2` domain tag, so every re-resolution
    /// of the same intent, and every resend of the same request, has the same fingerprint.
    ///
    /// The canonical value is the request as values, not as any transport layout: each operation is its verb, its
    /// table, its valid-time bounds and its documents, ids or SQL text and argument rows, and row and Arrow documents
    /// with the same cells are one value.
    /// Version 2 replaced the source-log envelope that version 1 hashed, so a retry digest taken before that cutover
    /// does not match one taken after it.
    pub fn fingerprint(&self, memory: &Arc<MemoryBudget>) -> Result<[u8; 32]> {
        let mut digest = IntentDigest(Sha256::new());
        digest.0.update(WRITE_INTENT_DOMAIN);
        let SubmitOptions { default_tz, system_time, user, user_metadata } = &self.options;
        digest.put(&(default_tz, system_time, user))?;
        digest.put(&user_metadata.as_ref().map(UserMetadata::value))?;
        digest.put(&self.operations.len())?;
        for operation in &self.operations { digest.operation(operation, memory)?; }
        Ok(digest.0.finalize().into())
    }
}

const WRITE_INTENT_DOMAIN: &[u8] = b"rtdb.write-intent.v2\0";

/// The fingerprint's hash, fed the canonical value one bincode-encoded field at a time.
struct IntentDigest(Sha256);

impl std::io::Write for IntentDigest {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

impl IntentDigest {
    fn put<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<()> {
        bincode::serialize_into(&mut *self, value)
            .map_err(|error| Anomaly::from_code(crate::errors::WRITE_INTENT_DIGEST, error.to_string()))
    }

    fn operation(&mut self, operation: &TxOp, memory: &Arc<MemoryBudget>) -> Result<()> {
        match operation {
            TxOp::Sql { sql, args } => {
                self.put(&(IntentVerb::Sql, sql))?;
                match args {
                    None => self.put(&false),
                    Some(args) => {
                        self.put(&(true, args.types(), args.row_count()))?;
                        for row in args.rows() { self.put(&*row?)?; }
                        Ok(())
                    }
                }
            }
            TxOp::PutDocs { table, documents, valid_from, valid_to } =>
                self.rows(IntentVerb::Put, table, *valid_from, *valid_to, documents),
            TxOp::InsertDocs { table, documents, valid_from, valid_to } =>
                self.rows(IntentVerb::Insert, table, *valid_from, *valid_to, documents),
            TxOp::PatchDocs { table, documents, valid_from, valid_to } =>
                self.rows(IntentVerb::Patch, table, *valid_from, *valid_to, documents),
            TxOp::PutArrowDocs { table, documents } =>
                self.arrow(IntentVerb::Put, table, None, None, documents, memory),
            TxOp::WriteArrowDocs { table, documents, write, valid_from, valid_to } => {
                let verb = match write {
                    ArrowDocumentWrite::Put => IntentVerb::Put,
                    ArrowDocumentWrite::Insert => IntentVerb::Insert,
                    ArrowDocumentWrite::Patch => IntentVerb::Patch,
                };
                self.arrow(verb, table, *valid_from, *valid_to, documents, memory)
            }
            TxOp::DeleteDocs { table, ids, valid_from, valid_to } =>
                self.put(&(IntentVerb::Delete, table, valid_from, valid_to, ids.ids())),
            TxOp::EraseDocs { table, ids } => self.put(&(IntentVerb::Erase, table, ids.ids())),
        }
    }

    fn rows(
        &mut self, verb: IntentVerb, table: &TableRef, valid_from: Option<Timestamp>, valid_to: Option<Timestamp>,
        documents: &Documents,
    ) -> Result<()> {
        self.put(&(verb, table, valid_from, valid_to, documents.rows().len()))?;
        documents.rows().iter().try_for_each(|document| self.put(document))
    }

    fn arrow(
        &mut self, verb: IntentVerb, table: &TableRef, valid_from: Option<Timestamp>, valid_to: Option<Timestamp>,
        documents: &ArrowDocuments, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        if let Some(rows) = documents.submitted_rows() { return self.rows(verb, table, valid_from, valid_to, rows); }
        self.put(&(verb, table, valid_from, valid_to, documents.row_count()))?;
        // One row is read at a time, so the digest holds no more than one decoded document.
        (0..documents.row_count()).try_for_each(|row| self.put(&documents.document_at(row, memory)?.rows()[0]))
    }
}

/// The tag of an operation in the canonical value: row and Arrow documents of one verb share it.
#[derive(Clone, Copy, Serialize)]
enum IntentVerb { Sql, Put, Insert, Patch, Delete, Erase }

pub trait Resolver: Send + Sync {
    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions, visibility: DecisionVisibility) -> Result<Box<dyn ResolutionBatch>>;
    /// [`Self::open`] against a read across shards, which the batch reads as one: each operation reads every part with
    /// the writes of the operations before it.
    fn open_across(self: Arc<Self>, base: ShardBase, now: Timestamp, options: SubmitOptions, visibility: DecisionVisibility) -> Result<Box<dyn ResolutionBatch>>;
}

/// Funded batches from the same statement execution that staged a mutation.
pub struct ReturnedRows {
    batches: Vec<FundedBatch>,
    reservation: Arc<MemoryReservation>,
}

impl ReturnedRows {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { batches: Vec::new(), reservation: memory.reserve(0)? })
    }

    pub fn push(&mut self, batch: FundedBatch) -> Result<()> {
        let reservation = Arc::get_mut(&mut self.reservation).expect("the response owns its reservation");
        reservation.grow_to(reservation.bytes().saturating_add(2 * size_of::<FundedBatch>()))?;
        self.batches.push(batch);
        Ok(())
    }

    pub fn batches(&self) -> &[FundedBatch] { &self.batches }
}

#[async_trait::async_trait]
pub trait ResolutionBatch: Send + Sync {
    async fn apply(&mut self, operation: TxOp) -> Result<()>;
    async fn apply_returning(&mut self, sql: &str, arguments: Option<&SqlArguments>) -> Result<ReturnedRows>;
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
    fn write_intent_fingerprint_is_the_documents_value_not_their_layout() {
        use rtdb_value::{ordered::StructFields, value::Value};

        let memory = MemoryBudget::new(1 << 20);
        let table = TableRef::new("public", "docs");
        let rows = Documents::new(vec![StructFields::from([
            ("_id".to_owned(), Value::I64(1)), ("v".to_owned(), Value::Utf8("x".into())),
        ])], &memory).unwrap();
        let arrow = ArrowDocuments::from_submitted_rows(&rows, &memory).expect("rows with ids shape as Arrow documents");
        let intent = |operation| WriteIntent::new(vec![operation], SubmitOptions::default()).fingerprint(&memory).unwrap();
        let put = intent(TxOp::PutDocs { table: table.clone(), documents: rows.clone(), valid_from: None, valid_to: None });

        assert_eq!(put, intent(TxOp::PutArrowDocs { table: table.clone(), documents: arrow }));
        assert_ne!(put, intent(TxOp::InsertDocs { table: table.clone(), documents: rows.clone(), valid_from: None, valid_to: None }));
        assert_ne!(put, intent(TxOp::PutDocs { table, documents: rows, valid_from: Some(Timestamp(1)), valid_to: None }));
    }

    #[test]
    fn resolved_write_keeps_catalog_and_row_effects_typed_apart() {
        use rtdb_keys::claims::ClaimBinding;
        use rtdb_value::claim::ClaimFootprint;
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
            footprint: ClaimFootprint::default(),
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
