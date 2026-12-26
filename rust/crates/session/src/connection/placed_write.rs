//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_database::{read_capture::DatabaseCapture, read_progress::InflightBasis};
use rtdb_query::HeldJudgement;
use rtdb_database::transaction::ResolvedEffects;
use rtdb_tx::resolution::{ResolutionBatch, ReturnedRows, WriteIntent, intent_fingerprint};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::transaction_result::TransactionResult;
use rtdb_tx::values::TxOp;
use rtdb_value::{error::{Anomaly, Result, WriteEnd}, labels::DecisionVisibility, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use crate::connection::{ClaimedWrite, FirstAttempt, OpenWrite, ResolveAttempt, SubmitClocks, complete_write, failed_unsent};
use crate::txn::Submitting;
use crate::session::QueryBasis;
use crate::node_runtime::Database;
use crate::serving::Attachment;
use crate::{QueryCapture, TransactionCapture, capture::HeldTransactionRead, txn::basis::{JudgedAt, settled}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod found_step;

pub(crate) use found_step::WriteReadMode;
use found_step::{Came, Start, first_mode, resolution_basis, staged_failure, take_mode};

/// Whether resolving `operation` may draw a value, such as a random number. No is certain.
pub(crate) fn may_draw(operation: &TxOp) -> bool {
    matches!(operation, TxOp::Sql { sql, .. } if rtdb_lang::FunctionCatalog::shared_builtins().may_draw(sql))
}

/// A session's write staged on its placed database, resolving as its statements run.
pub struct PlacedWrite {
    attachment: Weak<Database>,
    staged: Staged,
    held: Arc<HeldTransactionRead<Database>>,
}

struct Staged {
    batch: Box<dyn ResolutionBatch>,
    /// What the batch's read is judged under while the transaction holds it.
    inflight: InflightBasis,
    visibility: DecisionVisibility,
    confirmed: bool,
}

pub async fn open_placed_write(
    database: &Arc<Database>, options: SubmitOptions, visibility: DecisionVisibility,
    now: Timestamp, mode: WriteReadMode, monotonic: Arc<dyn bijection_effects::Monotonic>, cancellation: &CancellationToken,
) -> Result<OpenWrite> {
    let judgement = HeldJudgement::new(monotonic);
    let driver = database.serving();
    let options = SubmitOptions { user_metadata: None, ..options };
    let staged = match mode {
        WriteReadMode::Optimistic => open_batch_optimistic(database.as_ref(), driver, options, visibility, now, cancellation).await?,
        WriteReadMode::Linearizable => open_batch(database.as_ref(), driver, options, visibility, now, cancellation).await?,
    };
    let held = Arc::new(HeldTransactionRead::new(Arc::downgrade(database), staged.inflight.clone(), judgement));
    Ok(OpenWrite::new(PlacedWrite { attachment: Arc::downgrade(database), staged, held }))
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
            snapshot: rtdb_value::position::TimeBasis::default(), current_time: key.system_time.into(),
            capture: Some(QueryCapture::Transaction(Arc::new(capture))),
            resume_token: None, await_floor: floor.and_then(|floor| floor.basis_for(&database.database_id())),
            snapshot_time: None, timezone, search_path,
        })
    }
}

/// Resolves `operations` against a linearizable read of `database`, or takes `open`'s resolution of them, and has its
/// writer decide them under `submitting`'s one key, again at a fresh read while the database changed in between and its
/// client read nothing inside the transaction.
/// Every send carries the transaction's key, scoped to the principal's receipt `namespace`, and is
/// fingerprinted by the operations its client sent, so a client resending them under the same key is answered the outcome the writer decided rather than applying them
/// twice, and different operations under that key are refused.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_arguments)]
pub async fn submit_placed_write(
    database: &Arc<Database>, operations: Vec<TxOp>, options: SubmitOptions, open: Option<OpenWrite>,
    visibility: DecisionVisibility, admitted: Option<rtdb_domain::admission::PermitProvenance>, namespace: [u8; 32], mut submitting: Submitting,
    clocks: SubmitClocks<'_>, now: impl Fn() -> Timestamp + Send + Sync, cancellation: &CancellationToken,
) -> std::result::Result<TransactionResult, WriteEnd> {
    let driver = database.serving();
    let writer = driver.write();
    let intent = WriteIntent::new(operations, fingerprinted(options));
    let memory = &database.memory;
    let fingerprint = intent.fingerprint(memory).map_err(|error| submitting.key().unasked(error))?;
    let (first, start) = match open {
        Some(open) => {
            let settled = open.is_settled();
            let resolved = open.resolve_first(|staged| async move {
                if !staged.attachment.upgrade().is_some_and(|attachment| Arc::ptr_eq(&attachment, database)) {
                    return Err(Anomaly::from_code(crate::errors::TRANSACTION_ATTACHMENT, "The database was attached again during the transaction"));
                }
                finish(database.as_ref(), staged.staged, cancellation).await
            }).await;
            match admit_first_attempt(resolved, settled, cancellation) {
                Ok(first) => (first, Start::Staged),
                Err(error) => return Err(failed_unsent(&writer, submitting.key(), &namespace, error, cancellation).await),
            }
        }
        None => (FirstAttempt::None, Start::New { draws: intent.operations.iter().any(may_draw) }),
    };
    let mut fresh = FreshRead { database, driver, intent: &intent, visibility, now: &now, cancellation, next: first_mode(start) };
    complete_write(&writer, &mut submitting, &namespace, fingerprint, admitted.as_ref(), first, &mut fresh, clocks, database.interactive_conflicts(), memory, cancellation).await
}

/// The options that a commit is fingerprinted with.
fn fingerprinted(options: SubmitOptions) -> SubmitOptions { SubmitOptions { user_metadata: None, ..options } }

/// The receipt that `database`'s own log holds for this very commit under `key`. It decides nothing.
pub(crate) async fn recorded_commit(
    database: &Arc<Database>, operations: &[TxOp], options: &SubmitOptions, key: &rtdb_value::retry_identity::RetryIdentity,
    namespace: [u8; 32], cancellation: &CancellationToken,
) -> Result<rtdb_tx::transact::Receipt> {
    let fingerprint = intent_fingerprint(operations, &fingerprinted(options.clone()), &database.memory)?;
    let writer = database.serving().write();
    writer.require_recorded(key, namespace, rtdb_value::id::Place::Home, fingerprint, cancellation).await?;
    let receipt = writer.tx_status_at(key, namespace, rtdb_value::id::Place::Home, cancellation).await?;
    crate::key_births::own_receipt(receipt, database.database_id())
}

fn admit_first_attempt(
    resolved: Result<FirstAttempt>, settled: bool, cancellation: &CancellationToken,
) -> Result<FirstAttempt> {
    let came = match &resolved {
        Ok(FirstAttempt::Unread(resolved) | FirstAttempt::Read(resolved)) => Came::Resolved { empty: resolved.ops.is_empty() },
        Ok(FirstAttempt::None) => return resolved,
        Err(error) => staged_failure(
            cancellation.is_cancelled(), error.code == crate::errors::TRANSACTION_ATTACHMENT,
            error.code == rtdb_database::errors::REQUEST_CANCELLED,
        ),
    };
    match resolution_basis(settled, came) {
        JudgedAt::Kept => resolved,
        JudgedAt::Fresh => Ok(FirstAttempt::None),
    }
}

async fn resolve_with_fallback<FO, FL>(
    next: &mut WriteReadMode,
    cancellation: &CancellationToken,
    optimistic: impl FnOnce() -> FO,
    linearizable: impl FnOnce() -> FL,
) -> Result<ClaimedWrite>
where
    FO: std::future::Future<Output = Result<(bool, Result<ClaimedWrite>)>>,
    FL: std::future::Future<Output = Result<ClaimedWrite>>,
{
    if let WriteReadMode::Optimistic = take_mode(next) {
        let (confirmed, outcome) = optimistic().await?;
        let came = match &outcome {
            Ok(claimed) => Came::Resolved { empty: claimed.ops.is_empty() },
            Err(_) => Came::Failed { stopped: cancellation.is_cancelled() },
        };
        if resolution_basis(settled(confirmed, false), came) == JudgedAt::Kept { return outcome; }
    }
    linearizable().await
}

struct FreshRead<'a, F> {
    database: &'a Arc<Database>,
    driver: &'a Attachment,
    intent: &'a WriteIntent,
    visibility: DecisionVisibility,
    now: &'a F,
    cancellation: &'a CancellationToken,
    next: WriteReadMode,
}

#[async_trait]
impl<F: Fn() -> Timestamp + Send + Sync> ResolveAttempt for FreshRead<'_, F> {
    async fn resolve(&mut self) -> Result<ClaimedWrite> {
        let database = self.database.as_ref();
        let driver = self.driver;
        let intent = self.intent;
        let visibility = &self.visibility;
        let now = self.now;
        let cancellation = self.cancellation;
        resolve_with_fallback(
            &mut self.next,
            cancellation,
            || async {
                let staged = open_batch_optimistic(
                    database, driver, intent.options.clone(), visibility.clone(), (now)(), cancellation,
                ).await?;
                let confirmed = staged.confirmed;
                let outcome = apply_and_finish(database, staged, &intent.operations, cancellation).await;
                Ok((confirmed, outcome))
            },
            || async {
                let staged = open_batch(
                    database, driver, intent.options.clone(), visibility.clone(), (now)(), cancellation,
                ).await?;
                apply_and_finish(database, staged, &intent.operations, cancellation).await
            },
        ).await
    }
}

async fn apply_and_finish(
    database: &Database, mut staged: Staged, operations: &[TxOp], cancellation: &CancellationToken,
) -> Result<ClaimedWrite> {
    for operation in operations {
        staged.batch.apply(operation.clone()).await?;
    }
    finish(database, staged, cancellation).await
}

/// Opens the write's batch at a linearizable read.
async fn open_batch(
    database: &Database, driver: &Attachment, options: SubmitOptions, visibility: DecisionVisibility, now: Timestamp, cancellation: &CancellationToken,
) -> Result<Staged> {
    let read = driver.query().write_read(cancellation).await?;
    let inflight = InflightBasis::of(&read);
    let batch = database.open_batch(read, now, options, visibility.clone())?;
    Ok(Staged { batch, inflight, visibility, confirmed: true })
}

/// Opens the write's batch optimistically at the local seated writer's committed head,
/// falling back to a linearizable read whenever no live local head is available.
async fn open_batch_optimistic(
    database: &Database, driver: &Attachment, options: SubmitOptions, visibility: DecisionVisibility, now: Timestamp, cancellation: &CancellationToken,
) -> Result<Staged> {
    let (resolved_read, confirmed) = driver.query().write_read_optimistic(cancellation).await?.into_read();
    let inflight = InflightBasis::of(&resolved_read);
    let batch = database.open_batch(resolved_read, now, options, visibility.clone())?;
    Ok(Staged { batch, inflight, visibility, confirmed })
}

/// Resolves the writes and seals their footprint at the cut they read.
async fn finish(database: &Database, staged: Staged, cancellation: &CancellationToken) -> Result<ClaimedWrite> {
    let Staged { batch, visibility, .. } = staged;
    let (catalog_effects, row_effects, evidence) = database.finish_batch(batch).await?.into_parts();
    let ops = ResolvedEffects::from((catalog_effects, row_effects));
    let authority = database.serving().placed().read_tokens();
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled"))??;
    Ok(ClaimedWrite { ops, claim, visibility })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use rtdb_keys::claims::Claim;
    use rtdb_tx::transact::RowEffect;
    use rtdb_value::id::{EntityId, TableRef};
    use super::*;

    fn empty_write() -> ClaimedWrite {
        ClaimedWrite {
            ops: ResolvedEffects::from((Vec::new(), Vec::new())),
            claim: Claim::from_bytes(vec![1]),
            visibility: DecisionVisibility::unrestricted(),
        }
    }

    fn non_empty_write() -> ClaimedWrite {
        ClaimedWrite {
            ops: ResolvedEffects::from((Vec::new(), vec![RowEffect::Erase {
                table: TableRef::new("public", "docs"),
                ids: vec![EntityId::Integer(1)],
                permit_digest: None,
            }])),
            claim: Claim::from_bytes(vec![1]),
            visibility: DecisionVisibility::unrestricted(),
        }
    }

    fn fenced_error() -> Anomaly {
        Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, "This node no longer holds the database")
    }

    #[tokio::test]
    async fn non_empty_optimistic_write_skips_prewrite_linearizable_read() {
        let mut next = first_mode(Start::New { draws: false });
        let optimistic_calls = AtomicUsize::new(0);
        let linearizable_calls = AtomicUsize::new(0);
        let token = CancellationToken::new();

        let claimed = resolve_with_fallback(
            &mut next,
            &token,
            || async {
                optimistic_calls.fetch_add(1, Ordering::SeqCst);
                Ok((false, Ok(non_empty_write())))
            },
            || async {
                linearizable_calls.fetch_add(1, Ordering::SeqCst);
                Ok(non_empty_write())
            },
        ).await.unwrap();

        assert!(!claimed.ops.is_empty());
        assert_eq!(optimistic_calls.load(Ordering::SeqCst), 1);
        assert_eq!(linearizable_calls.load(Ordering::SeqCst), 0);
        assert_eq!(next, WriteReadMode::Linearizable);
    }

    #[tokio::test]
    async fn empty_effect_dml_on_fenced_writer_confirms_linearizability_and_refuses_stale_noop() {
        let mut next = first_mode(Start::New { draws: false });
        let linearizable_calls = AtomicUsize::new(0);
        let token = CancellationToken::new();

        let error = resolve_with_fallback(
            &mut next,
            &token,
            || async { Ok((false, Ok(empty_write()))) },
            || async {
                linearizable_calls.fetch_add(1, Ordering::SeqCst);
                Err(fenced_error())
            },
        ).await.err().expect("empty optimistic write on a fenced writer must not succeed");

        assert_eq!(error.code, rtdb_database::errors::DATABASE_NOT_HELD);
        assert_eq!(linearizable_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn resolution_error_on_fenced_writer_confirms_linearizability_instead_of_returning_stale_error() {
        let mut next = first_mode(Start::New { draws: false });
        let linearizable_calls = AtomicUsize::new(0);
        let token = CancellationToken::new();
        let stale_user_error = Anomaly::from_code(crate::errors::STATEMENT_KIND, "stale assertion failure");

        let error = resolve_with_fallback(
            &mut next,
            &token,
            || async { Ok((false, Err(stale_user_error))) },
            || async {
                linearizable_calls.fetch_add(1, Ordering::SeqCst);
                Err(fenced_error())
            },
        ).await.err().expect("fenced writer must return fencing error rather than stale user error");

        assert_eq!(error.code, rtdb_database::errors::DATABASE_NOT_HELD);
        assert_eq!(linearizable_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn occ_retry_resolves_at_linearizable_read_without_repeating_optimistic_path() {
        let mut next = first_mode(Start::Staged);
        let optimistic_calls = AtomicUsize::new(0);
        let linearizable_calls = AtomicUsize::new(0);
        let token = CancellationToken::new();

        let claimed = resolve_with_fallback(
            &mut next,
            &token,
            || async {
                optimistic_calls.fetch_add(1, Ordering::SeqCst);
                Ok((false, Ok(non_empty_write())))
            },
            || async {
                linearizable_calls.fetch_add(1, Ordering::SeqCst);
                Ok(non_empty_write())
            },
        ).await.unwrap();

        assert!(!claimed.ops.is_empty());
        assert_eq!(optimistic_calls.load(Ordering::SeqCst), 0);
        assert_eq!(linearizable_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_draw_or_any_previous_attempt_requires_a_quorum_read() {
        for start in [Start::Staged, Start::New { draws: true }] {
            let mut next = first_mode(start);
            assert_eq!(take_mode(&mut next), WriteReadMode::Linearizable);
            assert_eq!(take_mode(&mut next), WriteReadMode::Linearizable);
        }
        let mut next = first_mode(Start::New { draws: false });
        let token = CancellationToken::new();
        let error = resolve_with_fallback(
            &mut next, &token, || async { Err(fenced_error()) }, || async { Ok(non_empty_write()) },
        ).await.err().unwrap();
        assert_eq!(error.code, rtdb_database::errors::DATABASE_NOT_HELD);
        let claimed = resolve_with_fallback(
            &mut next, &token, || async { Err(fenced_error()) }, || async { Ok(non_empty_write()) },
        ).await.unwrap();
        assert!(!claimed.ops.is_empty());
    }

    #[test]
    fn cancellation_from_the_token_or_the_database_prevents_a_second_staged_resolution() {
        let token = CancellationToken::new();
        let cancelled = Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "cancelled");
        assert_eq!(
            admit_first_attempt(Err(cancelled), false, &token).err().unwrap().code,
            rtdb_database::errors::REQUEST_CANCELLED,
        );
        token.cancel();
        let failed = Anomaly::from_code(crate::errors::STATEMENT_KIND, "failed");
        assert_eq!(
            admit_first_attempt(Err(failed), false, &token).err().unwrap().code,
            crate::errors::STATEMENT_KIND,
        );
        assert!(matches!(
            admit_first_attempt(Ok(FirstAttempt::Unread(empty_write())), false, &token).unwrap(),
            FirstAttempt::None
        ));
    }

    #[test]
    fn unconfirmed_staged_first_attempt_downgrades_empty_effects_and_errors_to_linearizable_re_resolution() {
        let token = CancellationToken::new();

        assert!(matches!(
            admit_first_attempt(Ok(FirstAttempt::Unread(non_empty_write())), false, &token).unwrap(),
            FirstAttempt::Unread(_)
        ));
        assert!(matches!(
            admit_first_attempt(Ok(FirstAttempt::Unread(empty_write())), false, &token).unwrap(),
            FirstAttempt::None
        ));
        assert!(matches!(
            admit_first_attempt(Ok(FirstAttempt::Unread(empty_write())), true, &token).unwrap(),
            FirstAttempt::Unread(_)
        ));
        assert!(matches!(
            admit_first_attempt(Err(Anomaly::from_code(crate::errors::STATEMENT_KIND, "stale error")), false, &token).unwrap(),
            FirstAttempt::None
        ));
        assert_eq!(
            admit_first_attempt(Err(Anomaly::from_code(crate::errors::TRANSACTION_ATTACHMENT, "detached")), false, &token)
                .err().unwrap().code,
            crate::errors::TRANSACTION_ATTACHMENT
        );
    }
}
