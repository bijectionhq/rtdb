//! Order a Kernel-owned authorization before its exact timed Store effect, admitted by signed time.
//!
//! The effect is admitted while the keepers' signed upper bound precedes `decision_before`, and `decision_before`
//! is within the log cutoff. A witness taken after the effect is acknowledged bounds when it became durable.

use rtdb_log::no_writer;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_format::log_record::Record;
use rtdb_fold_persisted::persisted::{ReadSet, prefetch};
use logkeeper_contract::BoxFuture;
use rtdb_log::LogId;
use rtdb_tx::transact::{Decision, Receipt, TimedStorePair, Transact, TransactionRecord};
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, time::TimedLogCutoff, timestamp::Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::pipeline::{Append, AttemptError, Planned, plan, receipt_for};
use super::{pipeline::{Writes, WriteView}, next, sequencer::GrantRequest};
use rtdb_log::SignedTime;

/// What the Kernel authorizes: the exact effect record, at its position in this database id's log.
#[derive(Clone, Copy, Debug)]
pub struct TimedStoreCommitment {
    pub db_log: LogId,
    pub database_id: Uuid,
    pub position: u64,
    /// SHA-256 of the effect's transaction record.
    pub effect: [u8; 32],
}

impl TimedStoreCommitment {
    pub fn require_binding(&self, database_id: [u8; 16], application_log: LogId) -> Result<()> {
        if *self.database_id.as_bytes() != database_id || self.db_log != application_log || self.effect == [0; 32] {
            return Err(Anomaly::fault(
                "rtdb/timed-store-authorization", "The prepared effect differs from its Store and clock binding",
            ));
        }
        Ok(())
    }
}

/// Receives the exact prepared effect and returns the Kernel's final Store append recording its authorization.
/// It runs within the current writer turn.
pub type TimedStoreAuthorizer =
    Box<dyn FnOnce(TimedStoreCommitment) -> BoxFuture<'static, Result<Transact>> + Send>;

pub struct TimedStoreAppend {
    /// The Kernel's stable authorization key and prospective writes, using a placeholder commitment. This request
    /// never reaches the log.
    pub preview: Transact,
    pub effect: Transact,
    pub application_log: LogId,
    pub decision_before: Timestamp,
    pub log_cutoff: TimedLogCutoff,
    pub authorize: TimedStoreAuthorizer,
}

pub struct TimedStoreReceipt {
    pub receipt: Receipt,
    /// Taken before the effect was decided; its upper bound precedes `decision_before`.
    pub admitted: SignedTime,
    /// Taken after the effect was acknowledged; the effect was durable by its upper bound.
    pub durable_by: SignedTime,
}

impl Writes<'_> {
    pub(super) async fn append_timed_store_serial(&mut self, request: TimedStoreAppend) -> Result<TimedStoreReceipt> {
        let result = self.order_timed_store(request).await;
        if result.is_err() && self.database.write_state.writer.as_ref().is_some_and(|writer| writer.recovering) {
            self.recover_after_failure().await;
        }
        result
    }

    async fn order_timed_store(&mut self, request: TimedStoreAppend) -> Result<TimedStoreReceipt> {
        let TimedStoreAppend { preview, effect, application_log, decision_before, log_cutoff, authorize } = request;
        if decision_before.0 <= 0 {
            return Err(invalid("The dispatch deadline must be within the certified log cutoff"));
        }
        let db_log = self.database.db_log.cell_limits()?.db_log;
        if db_log != application_log {
            return Err(invalid("The writer serves a different application log"));
        }
        self.database.refresh().await?;
        self.database.erasure().require_armed_erasure()?;
        let writer_epoch = self.database.authority()?;
        let admitted = self.database.write_view().admit_timed(decision_before, log_cutoff).await?;
        let remaining = decision_before.0.saturating_sub(admitted.lower.0).max(0) as u64;
        let local_deadline = tokio::time::Instant::from_std(self.database.options.runtime_clock.runtime_now())
            .checked_add(Duration::from_micros(remaining))
            .ok_or_else(authorization_expired)?;

        let mut admission = self.database.write_view().admit(&preview)?;
        let claims = self.database.custody.tokens().verify_claims_in(std::iter::empty(), None).await;
        let now = self.database.write_view().sample_ordering_clock(&preview).await;
        let commit_ts = self.database.commit_time().await?;
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let head = writer.pipeline.read_head(&preview)?;
        let keys: BTreeSet<_> = writer.pipeline.read_keys(&preview, None).into_iter()
            .chain(writer.pipeline.read_keys(&effect, None)).collect();
        let buffers = Arc::clone(&self.database.buffers);
        let mut reads = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;

        let (_, candidate) = self.database.write_view().preview_pair(&preview, &effect, &mut reads, now, commit_ts, &claims, log_cutoff, &mut admission).await?;
        let commitment = TimedStoreCommitment {
            db_log,
            database_id: self.database.options.database,
            position: self.database.state().stream.version(candidate.at)?.0,
            effect: record_digest(&candidate)?,
        };
        let confirmed = tokio::time::timeout_at(local_deadline, authorize(commitment))
            .await.map_err(|_| authorization_expired())??;
        if confirmed.key != preview.key {
            return Err(invalid("The Kernel changed its original authorization key"));
        }
        let (confirmed_companion, confirmed_effect) =
            self.database.write_view().preview_pair(&confirmed, &effect, &mut reads, now, commit_ts, &claims, log_cutoff, &mut admission).await?;
        require_same_append(&candidate, &confirmed_effect)?;
        require_separate_writes(&confirmed_companion, &confirmed_effect)?;
        self.database.write_view().admit_timed(decision_before, log_cutoff).await?;

        let features = self.database.write_view().write_features();
        let stream = self.database.state().stream;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        let grant = writer.grant(stream, GrantRequest::observed(now, confirmed.takes_terminal(None)))?;
        let decision = writer.pipeline.decide(grant.frame().with_commit_ts(commit_ts), &confirmed, &reads, now, features, &claims)?;
        writer.took(stream, grant, &decision)?;
        let mut write = plan(decision, writer_epoch, stream).and_then(append)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        require_same_append(&confirmed_companion, &write)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let companion_position = stream.version(write.at)?.0;
        write.admit_before = Some(decision_before);
        let (_, receipts) = self.commit_one(writer_epoch, write).await?;
        let authorized = receipt_for(receipts, companion_position, &confirmed.key)?;
        if !matches!(authorized.outcome, Outcome::Then) {
            return Err(invalid("The Kernel's authorization did not apply"));
        }

        // The effect goes only once its authorization is durable; no other command holds either position.
        let admitted = self.database.write_view().admit_timed(decision_before, log_cutoff).await?;
        let writer = self.database.write_state.writer.as_mut().ok_or_else(no_writer)?;
        // The effect is a before-T write, so it reserves its terminal.
        let grant = writer.grant(stream, GrantRequest::observed(now, true))?;
        let decision = writer.pipeline.decide_timed_store(grant.frame().with_commit_ts(commit_ts), &effect, &reads, now, features, &claims, log_cutoff)?;
        writer.took(stream, grant, &decision)?;
        let mut write = plan(decision, writer_epoch, stream).and_then(append)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        require_same_append(&candidate, &write)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let effect_at = write.at;
        write.admit_before = Some(decision_before);
        let (witnessed, _) = self.commit_one(writer_epoch, write).await?;
        // The effect's own witnessed `hi` is its verdict. Its terminal folds that witness, and the acknowledgement
        // waits for the terminal, so the fold never contradicts it.
        let (terminal, _) = self.decide_terminal(writer_epoch, effect_at, witnessed)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let settled = matches!(terminal.entry.record, Record::Settle { .. });
        let terminal_at = terminal.at;
        let (_, receipts) = self.commit_one(writer_epoch, terminal).await?;
        if !settled {
            return Err(late());
        }
        let durable_by = SignedTime { upper: witnessed, ..rtdb_log::signed_time::fresh(self.database.seat.time_witnesses.as_ref()).await? };
        Ok(TimedStoreReceipt {
            receipt: receipt_for(receipts, stream.version(terminal_at)?.0, &effect.key)?,
            admitted,
            durable_by,
        })
    }
}

impl WriteView<'_> {
    pub fn supports_timed_store_append(&self) -> bool {
        self.database.db_log.cell_limits().is_ok() && matches!(self.database.role(), super::Role::Writer(_))
    }

    /// Refuses a decision before `decision_before` that witnessed time already shows late: the newest witnessed lower
    /// bound has reached it. Whether it is in time is the `hi` witnessed at its own append.
    pub(super) async fn admit_timed(&self, decision_before: Timestamp, cutoff: TimedLogCutoff) -> Result<SignedTime> {
        if decision_before > cutoff.before() {
            return Err(late());
        }
        let signed = rtdb_log::signed_time::fresh(self.database.seat.time_witnesses.as_ref()).await?;
        if signed.lower >= decision_before {
            return Err(late());
        }
        Ok(signed)
    }

    /// Decides the authorization and its effect at the durable head, prefetching both requests' reads.
    #[expect(clippy::too_many_arguments, reason = "the pair, the reads and admission it charges, and the decision's inputs are each the caller's own")]
    async fn preview_pair(
        &self, companion: &Transact, effect: &Transact, reads: &mut ReadSet, now: Timestamp, commit_ts: Timestamp,
        claims: &rtdb_unit_store::crypt::tokens::VerifiedClaims, cutoff: TimedLogCutoff,
        admission: &mut rtdb_fold_persisted::table_catalog::Admission,
    ) -> Result<(Append, Append)> {
        let writer_epoch = self.database.authority()?;
        let stream = self.database.state().stream;
        let features = self.write_features();
        let writer = self.database.write_state.writer.as_ref().ok_or_else(no_writer)?;
        let head = writer.pipeline.read_head(companion)?;
        let cut = head.cut();
        loop {
            let position = writer.grant(stream, GrantRequest::observed(now, false))?.version.0;
            let pair = TimedStorePair { position, companion, effect, now, commit_ts: Some(commit_ts), features, cutoff };
            match writer.pipeline.preview_timed_store_pair(pair, reads, claims)? {
                (Decision::NeedReads(more), _) | (_, Decision::NeedReads(more)) => {
                    reads.merge(prefetch(&head, &self.database.buffers, &more, cut, admission).await?)?;
                }
                (companion, candidate) => {
                    let companion = append(plan(companion, writer_epoch, stream)?)?;
                    let candidate = append(plan(candidate, writer_epoch, stream)?)?;
                    if candidate.at != next(companion.at)? {
                        return Err(invalid("The timed effect must immediately follow its authorization"));
                    }
                    return Ok((companion, candidate));
                }
            }
        }
    }
}

fn record_digest(write: &Append) -> Result<[u8; 32]> {
    match &write.entry.record {
        Record::Tx { payload, .. } => Ok(Sha256::digest(payload).into()),
        _ => Err(invalid("A timed Store effect is one transaction record")),
    }
}

fn append(planned: Planned) -> Result<Append> {
    match planned {
        Planned::Append(write) => Ok(write),
        Planned::Answer(_) => Err(invalid("A durable attempt must recover its original authorization and receipt")),
    }
}

fn require_same_append(expected: &Append, actual: &Append) -> Result<()> {
    if expected.at != actual.at || expected.entry.epoch != actual.entry.epoch
        || expected.entry.record != actual.entry.record
    {
        return Err(invalid("The authorized Store decision changed during preparation"));
    }
    Ok(())
}

fn require_separate_writes(companion: &Append, effect: &Append) -> Result<()> {
    fn transaction(write: &Append) -> Result<rtdb_tx::transact::ResolvedTransact> {
        if let Record::Tx { payload, .. } = &write.entry.record
            && let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)?
        {
            return Ok(tx);
        }
        Err(invalid("A timed Store pair contains only resolved transactions"))
    }
    let companion = transaction(companion)?;
    let effect = transaction(effect)?;
    if effect.has_non_row_writes() || !effect.written_rows()?.is_disjoint(&companion.written_rows()?) {
        return Err(invalid("The Store effect cannot overwrite its authorization"));
    }
    Ok(())
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::incorrect("rtdb/timed-store-authorization", message)
}

fn late() -> Anomaly {
    Anomaly::incorrect("rtdb.clock/decision-late", "The timed Store decision window has closed by signed time")
}

fn authorization_expired() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/window-expired", "The Kernel did not confirm authorization before the dispatch cutoff")
}
