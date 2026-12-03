//! Order a Kernel-owned authorization before its exact timed Store effect, admitted by signed time.
//!
//! The effect is admitted while the keepers' signed upper bound precedes `decision_before`, and `decision_before`
//! is within the journal cutoff. A stamp taken after the effect is acknowledged bounds when it became durable.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_format::journal::Record;
use rtdb_query::read_set::{ReadSet, prefetch};
use rtdb_stream_journal::{BoxFuture, JournalId};
use rtdb_tx::transact::{Decision, Outcome, Receipt, Transact, TransactionRecord};
use rtdb_types::{Anomaly, AnomalyCategory, Result, TimedJournalCutoff, Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::pipeline::{Append, AttemptError, Planned, plan, receipt_for};
use super::{MultiDatabase, next, no_writer};
use crate::SignedTime;

/// What the Kernel authorizes: the exact effect record, at its position in this incarnation's journal.
#[derive(Clone, Copy, Debug)]
pub struct TimedStoreCommitment {
    pub journal: JournalId,
    pub incarnation: Uuid,
    pub position: u64,
    /// SHA-256 of the effect's transaction record.
    pub effect: [u8; 32],
}

/// Receives the exact prepared effect and returns the Kernel's final Store append recording its authorization.
/// It runs within the current writer turn.
pub type TimedStoreAuthorizer =
    Box<dyn FnOnce(TimedStoreCommitment) -> BoxFuture<'static, Result<Transact>> + Send>;

pub struct TimedStoreAppend {
    /// The Kernel's stable authorization key and prospective writes, using a placeholder commitment. This request
    /// never reaches the journal.
    pub preview: Transact,
    pub effect: Transact,
    pub application_journal: JournalId,
    pub decision_before: Timestamp,
    pub journal_cutoff: TimedJournalCutoff,
    pub authorize: TimedStoreAuthorizer,
}

pub struct TimedStoreReceipt {
    pub receipt: Receipt,
    /// Taken before the effect was decided; its upper bound precedes `decision_before`.
    pub admitted: SignedTime,
    /// Taken after the effect was acknowledged; the effect was durable by its upper bound.
    pub durable_by: SignedTime,
}

impl MultiDatabase {
    pub fn supports_timed_store_append(&self) -> bool {
        self.stream.cell_limits().is_ok() && matches!(self.role(), super::Role::Writer(_))
    }

    pub(super) async fn append_timed_store_serial(&mut self, request: TimedStoreAppend) -> Result<TimedStoreReceipt> {
        let result = self.order_timed_store(request).await;
        if result.is_err() && self.writer.as_ref().is_some_and(|writer| writer.recovering) {
            self.recover_after_failure().await;
        }
        result
    }

    /// Refuses a decision before `decision_before` that witnessed time already shows late: the newest witnessed lower
    /// bound has reached it. Whether it is in time is the `hi` witnessed at its own append.
    pub(super) async fn admit_timed(&self, decision_before: Timestamp, cutoff: TimedJournalCutoff) -> Result<SignedTime> {
        if decision_before > cutoff.before() {
            return Err(late());
        }
        let signed = crate::signed_time::fresh(self.stamps.as_ref()).await?;
        if signed.lower >= decision_before {
            return Err(late());
        }
        Ok(signed)
    }

    /// Decides the authorization and its effect at the durable head, prefetching both requests' reads.
    async fn preview_pair(
        &self, companion: &Transact, effect: &Transact, reads: &mut ReadSet, now: Timestamp,
        claims: &rtdb_crypt::tokens::VerifiedClaims, cutoff: TimedJournalCutoff,
        admission: &mut rtdb_index::catalog::pressure::Admission,
    ) -> Result<(Append, Append)> {
        let tenure = self.authority()?;
        let generation = self.state().generation;
        let coordinates = self.state().coordinates;
        let features = self.write_features();
        let writer = self.writer.as_ref().ok_or_else(no_writer)?;
        let head = writer.pipeline.read_head(companion)?;
        let cut = head.cut();
        loop {
            let position = writer.frame(coordinates, false)?.position;
            match writer.pipeline.preview_timed_store_pair(position, companion, effect, reads, now, features, claims, cutoff)? {
                (Decision::NeedReads(more), _) | (_, Decision::NeedReads(more)) => {
                    reads.merge(prefetch(&head, &self.options.buffers, &more, cut, admission).await?)?;
                }
                (companion, candidate) => {
                    let companion = append(plan(companion, tenure, generation, coordinates)?)?;
                    let candidate = append(plan(candidate, tenure, generation, coordinates)?)?;
                    if candidate.at != next(companion.at)? {
                        return Err(invalid("The timed effect must immediately follow its authorization"));
                    }
                    return Ok((companion, candidate));
                }
            }
        }
    }

    async fn order_timed_store(&mut self, request: TimedStoreAppend) -> Result<TimedStoreReceipt> {
        let TimedStoreAppend { preview, effect, application_journal, decision_before, journal_cutoff, authorize } = request;
        if decision_before.0 <= 0 {
            return Err(invalid("The dispatch deadline must be within the certified journal cutoff"));
        }
        let journal = self.stream.cell_limits()?.journal;
        if journal != application_journal {
            return Err(invalid("The writer serves a different application journal"));
        }
        self.refresh().await?;
        self.require_armed_rotation()?;
        let tenure = self.authority()?;
        let admitted = self.admit_timed(decision_before, journal_cutoff).await?;
        let remaining = decision_before.0.saturating_sub(admitted.lower.0).max(0) as u64;
        let local_deadline = tokio::time::Instant::now().checked_add(Duration::from_micros(remaining))
            .ok_or_else(authorization_expired)?;

        let mut admission = self.admit(&preview)?;
        let claims = self.tokens.verify_claims_in(std::iter::empty(), None).await;
        let now = self.sample_ordering_clock(&preview).await;
        let writer = self.writer.as_ref().ok_or_else(no_writer)?;
        let head = writer.pipeline.read_head(&preview)?;
        let keys: BTreeSet<_> = writer.pipeline.read_keys(&preview, None).into_iter()
            .chain(writer.pipeline.read_keys(&effect, None)).collect();
        let buffers = Arc::clone(&self.options.buffers);
        let mut reads = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;

        let (_, candidate) = self.preview_pair(&preview, &effect, &mut reads, now, &claims, journal_cutoff, &mut admission).await?;
        let commitment = TimedStoreCommitment {
            journal,
            incarnation: self.options.database,
            position: self.state().coordinates.position(candidate.at)?,
            effect: record_digest(&candidate)?,
        };
        let confirmed = tokio::time::timeout_at(local_deadline, authorize(commitment))
            .await.map_err(|_| authorization_expired())??;
        if confirmed.key != preview.key {
            return Err(invalid("The Kernel changed its original authorization key"));
        }
        let (confirmed_companion, confirmed_effect) =
            self.preview_pair(&confirmed, &effect, &mut reads, now, &claims, journal_cutoff, &mut admission).await?;
        require_same_append(&candidate, &confirmed_effect)?;
        require_separate_writes(&confirmed_companion, &confirmed_effect)?;
        self.admit_timed(decision_before, journal_cutoff).await?;

        let features = self.write_features();
        let generation = self.state().generation;
        let coordinates = self.state().coordinates;
        let writer = self.writer.as_mut().ok_or_else(no_writer)?;
        let frame = writer.frame(coordinates, confirmed.takes_terminal(None))?;
        let decision = writer.pipeline.decide(frame, &confirmed, &reads, now, features, &claims)?;
        writer.took(coordinates, frame, &decision)?;
        let mut write = plan(decision, tenure, generation, coordinates).and_then(append)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        require_same_append(&confirmed_companion, &write)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let companion_position = coordinates.position(write.at)?;
        write.admit_before = Some(decision_before);
        let (_, receipts) = self.commit_one(tenure, write).await?;
        let authorized = receipt_for(receipts, companion_position, &confirmed.key)?;
        if !matches!(authorized.outcome, Outcome::Then) {
            return Err(invalid("The Kernel's authorization did not apply"));
        }

        // The effect goes only once its authorization is durable; no other command holds either position.
        let admitted = self.admit_timed(decision_before, journal_cutoff).await?;
        let writer = self.writer.as_mut().ok_or_else(no_writer)?;
        // The effect is a before-T write, so it reserves its terminal.
        let frame = writer.frame(coordinates, true)?;
        let decision = writer.pipeline.decide_timed_store(frame, &effect, &reads, now, features, &claims, journal_cutoff)?;
        writer.took(coordinates, frame, &decision)?;
        let mut write = plan(decision, tenure, generation, coordinates).and_then(append)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        require_same_append(&candidate, &write)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let effect_at = write.at;
        write.admit_before = Some(decision_before);
        let (witnessed, _) = self.commit_one(tenure, write).await?;
        // The effect's own witnessed `hi` is its verdict. Its terminal folds that witness, and the acknowledgement
        // waits for the terminal, so the fold never contradicts it.
        let (terminal, _) = self.decide_terminal(tenure, effect_at, witnessed)
            .map_err(|error| self.begin_write_recovery(AttemptError::Local(error)))?;
        let settled = matches!(terminal.entry.record, Record::Settle { .. });
        let terminal_at = terminal.at;
        let (_, receipts) = self.commit_one(tenure, terminal).await?;
        if !settled {
            return Err(late());
        }
        let durable_by = SignedTime { upper: witnessed, ..crate::signed_time::fresh(self.stamps.as_ref()).await? };
        Ok(TimedStoreReceipt {
            receipt: receipt_for(receipts, coordinates.position(terminal_at)?, &effect.key)?,
            admitted,
            durable_by,
        })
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
        || expected.entry.generation != actual.entry.generation || expected.entry.record != actual.entry.record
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
