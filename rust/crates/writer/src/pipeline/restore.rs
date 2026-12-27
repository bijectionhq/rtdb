//! Restoring a database in place (SPEC §5.9).
//!
//! A restore is an operation on the same database id: its log, its vault and its descendants go on, and the
//! history after the restore's time reads as never written from the `Restored` record on.
//! A restore cannot be undone. The control plane keeps the undone head by forking it before the restore.

use std::sync::Arc;

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, StoredRoots};
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use rtdb_log::{checked_head, log_anomaly, restorable_floor::RestorableFloor, write_anomaly};
use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_fold_persisted::history::Restore;
use rtdb_reclaim_ledger::receipt_seals;
use rtdb_history::frame_header::RestoredRecordOpening;
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_history::lineage::restore::{ExactRestoreCut, RestoreCutProof, RestoreScopeChange, RestoredCutSeal};
use rtdb_fold_persisted::persisted::{
    BasisHead, BasisRequest, batch_written_at, first_surviving_version_at_or_after, open_basis, retention_version_at, surviving_data_time,
};
use rtdb_log::sealed_frame::{SealedBirth, SealedRestore};
use rtdb_log::writer_seal::WriterSeal;
use serde::{Deserialize, Serialize};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest as _, Sha256};
use rtdb_effects::plan::{drive, lent};
use std::convert::Infallible;
use uuid::Uuid;

/// How long an answer lasts after the commit that replaced its cut. A receipt answers a repeat for as long.
const ANSWER_LIFETIME: std::time::Duration = rtdb_value::retry_identity::RECEIPT_RETENTION;

use logkeeper_contract::{Checkpoint, DurablePoint, Head, HeadVersion, Lsn, NO_ROOT, Next, Refusal, Sealed, SegmentRef, Versioned};
use rtdb_log::DatabaseLog;
use rtdb_store::register::{Cell, Db};
use rtdb_value::coord::{TerminalCut, Version};

use super::{AppendAuthority, fork::{ForkHistory, Forks}, writer::record_sections::RecordSections};
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{Entry as SegmentEntry, next}};
use rtdb_log::scoped_head::{HeadObservation, RecordedCut, RestoreDebt, restore_debt};
use rtdb_reclaim_ledger::collection::ParkAdmission;
use super::cut_evidence::{HomeFrameLookup, archive_range};
use rtdb_tx::log_entry::{DecodedEntry, RecordLog};

use rtdb_tx::replay::Committed;

/// The standing of the head that a restore was judged over, and the one that its restored head carries. The cell owns the
/// encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JudgedStanding {
    /// The parked base still carries exactly these bytes when the restore hides it, or nothing is restored.
    pub found: bytes::Bytes,
    /// Replaces `found` in the write that shows the restored head. `None` keeps it.
    pub next: Option<bytes::Bytes>,
}

/// How long a pending restore may stand before its due finishes it. A live restore takes far less, and a due that another
/// node fires earlier would end one that has not reserved its segment.
const RESTORE_REVIEW_MICROS: i64 = 300_000_000;

/// How often one restore begins its mark again behind another write, before it answers Busy.
const MARK_ROUNDS: u64 = 15;

/// What [`Forks::restore_to`] did: the time the database now reads as of, the root published through `at`
/// that the restore started from, whose top-page digest is `root`. A restore at the head's own time changes nothing and
/// reports that time.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Restored {
    pub cap: Timestamp,
    pub at: u64,
    pub root: [u8; 32],
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admit_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attempt_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expose_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod floor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod give_up_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parked_drop_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod path_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plan_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod port_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rewind_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod show_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stamp_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod word_run;
use floor_step::{FloorSource, LossBirth, LossRoot};
use judge_step::{CutEvidence, CutFacts, HiddenVerdict, StoredWord};
use order_step::RestoreOrder;
use path_step::{Entry, Fit, Hidden, KeyWord, LeftOrder, Over, Resume};
use restore_step::Hand;

pub(in crate::pipeline) use attempt::{RestoreAttempt, RestoreStep, Unsent, committed_record};

/// The one owner of a restore attempt, from its claim to its append.
///
/// The work before the append answers with an [`Unsent`], which has no `?` and no public content. Only
/// [`RestoreAttempt::finish`] opens it, and only `finish` reaches the private segment's writer. So the work cannot send,
/// and its outcome cannot be used, without the decision that ends the attempt:
///
/// - no append was started, or the log refused the started one for certain: the attempt is declined, whatever the error
///   was. The private segment is fenced, the fence shows that it is empty and lets nothing in later, and the head returns
///   to its parked base;
/// - the outcome of the append is unknown, or a fence holds a record: the attempt stands, and a retry finishes it. The error
///   then says that the restore may have been applied.
///
/// The fence decides both cases, so a refusal that was wrong about the segment releases nothing. An equivocation is not
/// such a refusal: another holder of the segment's key may have written there, so the mark stays.
///
/// A decline that cannot be carried out leaves the pending mark: keepers without a fence quorum, or a register that does
/// not answer or has moved. So does a writer that stops here. The next writer with the same retry then decides from its own
/// fence of the segment the mark names, and so does a later wake, restore, drop, pool move
/// or declared loss of the database ([`Forks::settle_standing_restore`]). If that segment lost its keepers for good, only a declared
/// loss gives the restore up ([`Forks::give_up_lost_restore`]). No other error keeps the mark, because an attempt begun again loses only an empty
/// segment. An attempt whose mark another act released meets it at its next step and is refused: nothing was restored.
mod attempt {
    use super::*;
    use rtdb_lineage::lineage::fork_fence::{GateTicket, FenceGate};
    use rtdb_log::RestoreFence;
    use rtdb_log::scoped_head::{RestoreClaim, RestoreEnd};
    use rtdb_log::segment_log::SealedRecord;
    use std::sync::OnceLock;
    use super::attempt_run::{self, Ask, Ended, Known, Told, Work};

    /// A private segment that a fence closed over the restore's record.
    #[derive(Clone)]
    pub(in crate::pipeline) struct ClosedSegment {
        pub(in crate::pipeline) segment: SegmentRef,
        pub(in crate::pipeline) chain: [u8; 32],
        pub(in crate::pipeline) certificate: logkeeper_contract::FenceCertificate,
    }

    /// What the work before an append asks for.
    pub(in crate::pipeline) enum RestoreStep<T> {
        /// The database already reads as the restore asks.
        Unchanged,
        /// The segment of an earlier writer of this attempt holds the record.
        Recorded { closed: ClosedSegment, prepared: T },
        /// Send `record` at `at` to the segment this attempt reserved, once `gate` admits a rewind.
        Append { at: Lsn, record: SealedRecord, gate: Option<Arc<FenceGate>>, prepared: T },
    }

    /// How the work before an append ended. Only [`RestoreAttempt::finish`] reads it.
    #[must_use = "a restore attempt ends only through `RestoreAttempt::finish`"]
    pub(in crate::pipeline) struct Unsent<T>(Result<RestoreStep<T>>);

    impl<T> Unsent<T> {
        pub(in crate::pipeline) fn of(ended: Result<RestoreStep<T>>) -> Self { Self(ended) }
    }

    /// The private segment, as far as this writer knows it.
    enum Stage {
        /// The working head is still the parked base this writer claimed.
        Unstarted,
        /// The claim named the segment an earlier writer reserved.
        Resumed(SegmentRef),
        /// A seal was sent. Until its reply, only the working head tells whether it reserved a segment.
        Reserving,
        Reserved { head: Versioned<Head>, writer: Box<dyn logkeeper_contract::Writer> },
    }

    /// An append the writer accepted, with the gate ticket that covers it.
    struct Started {
        pending: logkeeper_contract::Pending,
        expected: logkeeper_contract::AppendExpectation,
        ticket: Option<GateTicket>,
    }

    /// Why an append did not land.
    enum NotLanded {
        /// No keeper took the record.
        Refused(Anomaly),
        /// The segment may hold it.
        Unknown(Anomaly),
    }

    impl NotLanded {
        fn of(error: logkeeper_contract::VerifiedAppendError) -> Self {
            use logkeeper_contract::{VerifiedAppendError, WriteError};
            match error {
                VerifiedAppendError::Write(error @ WriteError::Definite(Refusal::Equivocated { .. })) => Self::unknown(write_anomaly(error)),
                VerifiedAppendError::Write(error @ WriteError::Definite(_)) => Self::Refused(write_anomaly(error)),
                VerifiedAppendError::Write(error @ WriteError::Unknown(_)) => Self::unknown(write_anomaly(error)),
                VerifiedAppendError::ExpectationMismatch | VerifiedAppendError::InvalidAck(_) => Self::unknown(invalid_restore()),
            }
        }

        fn unknown(error: Anomaly) -> Self { Self::Unknown(error.with_prior_use_unknown()) }
    }

    /// The working head and the private segment once the record is committed.
    pub(in crate::pipeline) type Landed = (Versioned<Head>, ClosedSegment);

    /// `claim` is `None` for a log without scoped heads, which holds no pending mark to release.
    #[must_use = "a restore attempt ends only through `RestoreAttempt::finish`"]
    pub(in crate::pipeline) struct RestoreAttempt<'a> {
        log: &'a DatabaseLog,
        claim: Option<&'a RestoreClaim<'a>>,
        working: Versioned<Head>,
        stage: Stage,
    }

    /// The one record of a restore's private segment, once a fence found it there.
    pub(in crate::pipeline) async fn committed_record(
        log: &DatabaseLog, segment: &SegmentRef, at: Lsn,
    ) -> Result<logkeeper_contract::AcceptedPage> {
        let page = log.segments().read(segment, at, 1).await.map_err(log_anomaly)?;
        if !plan_step::committed_page_valid(page.segment == segment.id, page.from == at, page.records.len()) { return Err(invalid_restore()); }
        Ok(page)
    }

    impl<'a> RestoreAttempt<'a> {
        /// `log` is the private log of `claim`, and `working` the head that claim read.
        pub(in crate::pipeline) fn new(
            log: &'a DatabaseLog, claim: Option<&'a RestoreClaim<'a>>, working: Versioned<Head>,
        ) -> Self {
            let stage = match working.value.segment() {
                Some(segment) if plan_step::starts_resumed(claim.is_some(), true) => Stage::Resumed(segment),
                _ => Stage::Unstarted,
            };
            Self { log, claim, working, stage }
        }

        pub(in crate::pipeline) fn working(&self) -> HeadVersion { self.working.version }

        /// The record an earlier writer of this attempt committed. An empty segment is gated again before it is replaced
        /// (§2.10-H.19 G11 step 4), and a refusal there ends the attempt as any other does.
        pub(in crate::pipeline) async fn recover(
            &self, at: Lsn, gate: Option<&FenceGate>,
        ) -> Result<Option<(ClosedSegment, logkeeper_contract::AcceptedPage)>> {
            let Stage::Resumed(segment) = &self.stage else { return Ok(None) };
            if segment.genesis.base != at { return Err(invalid_restore()); }
            let fence = self.log.fence_restore(segment).await?;
            if fence.settled()? == RestoreEnd::Empty {
                if let Some(gate) = gate { rewind_ticket(gate, at).await?.unsent(); }
                return Ok(None);
            }
            let (_, chain) = fence.recovered();
            let closed = ClosedSegment { segment: segment.clone(), chain, certificate: fence.certificate().clone() };
            Ok(Some((closed, committed_record(self.log, segment, at).await?)))
        }

        /// Reserves the private segment whose only position is `at`. Its writer stays here.
        pub(in crate::pipeline) async fn reserve(&mut self, at: Lsn) -> Result<SegmentRef> {
            self.stage = Stage::Reserving;
            let Sealed::Hot { head, writer } = self.log.seal(self.working.version, Next::Open { checkpoint: None, last_allowed: None })
                .await.map_err(write_anomaly)? else { return Err(invalid_restore()) };
            let segment = writer.segment().clone();
            self.stage = Stage::Reserved { head, writer };
            if segment.genesis.base != at { return Err(invalid_restore()); }
            Ok(segment)
        }

        /// Ends the attempt: the record is committed, or the head is back at its parked base. `None` is a restore that had
        /// nothing to do. [`attempt_run`] decides the acts, and says of each error whether the restore may have been applied.
        ///
        /// The writer of a reserved segment lives until the fence is taken. The log proves with it that the fence comes from
        /// the holder; without it the keepers refuse the fence for the quiet interval.
        pub(in crate::pipeline) async fn finish<T>(self, unsent: Unsent<T>) -> Result<Option<(Landed, T)>> {
            let (work, sending, prepared) = match unsent.0 {
                Ok(RestoreStep::Recorded { closed, prepared }) => (Work::Recorded((self.working.clone(), closed)), None, Some(prepared)),
                Ok(RestoreStep::Append { at, record, gate, prepared }) => (Work::Append, Some((at, record, gate)), Some(prepared)),
                Ok(RestoreStep::Unchanged) => (Work::Nothing, None, None),
                Err(error) => (Work::Refused(error), None, None),
            };
            self.end(work, sending, prepared).await
        }

        /// What this writer knows of the private segment.
        fn known(&self) -> Known {
            match &self.stage {
                Stage::Unstarted => Known::Unreserved,
                Stage::Resumed(_) | Stage::Reserved { .. } => Known::Reserved,
                Stage::Reserving if self.claim.is_none() => Known::Unreserved,
                Stage::Reserving => Known::Asked,
            }
        }

        async fn end<T>(
            self, work: Work<Landed, Anomaly>, sending: Option<(Lsn, SealedRecord, Option<Arc<FenceGate>>)>, prepared: Option<T>,
        ) -> Result<Option<(Landed, T)>> {
            let known = self.known();
            let segment = OnceLock::new();
            let port = EndPort { attempt: &self, segment: &segment, sending, started: None, fence: None };
            let Ok((end, _)) = drive(lent(attempt_run::begin(known, work), port), |(ask, mut port)| async move {
                let told = port.answer(ask).await.unwrap_or_else(Told::Failed);
                Ok::<_, Infallible>((told, port))
            }).await;
            Self::told_end(end, prepared)
        }

        /// The answer of an attempt that ended. Its error says whether the restore may have been applied.
        fn told_end<T>(
            end: std::result::Result<Ended<Landed>, attempt_run::Refusal<Anomaly>>, prepared: Option<T>,
        ) -> Result<Option<(Landed, T)>> {
            match end {
                Ok(Ended::Landed(landed)) => Ok(Some((landed, prepared.ok_or_else(invalid_restore)?))),
                Ok(Ended::Unchanged) => Ok(None),
                Err(attempt_run::Refusal::Refused(error) | attempt_run::Refusal::Marked(error)) => Err(error),
                Err(attempt_run::Refusal::Open(error)) => Err(error.with_prior_use_unknown()),
                // An earlier attempt of this restore recorded it, and the mark stays until somebody finishes it.
                Err(attempt_run::Refusal::Recorded) => Err(log_anomaly(Refusal::Busy).with_prior_use_unknown()),
                Err(attempt_run::Refusal::Stray) => Err(invalid_restore()),
            }
        }

        /// Hands the record to the writer. An error means that nothing was sent.
        async fn start_append(&self, at: Lsn, record: SealedRecord, gate: Option<&FenceGate>) -> Result<Started> {
            let Stage::Reserved { writer, .. } = &self.stage else { return Err(invalid_restore()) };
            // A parked predecessor alone cannot settle a rewind that has already started: the gate is checked on the new
            // stand, after the seal (§2.10-H.19 G11 step 1). A refused rewind leaves its segment fenced empty, and the register
            // returns to its base (step 4).
            let ticket = match gate {
                Some(gate) => Some(rewind_ticket(gate, at).await?),
                None => None,
            };
            let started: Result<_> = async {
                // The append worker and fence both check the current head of the private restore.
                self.log.check_cell_writer().await.map_err(log_anomaly)?;
                let records = vec![record.into_record()];
                let ceiling = self.log.bounded_append(None);
                let expected = logkeeper_contract::AppendExpectation::for_records(writer.segment().id, at, &records, ceiling)
                    .ok_or_else(invalid_restore)?;
                let pending = writer.append_with_ceiling(at, records, ceiling, logkeeper_contract::LeaseStart::none()).map_err(write_anomaly)?;
                Ok((pending, expected))
            }.await;
            match started {
                Ok((pending, expected)) => Ok(Started { pending, expected, ticket }),
                Err(error) => {
                    if let Some(ticket) = ticket { ticket.unsent(); }
                    Err(error)
                }
            }
        }

        /// Waits for a started append. Every error after its acknowledgement leaves the committed record where it is.
        async fn land(&self, at: Lsn, Started { pending, expected, ticket }: Started) -> std::result::Result<Landed, NotLanded> {
            let Stage::Reserved { head, writer } = &self.stage else { return Err(NotLanded::unknown(invalid_restore())) };
            let segment = writer.segment().clone();
            let verified = pending.resolve_verified(&segment, &expected, self.log.verifier.as_ref()).await.map_err(NotLanded::of)?;
            self.log.check_cell_writer().await.map_err(|error| NotLanded::unknown(log_anomaly(error)))?;
            drop(ticket);
            let fence = self.log.fence_restore(&segment).await.map_err(NotLanded::unknown)?;
            let ((end, chain), certificate) = (fence.recovered(), fence.certificate().clone());
            if verified.end() != at || end != at || verified.chain() != chain { return Err(NotLanded::unknown(invalid_restore())); }
            Ok((head.clone(), ClosedSegment { segment, chain, certificate }))
        }
    }

    /// Acts for [`attempt_run`] on the attempt, which stays whole until the end.
    struct EndPort<'r, 'a> {
        attempt: &'r RestoreAttempt<'a>,
        /// The segment that the fence closes.
        segment: &'r OnceLock<SegmentRef>,
        sending: Option<(Lsn, SealedRecord, Option<Arc<FenceGate>>)>,
        started: Option<(Lsn, Started)>,
        fence: Option<RestoreFence<'r>>,
    }

    impl EndPort<'_, '_> {
        async fn land(&mut self) -> Result<Told<Landed, Anomaly>> {
            let (at, started) = self.started.take().ok_or_else(invalid_restore)?;
            Ok(match self.attempt.land(at, started).await {
                Ok(landed) => Told::Landed(landed),
                Err(NotLanded::Refused(error)) => Told::NotTaken(error),
                Err(NotLanded::Unknown(error)) => Told::Maybe(error),
            })
        }

        /// The private log answers only under this claim's turn. A seal still on its way meets the released head and is
        /// refused there.
        async fn look(&mut self) -> Result<Told<Landed, Anomaly>> {
            let attempt = self.attempt;
            let segment = attempt.log.head().await.map_err(log_anomaly)?.value.segment();
            let reserved = segment.is_some();
            if let Some(segment) = segment { self.segment.get_or_init(|| segment); }
            Ok(Told::Segment(reserved))
        }

        async fn close(&mut self) -> Result<Told<Landed, Anomaly>> {
            let attempt = self.attempt;
            let segment = match &attempt.stage {
                Stage::Resumed(segment) => self.segment.get_or_init(|| segment.clone()),
                Stage::Reserved { writer, .. } => self.segment.get_or_init(|| writer.segment().clone()),
                Stage::Unstarted | Stage::Reserving => self.segment.get().ok_or_else(invalid_restore)?,
            };
            let fence = attempt.log.fence_restore(segment).await?;
            let holds = fence.settled()? == RestoreEnd::Recorded;
            self.fence = Some(fence);
            Ok(Told::Holds(holds))
        }

        async fn answer(&mut self, ask: Ask) -> Result<Told<Landed, Anomaly>> {
            let attempt = self.attempt;
            Ok(match ask {
                Ask::Send => {
                    let (at, record, gate) = self.sending.take().ok_or_else(invalid_restore)?;
                    self.started = Some((at, attempt.start_append(at, record, gate.as_deref()).await?));
                    Told::Sent
                }
                Ask::Land => self.land().await?,
                Ask::Look => self.look().await?,
                Ask::Fence => self.close().await?,
                Ask::Release => {
                    self.fence.take().ok_or_else(invalid_restore)?.cancel_empty().await.map_err(log_anomaly)?;
                    Told::Done
                }
                Ask::Unmark => {
                    if let Some(claim) = attempt.claim { claim.cancel_unstarted().await.map_err(log_anomaly)?; }
                    Told::Done
                }
            })
        }
    }

    #[cfg(test)]
    mod tests {
        use logkeeper_contract::{AppendExpectation, LeaseStart, Pending, Record as KeeperRecord, UnknownCause, WriteError};

        use super::*;
        use crate::{pipeline::tests::seated::restorable, test_support::Cell};

        const RETRY: [u8; 32] = [7; 32];

        /// Who ends the attempt.
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum EndedBy {
            Holder,
            /// A later call of the same retry, right after the writer of the segment is gone.
            Later,
        }

        /// The attempt ends as `finish` ends one whose append answered `error`, with the record in the segment when `stored`.
        async fn ended(error: WriteError, stored: bool, by: EndedBy) -> (Anomaly, bool, bool) {
            let cell = Cell::new();
            let (log, mut writer, _) = restorable(&cell).await;
            let parked = writer.seat_lifecycle().park_cold().await.unwrap();
            let base = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
            drop(writer);
            let epoch = log.observe_head().await.unwrap().writer_epoch.0;
            let registers = log.scoped_heads().unwrap();
            let (_, working, claim) = registers.begin_restore(&log.db, base.version, RETRY, epoch).await.unwrap();
            let private = log.for_restore(&claim).unwrap();
            let at = Lsn(base.value.recorded().0 + 1);
            let mut attempt = RestoreAttempt::new(&private, Some(&claim), working);
            attempt.reserve(at).await.unwrap();
            let Stage::Reserved { writer, .. } = &attempt.stage else { panic!("the segment is reserved") };
            let records = vec![KeeperRecord::new(bytes::Bytes::from_static(b"restore"), [0; 32])];
            let expected = AppendExpectation::for_records(writer.segment().id, at, &records, None).unwrap();
            if stored { writer.append_with_ceiling(at, records, None, LeaseStart::none()).unwrap().await.unwrap(); }
            let pending = Pending::new(expected, LeaseStart::none(), Box::pin(async move { Err(error) }));
            let refused = match attempt.land(at, Started { pending, expected, ticket: None }).await {
                Ok(_) => panic!("the append answered an error"),
                Err(NotLanded::Unknown(error)) => error,
                Err(NotLanded::Refused(error)) => {
                    if by == EndedBy::Later {
                        drop(attempt);
                        attempt = RestoreAttempt::new(&private, Some(&claim), private.head().await.unwrap());
                        assert!(matches!(attempt.stage, Stage::Resumed(_)));
                    }
                    attempt.finish(Unsent::<()>::of(Err(error))).await.err().unwrap()
                }
            };
            let marked = registers.restore_state(&log.db, RETRY, epoch).await.unwrap().is_some();
            let returned = !marked && log.head().await.unwrap() == base;
            (refused, marked, returned)
        }

        #[tokio::test]
        async fn a_started_append_that_the_log_refuses_for_certain_returns_the_head() {
            let (error, marked, returned) = ended(WriteError::Definite(Refusal::Unreachable), false, EndedBy::Holder).await;
            assert!(returned && !marked, "no retry is needed to release the head");
            assert!(!error.prior_use_unknown(), "nothing was restored");
        }

        #[tokio::test]
        async fn a_started_append_with_an_unknown_outcome_keeps_the_mark() {
            for stored in [false, true] {
                let (error, marked, _) = ended(WriteError::unknown(UnknownCause::Append), stored, EndedBy::Holder).await;
                assert!(marked, "stored: {stored}");
                assert!(error.prior_use_unknown(), "stored: {stored}");
            }
        }

        #[tokio::test]
        async fn a_refusal_over_a_segment_that_holds_the_record_keeps_the_mark() {
            for by in [EndedBy::Holder, EndedBy::Later] {
                let (error, marked, _) = ended(WriteError::Definite(Refusal::Unreachable), true, by).await;
                assert!(marked, "the fence decides, not the refusal");
                assert!(error.prior_use_unknown(), "the record is stored, whether or not the keepers took the fence");
                assert_ne!(error.category(), rtdb_value::error::AnomalyCategory::Forbidden, "a wait on the keepers is no matter of rights");
            }
        }
    }
}

/// A restore as one register read holds it, with what an earlier attempt of the same retry recorded. A log without scoped
/// heads has no claim.
struct HeldRestore<'a> {
    base: Versioned<Head>,
    working: Versioned<Head>,
    claim: Option<rtdb_log::scoped_head::RestoreClaim<'a>>,
    saved: Option<SavedRestore>,
    /// `None` where the caller judged no standing, which keeps the one of the parked base.
    standing: Option<JudgedStanding>,
}

/// Where a restore record goes over its parked base.
struct Placed {
    scope: RestoreScopeChange,
    epoch: AppendAuthority,
    at: Lsn,
    /// The standing of the restored head, where it is not the standing of the parked base.
    standing: Option<bytes::Bytes>,
}

impl Placed {
    fn over(base: &Versioned<Head>, scope: RestoreScopeChange, standing: Option<bytes::Bytes>) -> Result<Self> {
        rtdb_log::head_annex::HeadAnnex::decode(&base.annex).ok_or_else(|| log_anomaly(Refusal::Corrupted))?;
        let scope = RestoreScopeChange { successor_epoch: successor_epoch(base.version)?, ..scope };
        let epoch = AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?;
        let at = next(base.value.recorded())?;
        Ok(Self { scope, epoch, at, standing })
    }
}

/// A record folded into this writer's head, and what exposing it needs once it is committed.
enum Prepared {
    Rewind(PreparedRewind),
    Stamp(PreparedStamp),
}

struct PreparedRewind {
    placed: Placed,
    admission: ParkAdmission,
    parked: rtdb_fold_persisted::durable_roots::RootRef,
    accepted: bytes::Bytes,
    restore_opening: RestoredRecordOpening,
    digest: [u8; 32],
    custody_edep: Option<u64>,
    erased: rtdb_fold_core::erasure::LedgerMark,
}

/// A rewind folded into this writer's head, with the receipt that says it is decided. Whoever parks and exposes it needs
/// nothing else, so the first writer and every later one do the rest alike.
struct DecidedRewind {
    placed: Placed,
    admission: ParkAdmission,
    parked: rtdb_fold_persisted::durable_roots::RootRef,
    recorded: RecordedRestore,
    sealed_restore: SealedRestore,
    segment: SegmentRef,
    end: rtdb_log::KeptEnd,
}

struct PreparedStamp {
    placed: Placed,
    admission: ParkAdmission,
    parked: Option<rtdb_fold_persisted::durable_roots::RootRef>,
    cold: ColdRoot,
    /// The newest masking record of the parked base. A stamp masks nothing.
    last_masking: Lsn,
    cut: Version,
    time: Option<Timestamp>,
    accepted: bytes::Bytes,
    digest: [u8; 32],
}

impl super::WriterCore {
    /// Finishes what the newest restore and the last floor raise of this log owe outside it, when the writer that appended
    /// them stopped, or failed, first. Every part may run again.
    pub(super) async fn settle_last_restore(&self, writer_epoch: AppendAuthority) -> Result<()> {
        self.publish_owed_restore(writer_epoch).await?;
        self.end_unreadable_answers().await
    }

    /// Publishes the newest restore the head does not name. The next restore names this one, so without it the head admits
    /// no later restore either.
    async fn publish_owed_restore(&self, writer_epoch: AppendAuthority) -> Result<()> {
        let Some(seat) = self.db_log.seat() else { return Ok(()) };
        if seat.log.scoped_heads().is_none() { return Ok(()); }
        let observed = seat.log.observe_head().await.map_err(log_anomaly)?;
        match self.last_restore_debt(&observed)? {
            RestoreDebt::Settled => Ok(()),
            RestoreDebt::Newest => {
                let state = self.require_prefix()?;
                let newest = state.transactions.head().meta.restores().last().ok_or_else(invalid_restore)?.at;
                self.publish_last_restore(writer_epoch, state.stream.own_lsn(Version(newest))?, None).await
            }
            RestoreDebt::Diverged => Err(invalid_restore()),
        }
    }

    /// Compares the restores this writer folded with those of a head it still owns. A successor may already have
    /// restored again, and that head says nothing about this writer's log.
    fn last_restore_debt(&self, observed: &HeadObservation) -> Result<RestoreDebt> {
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        if seat.names_owned(observed).is_none() { return Err(rtdb_log::no_writer()); }
        let folded = self.require_prefix()?.transactions.head().meta.restores().last()
            .map(|restore| (restore.previous_marker, restore.at));
        let held = observed.last_restore(&seat.log.db)?.map(|last| last.marker_version().0);
        Ok(restore_debt(held, folded))
    }

    /// Log records may be let go only while the head holds the newest folded restore: its evidence can be rebuilt from
    /// nothing but its record.
    pub(super) fn require_settled_restore(&self, observed: &HeadObservation) -> Result<()> {
        if restore_step::owes_none(self.db_log.seat().map(|seat| seat.log.scoped_heads().is_some())) { return Ok(()); }
        match self.last_restore_debt(observed)? {
            RestoreDebt::Settled => Ok(()),
            RestoreDebt::Newest | RestoreDebt::Diverged => Err(invalid_restore()),
        }
    }

    /// Ends the answers held for a reader at a cut the log has since undone, or raised its floor past.
    pub(super) async fn end_unreadable_answers(&self) -> Result<()> {
        let meta = Arc::clone(&self.require_prefix()?.transactions.head().meta);
        let restored = meta.newest_incarnation();
        let raised = match (meta.raised_floor(), self.db_log.seat()) {
            (Some(raised), Some(seat)) => record_step::first_kept(raised.position, super::flush::history_floor_in_force(&seat.log).await?),
            _ => 0,
        };
        let floor = plan_step::unreadable_answer_floor(restored, raised);
        if !restore_step::ends_answers(floor) { return Ok(()); }
        self.raise_answer_floor(floor).await
    }

    /// Ends the answers held at a cut that the history floor `in_force` has passed and that this head refuses to read.
    ///
    /// The floor in force can lead the head's read floor, and a guard is judged at the read floor. An answer that ended
    /// between the two could make a repeat refuse while an earlier send of the same request still applies. So an answer
    /// ends only when the judge already refuses its cut, and the read floor never falls: once a repeat is refused, no
    /// other send of that request applies either. A recorded request is answered from its receipt, which needs no answer.
    pub(super) async fn end_passed_answers(&self, in_force: u64) -> Result<()> {
        let head = self.require_prefix()?.transactions.head().clone();
        let readable = head.catalog().fold().read_floor();
        if !plan_step::passed_answers_due(in_force, readable == Timestamp::MIN) { return Ok(()); }
        let first = first_surviving_version_at_or_after(&head, &self.buffers, readable).await?
            .unwrap_or(head.cut().basis.version());
        self.raise_answer_floor(in_force.min(first.0)).await
    }

    /// Ends the answers held at a cut that a commit replaced more than [`ANSWER_LIFETIME`] ago, by the keepers' time. An
    /// answer that was read at the head lasts at least that long, however old the head was, because only the batch after a
    /// cut can end it. A control record has no time of its own and ends none.
    pub(super) async fn end_lapsed_answers(&self) -> Result<()> {
        let now = self.keeper_time_source().ok_or_else(rtdb_log::no_writer)?.witness().await?.lower();
        let lapsed = now.before_at_the_earliest(ANSWER_LIFETIME.as_micros() as u64);
        let head = self.require_prefix()?.transactions.head().clone();
        let current = retention_version_at(&head, &self.buffers, lapsed).await?;
        let time = surviving_data_time(&head, &self.buffers, current).await?.map(|time| time.0);
        let Some(time) = record_step::lapsed(time, lapsed.0).map(Timestamp) else { return Ok(()) };
        self.raise_answer_floor(record_step::first_kept(
            batch_written_at(&head, &self.buffers, time).await?.0, current.0,
        )).await
    }

    /// Judges no guard with an answer below `floor` from here on, and then ends those answers. In the other order a repeat
    /// could find its answer gone while an earlier send still commits with it.
    pub(in crate::pipeline) async fn raise_answer_floor(&self, floor: u64) -> Result<()> {
        self.answer_floor.raise(floor);
        rtdb_reclaim_ledger::collection::CollectionRecords::new(&self.store)
            .raise_held_answer_floor(self.options.database, floor).await
    }

    /// Finishes a restore whose record this writer just made durable, through the steps a starting or recovering writer
    /// takes for an interrupted one.
    async fn finish_restore(
        &mut self, writer_epoch: AppendAuthority, at: Lsn, opening: Option<RestoredRecordOpening>,
    ) -> Result<()> {
        self.publish_last_restore(writer_epoch, at, opening).await?;
        self.end_unreadable_answers().await?;
        self.flush_read().register_roots(writer_epoch, None).await?;
        if let Some(seat) = self.db_log.seat() {
            self.arm_recovered_wakeup_conversions(&seat.log).await?;
        }
        self.bound_reclaim.restart();
        self.bound_seed.restart();
        self.open_automatic_expiry().await
    }

    /// Records the restore at `at` in the retained index, then in the head. An interrupted attempt keeps its bytes.
    async fn publish_last_restore(
        &self, writer_epoch: AppendAuthority, at: Lsn, opening: Option<RestoredRecordOpening>,
    ) -> Result<()> {
        let log = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log.clone();
        let (domain, database) = (&self.options.domain, self.options.database);
        let kept = receipt_seals::restore_opening(
            self.store.as_ref(), domain, &log.db, at, log.facts(), log.verifier.now().replication(),
        ).await?;
        let restore = match kept {
            Some(kept) => kept,
            None => self.sealed_restore(&log, at, opening).await?,
        };
        restore.verify(&log.db, log.facts())?;
        let publication = self.flush_read().publications_under(writer_epoch)?.publication();
        let restore = receipt_seals::keep_restore_opening(
            publication.store.as_ref(), domain, database, restore, log.facts(), log.verifier.now().replication(),
        ).await?;
        restore.verify(&log.db, log.facts())?;
        publication.keys.publish().await?;
        if let Some(registers) = log.scoped_heads() {
            registers.publish_last_restore(&log.db, &restore).await?;
        }
        Ok(())
    }

    async fn sealed_restore(
        &self, log: &DatabaseLog, at: Lsn, opening: Option<RestoredRecordOpening>,
    ) -> Result<SealedRestore> {
        let (segment, segment_end) = log.segment_holding(at).await.map_err(log_anomaly)?
            .into_segment_or_loss()?.ok_or_else(invalid_restore)?;
        let selected = log.acknowledged_frame(&segment, at, segment_end).await?
            .into_option_or_loss()?
            .ok_or_else(|| log_anomaly(Refusal::Unreachable).with_prior_use_unknown())?;
        let opening = match opening {
            Some(opening) => opening,
            None => {
                let page = log.segments().read(&segment, at, 1).await.map_err(log_anomaly)?;
                self.db_log.open_restore_opening(&page, at, &segment).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?
            }
        };
        Ok(SealedRestore { sealed: selected.witness, frame: selected.frame, opening })
    }
}

/// The standing that the restored head puts in the place of the one of `base`. An annex write moves a parked head without a
/// seal, and the claim admits such a base. Nobody writes the base once it is hidden, so an act that landed after the order was
/// judged is seen here.
async fn restored_standing(
    log: &DatabaseLog, base: &Versioned<Head>, judged: Option<JudgedStanding>,
) -> Result<Option<bytes::Bytes>> {
    match judged {
        Some(JudgedStanding { found, next }) => {
            if log.control_annex(base).await.map_err(log_anomaly)? != found { return Err(head_moved()); }
            Ok(next)
        }
        None => Ok(None),
    }
}

impl Forks<'_> {

    /// Restores this database in place to system time `time` in its restorable range. A database of more than one shard restores

    ///
    /// The writer flushes and publishes its head and then appends `Restored`: from that record on, every batch after
    /// `time` reads as never written, at the head and in any as-of read between `time` and the restore, and writes go
    /// on above it. Erases are never undone, and its erase job keeps reaching its descendants.
    /// It is an append under the writer's own turn, with no seal: a writer whose segment is fenced is refused before any
    /// effect, and it holds the database for the whole restore, so no write interleaves with it. To park the database
    /// afterwards, the caller runs `restore_to`, then [`crate::SeatLifecycle::park_cold`], then [`crate::SeatLifecycle::seal_parked`].
    /// A parked database restores with [`Forks::restore_cold`] instead.
    /// Refuses `rtdb/history-window` below [`ForkHistory::restorable_range`] and `rtdb/restore-unflushed`
    /// (Busy) when rows remain above the flushed head.
    ///
    /// The call takes no retry key, so a repeated call is a second restore. Where `time` is the recorded time of the first
    /// cap, it writes a second marker and takes back every write made since the first. At a later time below the first
    /// marker it is refused `cut-undone`. A caller that does not know how its call ended reads the newest restore first.
    pub async fn restore_to(&mut self, time: Timestamp) -> Result<Restored> {
        // §2.10-H.19 G10, U13: the restore holds `HOLD(lineage)` from before its first read to after its last write.
        let party = self.database.take_restore_hold_party().await?;
        let restored = self.restore_under_party(time).await;
        party.release().await;
        restored
    }

    /// The sections of the record of an awake `restore`: what it undoes, the census over it and the staged rows that it lets go.
    async fn awake_sections<K>(
        &self, writer_epoch: AppendAuthority, at_lsn: Lsn, restore: &Restore<K>, time: Timestamp, stored_census: &super::StoredCensus,
    ) -> Result<rtdb_history::Entry> {
        let (position, at_version) = (restore.position, Version(restore.at));
        let restored_section = rtdb_history::lineage::Restored {
            cap: restore.cap.0, position: Version(position), at: rtdb_value::coord::Lsn(restore.through), root: restore.root, kept: None, scope_change: None,
            marker_commit_micros: time.0,
            previous_marker: restore.previous_marker.map(Version),
        };
        let census_section = rtdb_fold_persisted::sections::CensusSnapshot::base(stored_census.digest);
        let mut sections = vec![
            rtdb_value::schema::Framed::encode(&restored_section)?,
            rtdb_value::schema::Framed::encode(&census_section)?,
        ];
        if let Some(edit) = self.database.prepare_restore_staging_release(writer_epoch, at_lsn, at_version.0, position, time).await? {
            sections.push(rtdb_value::schema::Framed::encode(&edit)?);
        }
        rtdb_history::Entry::new(sections)
    }

    async fn restore_under_party(&mut self, time: Timestamp) -> Result<Restored> {
        self.database.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        // SHARD-v2 R60 §4: a database of more than one shard restores across every owner, through its shard runtime. One woken at
        // N = 1 after merging every owner back keeps only the trail of its `Place`s and the masks of its merges, and restores its own
        // root as any database of one shard does (R60 P1 §8).
        Box::pin(async move {
            self.database.refresh().await?;
            let writer_epoch = self.database.authority()?;
            let port = AwakePort { forks: &mut *self, asked: time, pin: None, recorded: None, point: None, floor: 0 };
            let Ok((found, port)) = drive(lent(rewind_run::begin(false), port), |(ask, mut port)| async move {
                let told = port.answer(ask).await.unwrap_or_else(rewind_run::Told::Failed);
                Ok::<_, Infallible>((told, port))
            }).await;
            // The pin holds the restored cut until the record is durable, so compaction, a floor raise and a trim honour it.
            let AwakePort { pin: _restore_pin, point, .. } = port;
            let position = match found.map_err(no_rewind)? {
                rewind_run::Point::Unchanged => {
                    let (registered, _) = self.local_retained_root(None).await?;
                    let (at, root) = registered.identity();
                    return Ok(Restored { cap: time, at: at.0, root });
                }
                rewind_run::Point::Back { position, .. } => position,
            };
            let point = point.ok_or_else(invalid_restore)?;
            let (through, root) = point.registered.identity();
            let previous_marker = point.head.meta.last_restore_marker();
            let at_lsn = self.database.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?.next;
            let at_version = self.database.require_prefix()?.stream.version(at_lsn)?;
            let previous = self.database.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?
                .pipeline.grant_predecessor_time();
            let time = assign_restore_commit(previous, self.database.census_moment().await?)?;
            let restore = Restore {
                position, cap: point.cap, marker_commit: Some(time), at: at_version.0, through: through.0, root,
                kept: None, scope_change: None,
                previous_marker: previous_marker.map(|marker| marker.0),
            };
            let census = self.database.erasure().masked(&point.head)?
                .census_at_restore(&restore, time, &self.database.buffers, &self.database.options.memory).await?;
            let stored_census = self.database.persist_census_snapshot(writer_epoch, at_lsn, &census).await?;
            let sections = self.awake_sections(writer_epoch, at_lsn, &restore, time, &stored_census).await?;
            self.arm_restored_index_stages(Version(restore.position), restore.cap).await?;
            let rewind = match self.restored_deadlines(Version(restore.position), restore.cap, at_version, time).await? {
                Some(rewind) => {
                    let taken = self.restored_places(rewind.cut).await?;
                    Some((rewind, taken))
                }
                None => None,
            };
            let restore_opening = self.database.writes().append_restore(writer_epoch, sections, rewind).await?;
            self.claim_restore_census(at_version, &stored_census).await;
            self.settle_awake_restore(writer_epoch, at_lsn, restore_opening).await?;
            Ok(Restored { cap: point.cap, at: through.0, root })
        }).await
    }

    async fn settle_awake_restore(
        &mut self, writer_epoch: AppendAuthority, at_lsn: Lsn, restore_opening: Option<RestoredRecordOpening>,
    ) -> Result<()> {
        // The record is durable. A writer that cannot finish it decides nothing more until recovery does.
        if let Err(error) = self.database.finish_restore(writer_epoch, at_lsn, restore_opening).await {
            self.database.writes().recover_unsettled();
            return Err(error.with_prior_use_unknown());
        }
        if let Err(error) = self.report_restored_deadlines().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code.name,
                "The pool still holds timers of undone row deadlines; each finds its slot gone when it fires");
        }
        // Jobs planned at the root before the restore read its files uncapped, so the next root must name the caps.
        if let Err(error) = self.database.flush_writer().publish_catalog(writer_epoch).await {
            tracing::warn!(code = %error.code.name, "The publish after a restore did not finish; the next flush publishes the caps");
        }
        Ok(())
    }

    /// Claims the census of a restore. Where that fails the restore goes on, since the claim only keeps the census from reclaim.
    async fn claim_restore_census(&self, version: Version, stored_census: &super::StoredCensus) {
        if let Err(error) = self.database.claim_committed_census(version, stored_census).await {
            tracing::warn!(database = %self.database.options.database, code = %error.code.name,
                "Could not claim a restore census at its version");
        }
    }

    pub async fn restore_cold(&mut self, log: &DatabaseLog, time: Timestamp, expected: HeadVersion) -> Result<(Versioned<Head>, Restored)> {
        let retry_digest = Sha256::new().chain_update(b"rtdb.restore-cold/time")
            .chain_update(expected.0.to_be_bytes()).chain_update(time.0.to_be_bytes()).finalize().into();
        let observed = match log.scoped_heads() {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_anomaly)?;
        if restore_step::has_moved(observed.head.version.0, expected.0) { return Err(head_moved()); }
        let parked = self.open_restore_base(log, &observed.head).await?.ok_or_else(unrooted_restore)?;
        let to = self.database.fork_history().resolve_restore_time(log, &observed, time).await?;
        let scope = RestoreScopeChange {
            database: log.database().into_bytes(), retry_digest, predecessor_epoch: observed.writer_epoch.0,
            successor_epoch: successor_epoch(expected)?, pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(),
            cut_time_micros: None, proof: None, kept_database: None,
        };
        let (head, recorded) = self.restore_cold_cut(log, to, expected, scope, None, None).await?;
        Ok((head, Restored {
            cap: Timestamp(restore_step::shown_cap(recorded.map(|recorded| recorded.restore.cap.0), time.0)),
            at: parked.root_publish.through.0, root: parked.root_publish.root,
        }))
    }

    /// A refusal that may have applied by [`Anomaly::effect`] is the only one that can leave the record of this restore. Every
    /// other one says that this attempt recorded nothing and never will.
    ///
    /// The private segment's only batch is the restore record. A retry fences the segment, then reads back any record
    /// the fence recovered. The cut proof and the Exact marker are durable before the successor becomes visible.
    /// `standing` is what the caller judged, and what the write that shows the restored head puts in its place. A base that
    /// another act suspended, resumed or marked since is not restored. Whoever finishes the restore later must name the same
    /// standing, so it may follow from nothing but the parked base.
    pub async fn restore_cold_cut(
        &mut self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange,
        custody_edep: Option<u64>, standing: Option<JudgedStanding>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        // §2.10-H.19 G10: a parked issuer's restore takes `HOLD(lineage)` as an awake one's does.
        let party = self.database.take_restore_hold_party().await?;
        let restored = Box::pin(self.restore_private(log, to, expected, scope, custody_edep, standing)).await;
        party.release().await;
        restored
    }

    /// Ends the restore another caller left pending on the parked head, so that this caller can use the head. A restore whose
    /// segment is fenced empty is over, and the head is back at its parked base. One whose record is committed is decided:
    /// its exposure is finished here, and nobody is asked again whether it may happen. Whatever may refuse a restore
    /// therefore stands before its record.
    ///
    /// A rewind whose receipt is stored is finished from the receipt and the parked base, and its private segment may have lost
    /// every keeper. So is the release of one that was given up. Every other restore needs the fence of its segment.
    ///
    /// Answers the rewind this call finished. The timers of the restored head stand before that head is public. Its caller
    /// withdraws those that the restore undid, as the first caller did.
    pub async fn settle_standing_restore(&mut self, log: &DatabaseLog, standing: Option<JudgedStanding>) -> Result<Option<RecordedRestore>> {
        let Some(retry) = log.standing_retry().await? else { return Ok(None) };
        let history = self.database.fork_history();
        let decided = path_step::decided(StoredReceipt::word(history.stored_receipt(retry).await?.as_ref()));
        let Some(committed) = log.end_unrecorded_restore(decided.then_some(retry)).await? else { return Ok(None) };
        let party = self.database.take_restore_hold_party().await?;
        let finished = Box::pin(self.finish_committed_restore(log, committed, standing)).await;
        party.release().await;
        finished
    }

    /// Gives up the restore that hides the head, whose own segment lost its keepers under the operator's `evidence`. The head
    /// returns to its parked base, which no keeper is needed to read. `false` when a settlement needs no such word.
    ///
    /// Only what the loss made unreachable goes: the restore's record, and nothing else was in that segment. A restore whose
    /// receipt is stored is decided and is refused here, because evidence of its record already lies in the bucket under
    /// positions that the next writer would use again. The receipt of a retry is written once and before that evidence, so
    /// the word that the restore was given up takes that place first, and a writer of the restore that still runs stops
    /// there. The retry then answers [`crate::errors::RESTORE_GIVEN_UP`].
    ///
    /// No erase is settled here. One that waited for the hidden head stays owed and reads the parked base when it asks again.
    pub async fn give_up_lost_restore(&mut self, log: &DatabaseLog, evidence: &logkeeper_contract::LossEvidence) -> Result<bool> {
        GiveUpPort::run(GiveUpPort { forks: self, log, by: GivenUpBy::Loss(evidence), base: None, lost: None }).await
    }

    /// Gives up the restore `retry`, which was refused for good and hides no head. Every repeat then answers
    /// [`crate::errors::RESTORE_GIVEN_UP`]. The word takes the place of the receipt, which is written once and before a restored
    /// head is shown. So an attempt that still runs under the same key shows nothing, and whoever settles its mark returns the
    /// head to its base. An attempt that stored its receipt first keeps it, and this call fails.
    ///
    /// `false` where a restore hides the head, where the head is not parked, or without scoped heads. Nothing is written then.
    pub async fn give_up_refused_restore(&mut self, log: &DatabaseLog, retry: [u8; 32]) -> Result<bool> {
        GiveUpPort::run(GiveUpPort { forks: self, log, by: GivenUpBy::Refusal(retry), base: None, lost: None }).await
    }

    /// Stores the word that `retry` was given up where its receipt would stand. `base` is the parked head it would replace.
    async fn store_given_up(&mut self, log: &DatabaseLog, base: &Versioned<Head>, retry: [u8; 32]) -> Result<()> {
        let Ok((stored, _)) = drive(lent(word_run::begin(), WordPort { forks: self, log, base, retry, publication: None }),
            |(ask, mut port)| async move {
                let told = port.answer(ask).await.unwrap_or_else(word_run::Told::Failed);
                Ok::<_, Infallible>((told, port))
            }).await;
        stored.map_err(|refusal| match refusal {
            word_run::Refusal::Failed(error) => error,
            word_run::Refusal::Decided => Anomaly::from_code(crate::errors::RESTORE_EVIDENCE,
                "The restore has its receipt in the bucket, so it is decided and nobody gives it up. \
                 A rewind is finished from that receipt without its keepers. A stamp still needs them"),
            word_run::Refusal::Stray => invalid_restore(),
        })
    }

    async fn finish_committed_restore(
        &mut self, log: &DatabaseLog, committed: rtdb_log::CommittedRestore<'_>, standing: Option<JudgedStanding>,
    ) -> Result<Option<RecordedRestore>> {
        if self.database.seat.phase.writer().is_some() {
            return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE, "An awake writer restores with restore_to"));
        }
        self.database.check_quarantine(log).await?;
        let stored = self.database.fork_history().stored_receipt(committed.retry).await?;
        let left = path_step::left(StoredReceipt::word(stored.as_ref()), committed.working.value.segment().is_some());
        let saved = match stored {
            Some(StoredReceipt::GivenUp) => {
                committed.finish_giving_up().await?;
                return Ok(None);
            }
            Some(StoredReceipt::Saved(saved)) => Some(saved),
            None => None,
        };
        let rtdb_log::CommittedRestore { retry, predecessor_epoch, base, working, claim, .. } = committed;
        // The record names the target, the times and the kept fork. The exposure compares the rest with it.
        let scope = committed_scope(log, retry, predecessor_epoch, base.version)?;
        let (to, custody_edep) = match (left, &saved) {
            (LeftOrder::Rewind, Some(SavedRestore::Rewind(recorded))) => (TerminalCut { position: recorded.restore.position, time_micros: None }, None),
            // Its head is parked, and its exposure compares only the epochs.
            (LeftOrder::ParkedStamp, Some(SavedRestore::Stamp(recorded))) => (TerminalCut { position: recorded.at, time_micros: None }, None),
            (LeftOrder::Record, _) => {
                let segment = working.value.segment().ok_or_else(invalid_restore)?;
                let private = log.for_restore(&claim).map_err(log_anomaly)?;
                self.committed_order(&private, &base, &segment).await?
            }
            _ => return Err(invalid_restore()),
        };
        let held = HeldRestore { base, working, claim: Some(claim), saved, standing };
        self.restore_held(log, held, to, scope, custody_edep).await.map(|(_, recorded)| recorded)
    }

    /// The order a committed record carries: the cut, and the custody dependency of a stamp.
    async fn committed_order(
        &mut self, log: &DatabaseLog, base: &Versioned<Head>, segment: &SegmentRef,
    ) -> Result<(TerminalCut, Option<u64>)> {
        use rtdb_fold_persisted::history::custody_edep::EdepHeadRestore;
        use rtdb_history::lineage::Restored as RestoredSection;
        use rtdb_value::schema::Schema as _;

        self.open_restore_base(log, base).await?;
        let at = next(base.value.recorded())?;
        let page = committed_record(log, segment, at).await?;
        let db_log = &self.database.db_log;
        let accepted = db_log.open_frame(&page, at, segment).await
            .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
        let DecodedEntry { entry, .. } = db_log.decode_charged(at, &accepted)?;
        if let Some((marker, dependency)) = EdepHeadRestore::read(&entry.sections)? {
            return Ok((TerminalCut { position: marker.cut.0, time_micros: None }, Some(dependency)));
        }
        let restored = entry.sections.section(RestoredSection::NAME).ok_or_else(invalid_restore)?;
        let RestoredSection { position, .. } = restored.decode()?;
        Ok((TerminalCut { position: position.0, time_micros: None }, None))
    }

    async fn restore_private(
        &mut self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange,
        custody_edep: Option<u64>, standing: Option<JudgedStanding>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        self.require_private_scope(log, &scope)?;
        self.database.check_quarantine(log).await?;
        let retry = scope.retry_digest;
        let saved = self.database.fork_history().saved_restore(retry).await?;
        let (base, working, claim) = if let Some(registers) = log.scoped_heads() {
            let pending = registers.restore_state(&log.db, retry, scope.predecessor_epoch).await.map_err(log_anomaly)?;
            let (base, working, claim) = match (path_step::enter(pending.is_some(), saved.is_some()), pending) {
                (Entry::Pending, Some(heads)) => heads,
                (Entry::Recorded, _) => return self.shown_restore(log, saved.ok_or_else(invalid_restore)?).await
                    .map_err(Anomaly::with_prior_use_unknown),
                (Entry::Pending | Entry::Fresh, _) => {
                    self.settle_restore_base(log, &log.head().await.map_err(log_anomaly)?).await?;
                    self.begin_restore(log, registers, expected, retry, scope.predecessor_epoch).await?
                }
            };
            (base, working, Some(claim))
        } else {
            if let Some(saved) = saved {
                return self.shown_restore(log, saved).await.map_err(Anomaly::with_prior_use_unknown);
            }
            let head = log.head().await.map_err(log_anomaly)?;
            if !evidence_step::unmoved(head.version.0, expected.0) { return Err(head_moved()); }
            self.settle_restore_base(log, &head).await?;
            (head.clone(), head, None)
        };
        self.restore_held(log, HeldRestore { base, working, claim, saved, standing }, to, scope, custody_edep).await
    }

    /// Refuses a restore over a hidden head that an awake writer, another database or an unhidden pool asks for.
    fn require_private_scope(&self, log: &DatabaseLog, scope: &RestoreScopeChange) -> Result<()> {
        if self.database.seat.phase.writer().is_some() {
            return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE, "An awake writer restores with restore_to"));
        }
        if !plan_step::private_scope_valid(
            scope.database == log.database().into_bytes(),
            scope.pool == log.db.pool.name.as_str(),
            scope.cell == log.db.cell.as_str(),
        ) {
            return Err(invalid_restore());
        }
        // The restored deadlines reach the pool and the head in one order only while the claim hides the head. A log
        // without scoped heads has no claim, so a database whose deadlines fire in a pool never restores over one.
        if log.scoped_heads().is_none() && self.database.options.due_reporter.is_some() {
            return Err(log_anomaly(Refusal::InvalidBasis));
        }
        Ok(())
    }

    /// Hides the parked head for this restore. Its due is armed after the head was read and before the mark, and that order
    /// makes every mark that lands have a due that still stands ([`rtdb_log::scoped_head::UnmarkedBase`]). So a restore whose
    /// process stops is finished or taken back without anybody asking.
    async fn begin_restore<'a>(
        &self, log: &DatabaseLog, registers: &'a rtdb_log::scoped_head::ScopedHeadRegisters, expected: HeadVersion,
        retry: [u8; 32], predecessor_epoch: u64,
    ) -> Result<rtdb_log::scoped_head::BegunRestore<'a>> {
        let port = MarkPort {
            options: &self.database.options, registers, log, expected, retry, predecessor_epoch, base: None, begun: None,
        };
        let Ok((end, port)) = drive(lent(mark_run::begin(MARK_ROUNDS), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(mark_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| match refusal {
            mark_run::Refusal::Failed(error) => error,
            mark_run::Refusal::Busy => log_anomaly(Refusal::Busy),
            mark_run::Refusal::Stray => invalid_restore(),
        })?;
        port.begun.ok_or_else(invalid_restore)
    }

    /// The answer to a restore whose receipt is stored and whose mark is gone: the head as it is now. A receipt that no head
    /// showed is refused. The receipt says that the record is committed, so the caller marks every refusal.
    async fn shown_restore(
        &mut self, log: &DatabaseLog, saved: SavedRestore,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let observed = log.observe_head().await.map_err(log_anomaly)?;
        let shown = match &saved {
            SavedRestore::Rewind(recorded) => recorded.shown_by(log, &observed)?,
            SavedRestore::Stamp(recorded) => recorded.shown_by(&observed),
        };
        if !shown {
            return Err(Anomaly::from_code(
                crate::errors::RESTORE_EVIDENCE, "The head does not show the restore that this key recorded; a new order needs a new key",
            ));
        }
        Ok((observed.into_head(), saved.into_rewind()))
    }

    /// A restore whose claim is held, from its working head to its exposure. Once the record is committed, every error says
    /// that the restore may have been applied: this caller's retry finishes it, or a later act on the database does.
    async fn restore_held(
        &mut self, log: &DatabaseLog, held: HeldRestore<'_>, to: TerminalCut, scope: RestoreScopeChange,
        custody_edep: Option<u64>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let HeldRestore { base, working, claim, saved, standing } = held;
        let ordinary_log = log;
        let bound = claim.as_ref().map(|held| log.for_restore(held)).transpose().map_err(log_anomaly)?;
        let log = bound.as_ref().unwrap_or(ordinary_log);
        let resume = path_step::resume(Hidden {
            base: base.version.0, working: working.version.0, parked: matches!(working.value, Head::Sealed { .. }),
            word: SavedRestore::word(saved.as_ref()),
        });
        // The record is committed and parked. Busy from a partial keeper
        // protection batch resumes here with the same receipt and Park.
        // Leave the attempt standing and bound each call to one exposure.
        if let Resume::Show = resume {
            return self.expose_parked_restore(log, base, working, to, scope, saved).await
                .map_err(Anomaly::with_prior_use_unknown);
        }

        if let (Resume::FromReceipt, Some(SavedRestore::Rewind(recorded))) = (resume, saved) {
            return self.finish_from_receipt((ordinary_log, log), &base, working, *recorded, to, scope, standing).await
                .map_err(Anomaly::with_prior_use_unknown);
        }

        let mut attempt = RestoreAttempt::new(log, claim.as_ref(), working);
        let unsent = self.prepare_restore(log, &mut attempt, &base, to, scope, custody_edep, standing).await;
        let Some((landed, prepared)) = attempt.finish(unsent).await? else { return Ok((base, None)) };
        self.expose_landed_restore((ordinary_log, log), &base, landed, prepared).await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// Exposes a restore whose private head is parked already.
    async fn expose_parked_restore(
        &mut self, log: &DatabaseLog, base: Versioned<Head>, working: Versioned<Head>, to: TerminalCut, scope: RestoreScopeChange,
        saved: Option<SavedRestore>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let retry = scope.retry_digest;
        // The private park already wrote the standing.
        let Placed { scope, epoch, at, .. } = Placed::over(&base, scope, None)?;
        let admission = self.admit_restored_head(log, epoch, at).await?;
        let recorded = match saved {
            Some(SavedRestore::Stamp(recorded)) => {
                if recorded.publication_epoch != scope.successor_epoch || recorded.serving_epoch != scope.predecessor_epoch {
                    return Err(invalid_restore());
                }
                self.expose_stamped_head(log, epoch, &working, &recorded, admission, None).await?;
                return Ok((working, None));
            }
            Some(SavedRestore::Rewind(recorded)) => *recorded,
            // The writer of the restore can store its receipt after this caller looked for it.
            None => self.database.fork_history().recorded_restore(retry).await?.ok_or_else(invalid_restore)?,
        };
        let bound = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        if !matches_restore(&scope, to, recorded.restore.position, bound) { return Err(invalid_restore()); }
        self.expose_restore(log, epoch, &working, &recorded, admission, None).await?;
        Ok((working, Some(recorded)))
    }

    /// Finishes a rewind from its receipt. The receipt is stored only once the fence closed the private segment over the
    /// record, so it decides the rewind, and it holds everything of the record that the parked base does not give. No keeper of
    /// that segment is asked. It makes no difference which writer stopped, or where.
    ///
    /// The erases are read again. The receipt names those that its writer applied, and a reading that does not reach each of
    /// them is refused, so nothing that the restore left out comes back. One entered since then is applied as well.
    #[allow(clippy::too_many_arguments)]
    async fn finish_from_receipt(
        &mut self, (ordinary_log, log): (&DatabaseLog, &DatabaseLog), base: &Versioned<Head>, working: Versioned<Head>,
        recorded: RecordedRestore, to: TerminalCut, scope: RestoreScopeChange, standing: Option<JudgedStanding>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let standing = restored_standing(log, base, standing).await?;
        let placed = Placed::over(base, scope, standing)?;
        let (epoch, at) = (placed.epoch, placed.at);
        let restore = &recorded.restore;
        let bound = restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        if !matches_restore(&placed.scope, to, restore.position, bound) { return Err(invalid_restore()); }
        let parked = self.open_restore_base(log, base).await?.ok_or_else(invalid_restore)?;
        let admission = self.admit_restored_head(log, epoch, at).await?;
        let segment = working.value.segment().ok_or_else(invalid_restore)?;
        let end = log.kept_end(&segment, parked.through, at, &recorded.end).ok_or_else(invalid_restore)?;
        let sealed_restore = SealedRestore::decode_with_replication(
            &recorded.sealed_restore, log.facts(), log.verifier.now().replication(),
        ).map_err(restore_proof_error)?;
        if sealed_restore.sealed.genesis != segment.genesis || sealed_restore.sealed.seal != Some(end.seal()) {
            return Err(invalid_restore());
        }
        self.database.erasure_work().refresh_ledgers_now().await?;
        let erases = self.database.erasure_reader.require_reading()?.mark().covers(&recorded.erased);
        let state = self.database.require_prefix()?;
        let version = state.stream.version(at)?;
        let previous_marker = state.transactions.head().meta.last_restore_marker().map(|marker| marker.0);
        let written = Over { at: restore.at, through: restore.through, previous: restore.previous_marker };
        let stands = Over { at: version.0, through: parked.root_publish.through.0, previous: previous_marker };
        match path_step::fit(written, stands, restore.root == parked.root_publish.root, erases) {
            Fit::Fits => {}
            Fit::ErasesMissing => return Err(Anomaly::from_code(crate::errors::RESTORE_EVIDENCE,
                "The erase ledgers read now miss an erase that this restore applied")),
            Fit::OtherBase => return Err(invalid_restore()),
        }
        let (sections, stored_census) = self.restore_sections(epoch, at, restore, &parked, recorded.custody_edep).await?;
        self.fold_from_receipt(at, WriterEpoch(placed.scope.successor_epoch), sections, &recorded).await?;
        self.claim_restore_census(version, &stored_census).await;
        let decided = DecidedRewind { placed, admission, parked, recorded, sealed_restore, segment, end };
        self.expose_decided_rewind((ordinary_log, log), base, working.version, decided).await
    }

    /// Folds the record of `recorded` again from its `sections`. This head then holds the very restore that the receipt names.
    async fn fold_from_receipt(
        &mut self, at: Lsn, epoch: WriterEpoch, sections: rtdb_history::Entry, recorded: &RecordedRestore,
    ) -> Result<()> {
        let mut entry = RecordSections::plain(sections)?.into_beacon(epoch);
        entry.coordinates = self.database.require_prefix()?.stream;
        // Nothing holds the record's bytes here, so the log is charged none and keeps no digest of them for a later read.
        let state = self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?;
        state.apply_log(&self.database.db_log, at, entry, 0).await?;
        state.index_frame(at, recorded.marker.frame_digest)?;
        if self.database.require_prefix()?.transactions.head().meta.restores().last() != Some(&recorded.restore) {
            return Err(invalid_restore());
        }
        Ok(())
    }

    /// Records, parks and exposes a restore whose record is committed. `ordinary_log` is the public view of the private `log`.
    async fn expose_landed_restore(
        &mut self, (ordinary_log, log): (&DatabaseLog, &DatabaseLog), base: &Versioned<Head>, landed: attempt::Landed,
        prepared: Prepared,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let rewind = match prepared {
            Prepared::Stamp(stamp) => return Ok((self.expose_appended_stamp(log, base, landed, stamp).await?, None)),
            Prepared::Rewind(rewind) => rewind,
        };
        let (hot, attempt::ClosedSegment { segment, chain: keeper_chain, certificate }) = landed;
        let PreparedRewind { placed, admission, parked, accepted, restore_opening, digest, custody_edep, erased } = rewind;
        let Some((end, seal)) = log.restored_end(&segment, parked.through, placed.at, keeper_chain).await.map_err(log_anomaly)? else {
            return Err(invalid_restore());
        };
        let end = log.keep_end(&segment, end, seal, certificate).ok_or_else(invalid_restore)?;
        let marker = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
        let frame_opening = rtdb_log::segment_log::commitment::StoredFrame::opening(&accepted)?;
        let sealed_batch = rtdb_log::sealed_frame::SealedFrames::open(marker.clone(), vec![frame_opening], log.verifier.now().replication())
            .map_err(restore_proof_error)?;
        let [frame_proof] = <[rtdb_log::sealed_frame::FrameProof; 1]>::try_from(sealed_batch.into_parts().1).map_err(|_| invalid_restore())?;
        let sealed_restore = rtdb_log::sealed_frame::SealedRestore {
            sealed: marker.clone(),
            frame: frame_proof,
            opening: restore_opening,
        };
        let restore = self.database.require_prefix()?.transactions.head().meta.restores().last().cloned()
            .ok_or_else(invalid_restore)?;
        let recorded = RecordedRestore {
            restore,
            marker: restore_seal(digest, marker)?,
            sealed_restore: sealed_restore.encode(log.facts())?,
            end: end.bytes(),
            custody_edep,
            erased,
        };
        let decided = DecidedRewind { placed, admission, parked, recorded, sealed_restore, segment, end };
        self.expose_decided_rewind((ordinary_log, log), base, hot.version, decided).await
    }

    /// Cuts the root of a folded rewind, stores its receipt and evidence, parks it and shows it. Each write is repeated by
    /// whoever finishes the rewind: a stored one is found or written with the same bytes, and the head moves by comparison, so
    /// one finisher shows it.
    async fn expose_decided_rewind(
        &mut self, (ordinary_log, log): (&DatabaseLog, &DatabaseLog), base: &Versioned<Head>, working: HeadVersion,
        decided: DecidedRewind,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let DecidedRewind {
            placed: Placed { scope, epoch, at, standing }, admission, parked, recorded, sealed_restore, segment, end,
        } = decided;
        let (retry, seal, digest) = (scope.retry_digest, end.seal(), recorded.marker.frame_digest);
        self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?.stand_on_restore(&segment, &seal)?;

        let chain = rtdb_tx::replay::published_chain(&parked.root_publish)
            .link(at.0, digest, rtdb_fold_core::digest::chain_link).ok_or_else(invalid_restore)?;
        // The restored root answers for the history the head it replaces held: the floor in force before the restore.
        let history_floor = RestorableFloor::from_head(base).map_err(log_anomaly)?.position;
        let lane = self.require_restorable_lane_history(log, base, Version(recorded.restore.position), history_floor).await?;
        let root = self.database.flush_writer().cut_root(epoch, at, chain, at, history_floor, lane, parked.owed.clone()).await?;
        let publication = self.database.flush_read().publications_under(epoch)?.publication();
        let port = ShowPort {
            forks: &*self, ordinary_log, log, base, working, epoch, at, publication, root: &root, segment: &segment, end: &end,
            retry, recorded: &recorded, sealed_restore: &sealed_restore, standing, admission: Some(admission),
            pack: None, deadlines: None, sealed: None, stored: None,
        };
        let Ok((shown, port)) = drive(lent(show_run::begin(log.scoped_heads().is_some()), port), |(ask, mut port)| async move {
            let told = port.act(ask).await.unwrap_or_else(show_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        shown.map_err(|refusal| match refusal {
            show_run::Refusal::Failed(error) => error,
            show_run::Refusal::Differs | show_run::Refusal::Stray => invalid_restore(),
        })?;
        let sealed = port.sealed.ok_or_else(invalid_restore)?;
        Ok((sealed, Some(recorded)))
    }

    /// Everything a restore does before its append. An error or a restore with nothing to do returns the head to its parked
    /// base, which [`RestoreAttempt::finish`] does for every one of them.
    async fn prepare_restore(
        &mut self, log: &DatabaseLog, attempt: &mut RestoreAttempt<'_>, base: &Versioned<Head>, to: TerminalCut,
        scope: RestoreScopeChange, custody_edep: Option<u64>, standing: Option<JudgedStanding>,
    ) -> Unsent<Prepared> {
        let ended: Result<RestoreStep<Prepared>> = async {
            // Before anything is recorded.
            let standing = restored_standing(log, base, standing).await?;
            let placed = Placed::over(base, scope, standing)?;
            let opened = self.open_restore_base(log, base).await?;
            // The register's own refusal would come once the record is committed and the head Cold, where every retry meets it.
            let admission = self.admit_restored_head(log, placed.epoch, placed.at).await?;
            let order = self.database.fork_history()
                .ordered_restore(Version(to.position), custody_edep.is_some(), opened.is_some())?;
            if order == RestoreOrder::Stamp && let Some(cover) = custody_edep {
                // A stamp undoes nothing, so it ends no suspension. Its park could not write another standing.
                if placed.standing.is_some() { return Err(invalid_restore()); }
                let (time, _) = self.database.fork_history().exact_restore_cut(log, to).await?;
                return self.prepare_stamp(log, attempt, base, opened, placed, admission, Version(to.position), time, cover).await;
            }
            let Some(parked) = opened else {
                self.database.fork_history().exact_restore_cut(log, to).await?;
                return if order == RestoreOrder::Nothing { Ok(RestoreStep::Unchanged) } else { Err(unrooted_restore()) };
            };
            self.prepare_rewind(log, attempt, base, parked, placed, admission, to, order, custody_edep).await
        }.await;
        Unsent::of(ended)
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_rewind(
        &mut self, log: &DatabaseLog, attempt: &mut RestoreAttempt<'_>, base: &Versioned<Head>,
        parked: rtdb_fold_persisted::durable_roots::RootRef, placed: Placed, admission: ParkAdmission, to: TerminalCut,
        order: RestoreOrder, custody_edep: Option<u64>,
    ) -> Result<RestoreStep<Prepared>> {
        let Placed { scope, epoch, at, .. } = &placed;
        let (epoch, at) = (*epoch, *at);
        let hold_gate = self.database.family_hold_gate(log.database(), scope.successor_epoch, parked.through)?;
        let recovered = attempt.recover(at, hold_gate.as_deref()).await?;
        let (pending_frame, accepted, restore_opening) = match &recovered {
            Some((attempt::ClosedSegment { segment, .. }, page)) => {
                // The receipt will name the erases read here. They are at least those that the record's writer applied.
                self.database.erasure_work().refresh_ledgers_now().await?;
                let db_log = &self.database.db_log;
                let accepted = db_log.open_frame(page, at, segment).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
                let opening = db_log.open_restore_opening(page, at, segment).await
                    .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
                (None, accepted, opening)
            },
            None => {
                let port = HiddenPort {
                    forks: &mut *self, log, base, working: attempt.working(), to, order, at, time: None, proof: None, floor: 0,
                };
                let Ok((found, port)) = drive(lent(rewind_run::begin(true), port), |(ask, mut port)| async move {
                    let told = port.answer(ask).await.unwrap_or_else(rewind_run::Told::Failed);
                    Ok::<_, Infallible>((told, port))
                }).await;
                let HiddenPort { time, proof, .. } = port;
                let position = match found.map_err(no_rewind)? {
                    rewind_run::Point::Unchanged => return Ok(RestoreStep::Unchanged),
                    rewind_run::Point::Back { position, .. } => position,
                };
                let proof = proof.ok_or_else(invalid_restore)?;
                let history = self.database.fork_history();
                let cap = if admit_step::looks_up_time(matches!(proof, RestoreCutProof::ForkBirth(_)), time.is_some()) {
                    history.restore_cap_time(Version(to.position)).await?
                } else {
                    time
                };
                let record_scope = RestoreScopeChange { cut_time_micros: time.map(|time| time.0), proof: Some(proof), ..scope.clone() };
                let cap_time = Timestamp(evidence_step::cap_time(cap.map(|time| time.0)));
                let version = self.database.require_prefix()?.stream.version(at)?;
                let erased = self.database.erasure_reader.require_reading()?.erasures().latest_inherited();
                let head = self.database.erasure().masked(self.database.require_prefix()?.transactions.head())?;
                let previous_marker = head.meta.last_restore_marker();
                let fence = match self.database.options.census_fence_reader.as_ref() {
                    Some(reader) => Some(reader.read(&Cell::new(log.db.cell.as_str()), Db(log.database())).await?),
                    None => None,
                };
                let fence = Timestamp(restore_step::fence_time(fence));
                let previous = head.meta.grant_predecessor(Some(head.cut().system_time), erased);
                let observed = rtdb_log::KeeperTime::new(log).witness().await?.upper()
                    .max(fence).max(head.meta.census_floor());
                let time = assign_restore_commit(previous, observed)?;
                let restore = Restore {
                    position, cap: cap_time, marker_commit: Some(time), at: version.0,
                    through: parked.root_publish.through.0, root: parked.root_publish.root,
                    kept: None, scope_change: Some(record_scope),
                    previous_marker: previous_marker.map(|marker| marker.0),
                };
                let (sections, stored_census) = self.restore_sections(epoch, at, &restore, &parked, custody_edep).await?;
                let mut entry = RecordSections::plain(sections)?.into_beacon(WriterEpoch(scope.successor_epoch));
                let segment = attempt.reserve(at).await?;
                let frame_log = self.restore_frame_log(log, &segment, entry.epoch);
                let frame = self.seal_restore_entry(&frame_log, at, &mut entry).await?;
                self.claim_restore_census(version, &stored_census).await;
                let restore_opening = frame.restore_opening.ok_or_else(invalid_restore)?;
                (Some(frame.record), frame.accepted, restore_opening)
            }
        };
        let expected_previous = self.database.require_prefix()?.transactions.head().meta.last_restore_marker();
        let DecodedEntry { entry, charge, digest, masking, .. } = self.database.db_log.decode_charged(at, &accepted)?;
        let Some(restored_section) = entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME) else {
            return Err(invalid_restore());
        };
        let rtdb_history::lineage::Restored { position, at: through, root, scope_change: Some(bound), kept: None, previous_marker, .. } = restored_section.decode()? else {
            return Err(invalid_restore());
        };
        if !plan_step::rewind_record_valid(
            masking,
            through == parked.root_publish.through,
            root == parked.root_publish.root,
            previous_marker == expected_previous,
        ) || !matches_restore(scope, to, position.0, &bound)
        {
            return Err(invalid_restore());
        }
        let custody_edep = entry.sections.decode_section::<rtdb_fold_persisted::history::custody_edep::CustodyEdep>()?
            .map(|dependency| dependency.0);
        let stored = rtdb_fold_core::digest::stored_frame_digest(&accepted);
        self.fold_restore_record(at, (entry, charge), (stored, digest)).await?;
        let erased = self.database.erasure_reader.require_reading()?.mark().clone();
        let prepared = Prepared::Rewind(PreparedRewind {
            placed, admission, parked, accepted, restore_opening, digest, custody_edep, erased,
        });
        handed(recovered, pending_frame, at, hold_gate, prepared)
    }

    /// The sections of the record of `restore` over `parked`. A finisher makes them again from the receipt, so its fold makes the
    /// change that the record made.
    async fn restore_sections(
        &self, epoch: AppendAuthority, at: Lsn, restore: &Restore, parked: &rtdb_fold_persisted::durable_roots::RootRef,
        custody_edep: Option<u64>,
    ) -> Result<(rtdb_history::Entry, super::StoredCensus)> {
        use rtdb_fold_persisted::history::custody_edep::CustodyEdep;
        use rtdb_value::schema::Framed;

        let time = restore.marker_commit.ok_or_else(invalid_restore)?;
        let head = self.database.erasure().masked(self.database.require_prefix()?.transactions.head())?;
        let record = rtdb_fold_persisted::history::RestoreRecord {
            position: restore.position, cap: restore.cap, marker_commit: restore.marker_commit,
            at: restore.at, through: restore.through, root: restore.root, kept: None,
            scope_change: restore.scope_change.clone(), previous_marker: restore.previous_marker,
        };
        let census = head.census_at_restore(&record, time, &self.database.buffers, &self.database.options.memory).await?;
        let stored_census = self.database.persist_census_snapshot(epoch, at, &census).await?;
        let mut sections = vec![
            Framed::encode(&rtdb_history::lineage::Restored {
                cap: restore.cap.0, position: Version(restore.position), at: parked.root_publish.through,
                root: parked.root_publish.root, kept: None, scope_change: restore.scope_change.clone(),
                marker_commit_micros: time.0, previous_marker: restore.previous_marker.map(Version),
            })?,
            Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot::base(stored_census.digest))?,
        ];
        if let Some(edit) = self.database.prepare_restore_staging_release(epoch, at, restore.at, restore.position, time).await? {
            sections.push(Framed::encode(&edit)?);
        }
        if let Some(cover) = custody_edep { sections.push(Framed::encode(&CustodyEdep(cover))?); }
        Ok((rtdb_history::Entry::new(sections)?, stored_census))
    }

    /// Drops the parked segment through the public head, before a claim gives the restore its private view. A claim can be
    /// cancelled back to this head, so nothing named through its view may destroy a key. Every claim follows this step.
    /// A register that would refuse the restored root refuses here, with the parked head and its segment in place.
    async fn settle_restore_base(&mut self, log: &DatabaseLog, base: &Versioned<Head>) -> Result<()> {
        if !plan_step::base_needs_settle(matches!(base.value, Head::Sealed { .. }), base.value.checkpoint().is_some()) { return Ok(()); }
        let epoch = AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?;
        self.admit_restored_head(log, epoch, next(base.value.recorded())?).await?;
        self.open_restore_base(log, base).await?;
        self.drop_parked_restore_segment(log, base).await
    }

    /// The register's permission for the head this restore seals under `epoch` at `at`, the record it adds to its parked base.
    async fn admit_restored_head(&self, log: &DatabaseLog, epoch: AppendAuthority, at: Lsn) -> Result<ParkAdmission> {
        rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref())
            .admit_park(log.database(), epoch, at.0).await
    }

    async fn drop_parked_restore_segment(&mut self, log: &DatabaseLog, base: &Versioned<Head>) -> Result<()> {
        let Some(checkpoint) = base.value.checkpoint() else { return Ok(()) };
        let port = ParkedDropPort { database: &*self.database, log, base, checkpoint, segment: None, gone: false, unclear: None };
        let Ok((end, port)) = drive(lent(parked_drop_run::begin(), port), |(ask, mut port)| async move {
            let told = port.act(ask).await.unwrap_or_else(parked_drop_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| undropped(refusal, port.unclear))
    }

    /// Folds the restore record before it is sent, so a record this head refuses never commits.
    pub(super) async fn fold_restore_record(
        &mut self, at: Lsn, (entry, charge): (SegmentEntry<Record>, u64), (stored, digest): ([u8; 32], [u8; 32]),
    ) -> Result<()> {
        let state = self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?;
        state.apply_log(&self.database.db_log, at, entry, charge).await?;
        state.read_back(stored, digest)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_stamp(
        &mut self, log: &DatabaseLog, attempt: &mut RestoreAttempt<'_>, base: &Versioned<Head>,
        parked: Option<rtdb_fold_persisted::durable_roots::RootRef>, placed: Placed, admission: ParkAdmission,
        cut: Version, time: Option<Timestamp>, cover: u64,
    ) -> Result<RestoreStep<Prepared>> {
        use rtdb_fold_persisted::history::custody_edep::EdepHeadRestore;

        let Placed { scope, epoch, at, .. } = &placed;
        let (epoch, at) = (*epoch, *at);
        let through = base.value.recorded();
        let image = self.database.options.parent_roots.image_of_head(&log.db, base).await?.ok_or_else(invalid_restore)?;
        let (cold, last_masking) = (image.decode()?, image.last_masking);
        let marker = EdepHeadRestore { cut, retry_digest: scope.retry_digest };
        let sections = marker.entry(cover.clone())?;
        let gate = self.database.family_hold_gate(log.database(), scope.successor_epoch, through)?;
        let recovered = attempt.recover(at, gate.as_deref()).await?;
        let (pending_frame, accepted) = if let Some((attempt::ClosedSegment { segment, .. }, page)) = &recovered {
            let accepted = self.database.db_log.open_frame(page, at, segment).await
                .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(invalid_restore)?;
            self.drop_parked_restore_segment(log, base).await?;
            (None, accepted)
        } else {
            let frame = self.fresh_stamp_frame(log, attempt, base, &placed, (&cold, parked.is_none()), sections).await?;
            (Some(frame.record), frame.accepted)
        };
        let DecodedEntry { entry, charge, digest, masking, .. } = self.database.db_log.decode_charged(at, &accepted)?;
        let marker_matches = restore_step::can_mark(masking, entry.record == Record::Beacon) && EdepHeadRestore::read(&entry.sections)? == Some((marker, cover));
        if !plan_step::stamp_record_valid(masking, entry.record == Record::Beacon, marker_matches) {
            return Err(invalid_restore());
        }
        let stored = rtdb_fold_core::digest::stored_frame_digest(&accepted);
        self.fold_restore_record(at, (entry, charge), (stored, digest)).await?;
        let prepared = Prepared::Stamp(PreparedStamp { placed, admission, parked, cold, last_masking, cut, time, accepted, digest });
        handed(recovered, pending_frame, at, gate, prepared)
    }

    /// Seals the record of a stamp over `cold` into the segment that `attempt` reserves. A database without a root of its own, which
    /// is `unwritten`, takes its birth in the same record.
    async fn fresh_stamp_frame(
        &mut self, log: &DatabaseLog, attempt: &mut RestoreAttempt<'_>, base: &Versioned<Head>, placed: &Placed,
        (cold, unwritten): (&ColdRoot, bool), sections: rtdb_history::Entry,
    ) -> Result<rtdb_log::segment_log::PreparedFrame> {
        let (epoch, at, successor) = (placed.epoch, placed.at, WriterEpoch(placed.scope.successor_epoch));
        let first = self.database.prepare_birth_append(cold, unwritten).await?;
        let stream = self.database.require_prefix()?.stream;
        self.drop_parked_restore_segment(log, base).await?;
        let segment = attempt.reserve(at).await?;
        let frame_log = self.restore_frame_log(log, &segment, successor);
        let Some(first) = first else {
            let mut entry = RecordSections::plain(sections)?.into_beacon(successor);
            return self.seal_restore_entry(&frame_log, at, &mut entry).await;
        };
        let (sections, stored_census) = self.stamped_birth_sections(&first, sections, epoch, at).await?;
        let mut entry = RecordSections::plain(sections)?.into_beacon(successor);
        let frame = frame_log.encode_genesis(at, stream, &mut entry, &first).await?;
        if let Some(birth) = &stored_census {
            self.database.claim_birth_census(at, birth).await?;
        }
        Ok(frame)
    }

    /// The `sections` of a stamp that is the first record of its database. A fork also names its admission and its birth census.
    async fn stamped_birth_sections(
        &mut self, first: &rtdb_tx::log_entry::GenesisAppend, sections: rtdb_history::Entry, epoch: AppendAuthority, at: Lsn,
    ) -> Result<(rtdb_history::Entry, Option<super::StoredBirthCensus>)> {
        if !matches!(first, rtdb_tx::log_entry::GenesisAppend::Forked { .. }) { return Ok((sections, None)); }
        let mut qualified = sections.sections().to_vec();
        if let Some(admission) = self.database.durable_transactions()?.head().meta.inherited_birth_admission()? {
            qualified.push(rtdb_value::schema::Framed::encode(&admission)?);
        }
        let stored_census = self.database.persist_birth_census(epoch, at).await?;
        qualified.extend(stored_census.as_ref().map(|birth| birth.section.clone()));
        Ok((rtdb_history::Entry::new(qualified)?, stored_census))
    }

    /// The chain that a stamp goes on from: that of the published root, else that of the imported birth, else a new one.
    fn stamped_chain(
        log: &DatabaseLog, parked: Option<&rtdb_fold_persisted::durable_roots::RootRef>, cold: &ColdRoot, through: Lsn,
    ) -> rtdb_tx::replay::FrameChain {
        match (parked, cold.imported()) {
            (Some(root), _) => rtdb_tx::replay::published_chain(&root.root_publish),
            (None, Some(imported)) => rtdb_tx::replay::published_chain(&imported.root_publish),
            (None, None) => rtdb_tx::replay::seeded_chain(log.database(), through),
        }
    }

    /// Parks and exposes the head whose stamp record is committed.
    async fn expose_appended_stamp(
        &mut self, log: &DatabaseLog, base: &Versioned<Head>, (hot, closed): attempt::Landed, stamp: PreparedStamp,
    ) -> Result<Versioned<Head>> {
        let attempt::ClosedSegment { segment, chain: keeper_chain, certificate } = closed;
        let PreparedStamp { placed: Placed { scope, epoch, at, .. }, admission, parked, cold, last_masking, cut, time, accepted, digest } = stamp;
        let Head::Sealed { cut: base_cut, .. } = &base.value else { return Err(invalid_restore()) };
        let through = base_cut.through;
        let basis = Self::stamped_chain(log, parked.as_ref(), &cold, through);
        let Some((end, seal)) = log.restored_end(&segment, through, at, keeper_chain).await.map_err(log_anomaly)? else {
            return Err(invalid_restore());
        };
        if VerifiedSeal::verify(&segment.genesis, &seal).is_err() { return Err(invalid_restore()); }
        self.database.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?.stand_on_restore(&segment, &seal)?;

        let chain = basis
            .link(at.0, digest, rtdb_fold_core::digest::chain_link).ok_or_else(invalid_restore)?;
        let floor = RestorableFloor::from_head(base).map_err(log_anomaly)?.position;
        let lane = self.require_restorable_lane_history(log, base, cut, floor).await?;
        let root = self.database.flush_writer().cut_root(
            epoch, at, chain, last_masking, floor, lane, cold.owed().to_vec(),
        ).await?;
        let publication = self.database.flush_read().publications_under(epoch)?.publication();
        let opening = rtdb_log::segment_log::commitment::StoredFrame::opening(&accepted)?;
        let recorded = RecordedHeadRestore {
            database: *log.database().as_bytes(), retry: scope.retry_digest, at: at.0,
            time_micros: time.map(|time| time.0), frame_digest: digest, publication_epoch: scope.successor_epoch,
            serving_epoch: scope.predecessor_epoch,
        };
        StampPort {
            forks: &*self, log, hot: &hot, epoch, publication, root: &root, segment: &segment, end, seal, certificate: Some(certificate), opening: &opening,
            recorded: &recorded, admission: Some(admission), sealed: None, stored: None,
        }.run().await
    }

    async fn expose_stamped_head(
        &self, log: &DatabaseLog, epoch: AppendAuthority, head: &Versioned<Head>, recorded: &RecordedHeadRestore,
        admission: ParkAdmission, stored: Option<super::flush::StoredCut>,
    ) -> Result<()> {
        let named = expose_run::Named {
            receipt_epoch: recorded.publication_epoch, epoch: epoch.epoch.0, receipt_at: recorded.at, at: head.value.recorded().0,
        };
        ExposePort {
            forks: self, log, epoch, head, retry: recorded.retry, cut: recorded.cut(), rewind: None, admission: Some(admission), stored,
        }.run(named).await
    }

    async fn require_restorable_lane_history(
        &self, log: &DatabaseLog, observed: &Versioned<Head>, cap: Version, floor: u64,
    ) -> Result<Option<Version>> {
        let after = self.database.wakeup_history_at(log, observed, Some(cap)).await?;
        if !plan_step::lane_history_kept(after.map(|after| after.0), floor) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The restored lane's feed history lies below the keeper floor"));
        }
        Ok(after)
    }

    /// Stages the slots a parked restore returns the row deadlines to, and arms what they owe before the head that names
    /// them is public: the timers, the conversions of superseded wakeup firings and the wake for the first automatic
    /// expiry. A crash after that head leaves nothing for a later caller to arm. The restore's receipt is stored, so no
    /// declared loss gives this restore up and none of these outlives it. The claim keeps every other reader from the head
    /// meanwhile, so no review judges a timer armed here ([`crate::due::HeadRead`]).
    async fn stage_restored_row_deadlines(
        &self, log: &DatabaseLog, base: &Versioned<Head>, position: u64, cap: Timestamp, restore_at: u64,
    ) -> Result<Option<(rtdb_log::deadline::RowDeadlineRoots, rtdb_log::deadline::RowDeadlineRoots)>> {
        let Some((index, pre_roots, rewind)) = self.deadlines_to_restore(log, base, position, cap, restore_at).await? else {
            return Ok(None);
        };
        let (head, restored_cut) = (self.database.require_prefix()?.transactions.head(), rewind.cut);
        let keys = head.snapshot().lineage_keys();
        let index = index.with_lineage(keys);
        let taken = self.database.places_consumed_at(&index, pre_roots, restored_cut).await?;
        let restored = super::writer::row_deadlines::DeadlineEdits::stage_parked_restore(&index, pre_roots, rewind, taken, keys).await?;
        if let Some(reporter) = &self.database.options.due_reporter {
            for timer in &restored.armed {
                reporter.arm_row_deadline(self.database.options.database, timer).await?;
            }
            self.record_refired(reporter.as_ref(), &restored).await?;
        }
        self.arm_restored_expiry(index, pre_roots, restored.roots, restored_cut, restore_at).await
    }

    /// What [`Self::stage_restored_row_deadlines`] starts from, or `None` where the database has no deadline to restore: the
    /// index, the roots that `base` names and what the restore returns them to.
    async fn deadlines_to_restore<'s>(
        &'s self, log: &DatabaseLog, base: &Versioned<Head>, position: u64, cap: Timestamp, restore_at: u64,
    ) -> Result<Option<(
        rtdb_row_deadlines::RowDeadlineIndex<'s>, rtdb_log::deadline::RowDeadlineRoots, rtdb_row_deadlines::RestoredDeadlines,
    )>> {
        use rtdb_row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::{RowDeadlineHead, RowDeadlineRoots};

        let Some(objects) = self.database.options.row_deadline_store.as_ref() else { return Ok(None); };
        let RowDeadlineHead::Open(pre_roots) = log.read_row_deadline_head(base).await.map_err(log_anomaly)? else {
            return Ok(None);
        };
        let witnessed_upper = rtdb_log::KeeperTime::new(log).witness().await?.upper();
        let Some(rewind) = self.restored_deadlines(Version(position), cap, Version(restore_at), witnessed_upper).await? else {
            return Ok(None);
        };
        let head = self.database.require_prefix()?.transactions.head();
        let index = RowDeadlineIndex::new(objects, &self.database.options.memory, log.db.cell.as_str(), Db(log.database()));
        if plan_step::restore_deadlines_empty(
            pre_roots == RowDeadlineRoots::default(),
            rewind.folded.rows.is_empty(),
            super::expiry::has_expiry_indexes(head, rewind.cut),
        ) {
            return Ok(None);
        }
        Ok(Some((index, pre_roots, rewind)))
    }

    /// Records the fires that a parked restore brings back.
    async fn record_refired(
        &self, reporter: &dyn crate::due::DueReporter, restored: &super::writer::row_deadlines::RestoredRoots,
    ) -> Result<()> {
        for fired in &restored.refired {
            reporter.record_fired_row_deadline(self.database.options.database, fired).await?;
        }
        Ok(())
    }

    /// Seeds the automatic expiry of the restored cut over the roots `next`, and arms the conversions and the first row expiry that
    /// the result owes. Answers the step from `pre_roots`.
    async fn arm_restored_expiry(
        &self, index: rtdb_row_deadlines::RowDeadlineIndex<'_>, pre_roots: rtdb_log::deadline::RowDeadlineRoots,
        next: rtdb_log::deadline::RowDeadlineRoots, restored_cut: rtdb_value::coord::TimedCut, restore_at: u64,
    ) -> Result<Option<(rtdb_log::deadline::RowDeadlineRoots, rtdb_log::deadline::RowDeadlineRoots)>> {
        let head = self.database.require_prefix()?.transactions.head();
        let next = self.database.seed_automatic_expiry(head, &index, next, restored_cut, restore_at).await?;
        if let Some(reporter) = &self.database.options.due_reporter {
            for (enrollment, generation) in index.wakeup_conversions_due(next).await? {
                reporter.arm_wakeup_conversion(self.database.options.database, enrollment, generation).await?;
            }
            if let Some(at_micros) = index.next_automatic_expiry(next).await? {
                reporter.arm_row_expiry(self.database.options.database, at_micros).await?;
            }
        }
        Ok(Some((pre_roots, next)))
    }

    /// Arms the end of each index stage that a restore to `position` brings back. A stage that ended above the cap stands
    /// again, and its timer went when it fired. No writer answers a fire before the restore is over, so none ends here in vain.
    async fn arm_restored_index_stages(&self, position: Version, cap: Timestamp) -> Result<()> {
        use rtdb_history::succession::{Succession, Timers, timers};

        let Timers {
            index_stages,
            deadlines: _, conversions: _, first_expiry: _, // `stage_restored_row_deadlines` arms them, and an open writer its own
            report: _, follow_up: _, // the database already has them
        } = timers(Succession::Restore);
        let options = &self.database.options;
        let Some(reporter) = options.due_reporter.as_ref().filter(|_| index_stages) else { return Ok(()) };
        let cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(options.database.into_bytes(), position.0), system_time: cap,
        };
        let head = self.database.erasure().masked(self.database.require_prefix()?.transactions.head())?;
        for expiry in crate::due::standing_index_stages(&head, &self.database.buffers, &options.memory, cut).await? {
            reporter.arm_index_stage_expiry(options.database, expiry).await?;
        }
        Ok(())
    }

    /// What a restore to `position` recorded at `marker` returns the row deadlines to; `None` without a deadline store.
    async fn restored_deadlines(
        &self, position: Version, cap: Timestamp, marker: Version, witnessed_upper: Timestamp,
    ) -> Result<Option<rtdb_row_deadlines::RestoredDeadlines>> {
        if self.database.options.row_deadline_store.is_none() { return Ok(None); }
        let cut = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(self.database.options.database.into_bytes(), position.0),
            system_time: cap,
        };
        let folded = rtdb_fold_persisted::persisted::folded_row_deadlines(
            &self.database.erasure().masked(self.database.require_prefix()?.transactions.head())?,
            &self.database.buffers, &self.database.options.memory, cut,
        ).await?;
        Ok(Some(rtdb_row_deadlines::RestoredDeadlines { folded, cut, marker, witnessed_upper }))
    }

    /// [`WriterCore::places_consumed_at`] at the head that the seat holds.
    async fn restored_places(&self, cut: rtdb_value::coord::TimedCut) -> Result<super::writer::row_deadlines::wakeups::MaskedPlaces> {
        use rtdb_row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::RowDeadlineHead;

        let options = &self.database.options;
        let Some(objects) = &options.row_deadline_store else { return Ok(Default::default()) };
        let log = &self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        let observed = log.head().await.map_err(log_anomaly)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(log_anomaly)? else {
            return Err(rtdb_log::no_writer());
        };
        let index = RowDeadlineIndex::new(objects, &options.memory, log.db.cell.as_str(), Db(log.database()));
        self.database.places_consumed_at(&index, roots, cut).await
    }

    /// Brings the pool's timers in step with the slots a restore settled. The timers the restore arms were armed before its
    /// record, so this only withdraws those it undid.
    async fn report_restored_deadlines(&self) -> Result<()> {
        use rtdb_row_deadlines::{RowDeadlineIndex, armed_timers, pending_timers};
        use rtdb_log::deadline::RowDeadlineHead;
        use crate::due::HeldDeadlines;

        let options = &self.database.options;
        let (Some(objects), Some(reporter)) = (&options.row_deadline_store, &options.due_reporter) else { return Ok(()) };
        let log = &self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
        reporter.reconcile_row_deadlines(options.database, Box::pin(async move {
            let observed = log.head().await.map_err(log_anomaly)?;
            let roots = match RowDeadlineHead::from_head(&observed) {
                Ok(RowDeadlineHead::Open(roots)) => roots,
                Ok(_) | Err(Refusal::Busy) => return Ok(None),
                Err(error) => return Err(log_anomaly(error)),
            };
            let slots = RowDeadlineIndex::new(objects, &options.memory, log.db.cell.as_str(), Db(log.database())).all_slots(roots).await?;
            Ok(Some(HeldDeadlines { armed: armed_timers(&slots), fired: pending_timers(&slots) }))
        })).await
    }

    async fn open_restore_base(&mut self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Option<rtdb_fold_persisted::durable_roots::RootRef>> {
        checked_head(log, &head.value)?;
        if !matches!(head.value, Head::Sealed { .. }) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE, "The restore needs a parked head"));
        }
        let image = self.database.options.parent_roots.image_of_head(&log.db, head).await?.ok_or_else(unrooted_restore)?;
        let cold = image.opened()?;
        if let ColdRoot::Root(_) = cold.root() {
            let registered = RegisteredRetainedRoot::parked(self.database.store.as_ref(), log.database(), &image).await?;
            Ok(Some(self.install_registered_root(registered, &image).await?))
        } else {
            self.install_cold(&cold).await?;
            Ok(None)
        }
    }

    /// The singleton header binds the private segment reserved for this restore.
    fn restore_frame_log(&self, log: &DatabaseLog, segment: &SegmentRef, epoch: WriterEpoch) -> rtdb_log::segment_log::SegmentLog {
        let monotonic = self.database.monotonic();
        self.database.db_log.seated(rtdb_log::segment_log::SeatedLog {
            log: log.clone(),
            writer: std::sync::Arc::new(rtdb_log::seat::Seat::reading(segment.clone(), Vec::new(), move || monotonic.now().into_std())),
            epoch,
            witnessed: Default::default(),
        })
    }

    async fn seal_restore_entry(
        &self, log: &rtdb_log::segment_log::SegmentLog, at: Lsn, entry: &mut SegmentEntry<Record>,
    ) -> Result<rtdb_log::segment_log::PreparedFrame> {
        log.encode(at, self.database.require_prefix()?.stream, entry).await
    }

    async fn expose_restore(
        &self, log: &DatabaseLog, epoch: AppendAuthority, head: &Versioned<Head>, recorded: &RecordedRestore,
        admission: ParkAdmission, stored: Option<super::flush::StoredCut>,
    ) -> Result<()> {
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        if !plan_step::restore_epoch_matches(scope.successor_epoch, epoch.epoch.0) { return Err(invalid_restore()); }
        let last_restore = SealedRestore::decode_with_replication(&recorded.sealed_restore, log.facts(), log.verifier.now().replication()).map_err(restore_proof_error)?;
        let evidence = parked_restore_cut(head.value.recorded(), &last_restore.opening, recorded.marker.frame_digest)?;
        self.database.raise_answer_floor(recorded.restore.at).await?;
        let at = head.value.recorded().0;
        let named = expose_run::Named {
            receipt_epoch: scope.successor_epoch, epoch: epoch.epoch.0, receipt_at: last_restore.opening.fields.marker_position.0, at,
        };
        ExposePort {
            forks: self, log, epoch, head, retry: scope.retry_digest, cut: evidence, rewind: Some(&last_restore),
            admission: Some(admission), stored,
        }.run(named).await
    }

    /// Installs this database's newest registered publication or its birth root as the head a
    /// read of a parked database answers from. A database opened without a seat holds an empty head until then.
    pub async fn load_newest_root(&mut self) -> Result<()> {
        self.database.require_locally_clear()?;
        let Some(registered) = RegisteredRetainedRoot::newest_published(
            self.database.store.as_ref(), self.database.options.database,
        ).await? else { return self.load_birth_root().await; };
        let (image, _) = registered.image(self.database.store.as_ref()).await?;
        self.install_registered_root(registered, &image).await?;
        Ok(())
    }

    /// [`Forks::load_newest_root`] for the birth root this database was created with.
    pub async fn load_birth_root(&mut self) -> Result<()> {
        self.database.require_locally_clear()?;
        let image = rtdb_fold_persisted::durable_roots::birth_object(self.database.store.as_ref(), self.database.options.database).await?
            .ok_or_else(|| Anomaly::from_code(crate::errors::NO_ROOT, "The database has no registered birth root"))?;
        let birth = image.opened()?;
        if matches!(birth.root(), ColdRoot::Root(_)) {
            return Err(invalid_restore());
        }
        self.install_cold(&birth).await
    }

    async fn install_registered_root(
        &mut self, registered: RegisteredRetainedRoot, image: &ColdImage,
    ) -> Result<rtdb_fold_persisted::durable_roots::RootRef> {
        let root = registered.bind(image)?;
        self.install_cold(&image.opened()?).await?;
        Ok(root)
    }

    /// Installs `cold` with no writer seated, holding the family erases it still owes so that every read masks them.
    async fn install_cold(&mut self, cold: &rtdb_fold_persisted::durable_roots::Opened<ColdRoot>) -> Result<()> {
        let observed = self.database.db_log.observe();
        let state = Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, cold).await?;
        self.database.hold_birth_erases(cold.root())?;
        self.database.install_committed(state, observed).await?;
        Ok(())
    }
}

/// Acts for [`show_run`], which decides their order, on a rewind that is folded into this writer's head.
struct ShowPort<'r, 'a> {
    forks: &'r Forks<'a>,
    ordinary_log: &'r DatabaseLog,
    log: &'r DatabaseLog,
    base: &'r Versioned<Head>,
    working: HeadVersion,
    epoch: AppendAuthority,
    at: Lsn,
    publication: super::flush::Publication,
    root: &'r super::flush::CutRoot,
    segment: &'r SegmentRef,
    end: &'r rtdb_log::KeptEnd,
    /// The key of the order.
    retry: [u8; 32],
    recorded: &'r RecordedRestore,
    sealed_restore: &'r SealedRestore,
    standing: Option<bytes::Bytes>,
    admission: Option<ParkAdmission>,
    /// The pack that this writer stored and the archive does not name yet.
    pack: Option<rtdb_reclaim_ledger::seal_archive::Pack>,
    /// The roots of row deadlines before the restore and after it.
    deadlines: Option<(rtdb_log::deadline::RowDeadlineRoots, rtdb_log::deadline::RowDeadlineRoots)>,
    /// The private head on the restored root.
    sealed: Option<Versioned<Head>>,
    stored: Option<super::flush::StoredCut>,
}

impl ShowPort<'_, '_> {
    async fn act(&mut self, ask: show_run::Ask) -> Result<show_run::Told<Anomaly>> {
        use show_run::{Ask, Told};

        let Self { forks, ordinary_log, log, base, working, epoch, at, root, segment, end, retry, recorded, sealed_restore, .. } = *self;
        let options = &forks.database.options;
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
            forks.database.store.as_ref(), &options.domain, options.database, log.verifier.now().replication(),
        );
        let range = archive_range(segment, at);
        let restore = &recorded.restore;
        match ask {
            Ask::Archived => return Ok(Told::Named(archive.contains(range).await?)),
            Ask::Keep => {
                let pack = rtdb_log::seal_pack::encode(
                    &segment.genesis, &[end.seal()], &[sealed_restore.frame.opening.clone()], log.verifier.now().replication(),
                )?;
                self.pack = Some(archive.keep(self.publication.store.as_ref(), range, pack).await?);
            }
            Ask::Receipt => {
                receipt_seals::record_restore(
                    self.publication.store.as_ref(), &options.domain, options.database, &retry, recorded.encode()?,
                ).await?;
            }
            Ask::Opening => {
                receipt_seals::record_restore_opening(
                    self.publication.store.as_ref(), &options.domain, options.database, sealed_restore, log.facts(),
                ).await?;
            }
            Ask::Keys => { self.publication.keys.publish().await?; }
            Ask::Publish => archive.publish(self.pack.take().ok_or_else(invalid_restore)?).await?,
            Ask::Reread => {
                let read = forks.database.fork_history().recorded_restore(retry).await?;
                return Ok(Told::Same(read.as_ref() == Some(recorded)));
            }
            Ask::Stages => forks.arm_restored_index_stages(Version(restore.position), restore.cap).await?,
            Ask::Deadlines => {
                self.deadlines = forks.stage_restored_row_deadlines(log, base, restore.position, restore.cap, restore.at).await?;
                return Ok(Told::Staged(self.deadlines.is_some()));
            }
            Ask::Park => {
                let (restored_deadlines, standing) = (self.deadlines, self.standing.take());
                let cut = parked_restore_cut(at, &sealed_restore.opening, recorded.marker.frame_digest)?;
                let step = restored_deadlines.map(|(from, next)| rtdb_log::deadline::RootsStep::new(from, next));
                let fence = Checkpoint::decode(&end.bytes()).ok_or_else(invalid_restore)?;
                let (park, stored) = root.store(forks.database.store.as_ref(), log, epoch, root.on(fence)?, end.end()).await?;
                self.stored = Some(stored);
                let sealed = log.seal_parked_rewind(working, park, cut, step, standing, end)
                    .await.map_err(write_anomaly)?;
                self.sealed = Some(sealed);
            }
            Ask::Show => {
                let sealed = self.sealed.as_ref().ok_or_else(invalid_restore)?;
                let admission = self.admission.take().ok_or_else(invalid_restore)?;
                forks.expose_restore(log, epoch, sealed, recorded, admission, self.stored.take()).await?;
            }
            // Without scoped heads no pool holds this database's deadlines, so nothing waits for these roots.
            Ask::Roots => {
                let (from, roots) = self.deadlines.ok_or_else(invalid_restore)?;
                // They were staged from the roots of `base`. A head that names others by now refuses them.
                let over = rtdb_log::deadline::HeadRoots::of(self.sealed.take().ok_or_else(invalid_restore)?).map_err(log_anomaly)?;
                self.sealed = Some(ordinary_log.publish_head_roots(over.step(from, roots)).await.map_err(write_anomaly)?);
            }
        }
        Ok(Told::Done)
    }
}

/// The calls of [`expose_run`], which decides their order, on a parked head of a restore.
struct ExposePort<'r, 'a> {
    forks: &'r Forks<'a>,
    log: &'r DatabaseLog,
    epoch: AppendAuthority,
    head: &'r Versioned<Head>,
    /// The key of the order.
    retry: [u8; 32],
    cut: RecordedCut,
    /// The evidence of a rewind. A dependency stamp has none.
    rewind: Option<&'r SealedRestore>,
    admission: Option<ParkAdmission>,
    /// The root's object, once this epoch stored it. The writer that parked the head has it already.
    stored: Option<super::flush::StoredCut>,
}

impl ExposePort<'_, '_> {
    async fn run(self, named: expose_run::Named) -> Result<()> {
        let scoped = self.log.scoped_heads().is_some();
        let Ok((shown, _)) = drive(lent(expose_run::begin(named, scoped), self), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(expose_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        shown.map_err(|refusal| match refusal {
            expose_run::Refusal::Failed(error) => error,
            expose_run::Refusal::Foreign => invalid_restore(),
        })
    }

    async fn answer(&mut self, ask: expose_run::Ask) -> Result<expose_run::Told<Anomaly>> {
        use expose_run::Ask;

        let Self { forks, log, epoch, head, retry, cut, rewind, .. } = *self;
        match ask {
            Ask::Object if self.stored.is_some() => {}
            Ask::Object => {
                let store = forks.database.store.as_ref();
                let image = StoredRoots(store).image(&log.db, head.value.cut().ok_or_else(invalid_restore)?).await?
                    .ok_or_else(invalid_restore)?;
                let object = rtdb_fold_persisted::durable_roots::publication::put_cold(store, log.database(), epoch.epoch.0, &image).await?;
                self.stored = Some(super::flush::StoredCut { image, object });
            }
            Ask::Register => {
                let admission = self.admission.take().ok_or_else(invalid_restore)?;
                let stored = self.stored.take().ok_or_else(invalid_restore)?;
                forks.database.flush_read().register_parked_root(epoch, head, admission, stored).await?;
            }
            Ask::Show => log.expose_restore(retry, head, cut, rewind).await?,
        }
        Ok(expose_run::Told::Done)
    }
}

/// Acts for [`stamp_run`], which decides their order, on a stamp that is folded into this writer's head.
struct StampPort<'r, 'a> {
    forks: &'r Forks<'a>,
    log: &'r DatabaseLog,
    hot: &'r Versioned<Head>,
    epoch: AppendAuthority,
    publication: super::flush::Publication,
    root: &'r super::flush::CutRoot,
    segment: &'r SegmentRef,
    end: rtdb_log::ComparedEnd,
    seal: logkeeper_contract::BatchSeal,
    /// What the fence of the segment answered. The park takes it for the checkpoint of its root.
    certificate: Option<logkeeper_contract::FenceCertificate>,
    opening: &'r rtdb_history::frame_header::FrameOpening,
    recorded: &'r RecordedHeadRestore,
    admission: Option<ParkAdmission>,
    /// The private head on the stamped root.
    sealed: Option<Versioned<Head>>,
    stored: Option<super::flush::StoredCut>,
}

impl StampPort<'_, '_> {
    /// Parks and shows the stamped head, and gives it.
    async fn run(self) -> Result<Versioned<Head>> {
        let port = self;
        let Ok((shown, port)) = drive(lent(stamp_run::begin(), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(stamp_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        shown.map_err(|refusal| match refusal {
            stamp_run::Refusal::Failed(error) => error,
            stamp_run::Refusal::Stray => invalid_restore(),
        })?;
        port.sealed.ok_or_else(invalid_restore)
    }

    async fn answer(&mut self, ask: stamp_run::Ask) -> Result<stamp_run::Told<Anomaly>> {
        use stamp_run::{Ask, Told};

        let Self { forks, log, epoch, segment, seal, opening, recorded, .. } = *self;
        let (options, store) = (&forks.database.options, self.publication.store.as_ref());
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
            forks.database.store.as_ref(), &options.domain, options.database, log.verifier.now().replication(),
        );
        let range = archive_range(segment, Lsn(recorded.at));
        match ask {
            Ask::Receipt => {
                receipt_seals::record_restore(store, &options.domain, options.database, &recorded.retry, recorded.encode()?).await?;
                self.publication.keys.publish().await?;
            }
            Ask::Archived => return Ok(Told::Named(archive.contains(range).await?)),
            Ask::Keep => {
                let pack = rtdb_log::seal_pack::encode(&segment.genesis, &[seal], &[opening.clone()], log.verifier.now().replication())?;
                let pack = archive.keep(store, range, pack).await?;
                self.publication.keys.publish().await?;
                archive.publish(pack).await?;
            }
            Ask::Park => self.park().await?,
            Ask::Show => {
                let sealed = self.sealed.as_ref().ok_or_else(invalid_restore)?;
                let admission = self.admission.take().ok_or_else(invalid_restore)?;
                forks.expose_stamped_head(log, epoch, sealed, recorded, admission, self.stored.take()).await?;
            }
        }
        Ok(Told::Done)
    }

    /// Parks the stamped head, with the proof of its birth where it is the first record of the log.
    async fn park(&mut self) -> Result<()> {
        let Self { forks, log, hot, epoch, root, segment, end, seal, opening, recorded, .. } = *self;
        let birth = if opening.header.is_genesis() && log.scoped_heads().is_some() {
            let witness = WriterSeal { genesis: segment.genesis.clone(), seal: Some(seal) };
            let batch = rtdb_log::sealed_frame::SealedFrames::open(witness, vec![opening.clone()], log.verifier.now().replication())?;
            Some(SealedBirth::from_batch(batch)?)
        } else {
            None
        };
        let certificate = self.certificate.take().ok_or_else(invalid_restore)?;
        let fence = Checkpoint::sealed(segment, end.through(), end.chain(), NO_ROOT, certificate, Some(seal));
        let (park, stored) = root.store(forks.database.store.as_ref(), log, epoch, root.on(fence)?, end).await?;
        self.stored = Some(stored);
        self.sealed = Some(match birth {
            Some(proof) => log.seal_parked_with_birth(hot.version, park, recorded.cut(), &proof).await,
            None => log.seal_parked(hot.version, park, recorded.cut()).await,
        }.map_err(write_anomaly)?);
        Ok(())
    }
}

const RESTORE_RECEIPT_FORMAT: &[u8] = b"RTDB-RESTORED\x06";

const STAMPED_HEAD_FORMAT: &[u8] = b"RTDB-STAMPED-HEAD\x01";

const GIVEN_UP_FORMAT: &[u8] = b"RTDB-RESTORE-GIVEN-UP\x01";

/// What stands in place of a restore's receipt once a declared loss or a final refusal gave the restore up. It names no
/// segment: a writer of the restore that still runs can reserve another one after this word, and a later call must be able to
/// give that one up too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct GivenUpRestore {
    pub(super) database: [u8; 16],
    pub(super) retry: [u8; 32],
}

impl GivenUpRestore {
    pub(super) fn encode(&self) -> Result<bytes::Bytes> {
        let mut bytes = GIVEN_UP_FORMAT.to_vec();
        ciborium::into_writer(self, &mut bytes).map_err(|_| invalid_restore())?;
        Ok(bytes.into())
    }

    /// Whether `bytes` is this word for `retry`. Any receipt of a restore is not.
    fn names(bytes: &[u8], database: Uuid, retry: [u8; 32]) -> Result<bool> {
        let Some(input) = bytes.strip_prefix(GIVEN_UP_FORMAT) else { return Ok(false) };
        let word: Self = rtdb_value::cbor_record::decode(input).map_err(|_| invalid_restore())?;
        if !plan_step::receipt_identity_matches(word.database == *database.as_bytes(), word.retry == retry) { return Err(invalid_restore()); }
        Ok(true)
    }
}

/// What the key of a restore holds. It is written once.
enum StoredReceipt {
    Saved(SavedRestore),
    /// A declared loss or a final refusal gave the restore up.
    GivenUp,
}

/// The receipt of a restore whose record is committed.
enum SavedRestore {
    Rewind(Box<RecordedRestore>),
    /// A restore to the head undoes nothing and only stamps it.
    Stamp(RecordedHeadRestore),
}

impl SavedRestore {
    fn word(saved: Option<&Self>) -> KeyWord {
        match saved {
            Some(Self::Rewind(_)) => KeyWord::Rewind,
            Some(Self::Stamp(_)) => KeyWord::Stamp,
            None => KeyWord::Absent,
        }
    }

    fn into_rewind(self) -> Option<RecordedRestore> {
        match self {
            Self::Rewind(recorded) => Some(*recorded),
            Self::Stamp(_) => None,
        }
    }
}

impl StoredReceipt {
    fn word(stored: Option<&Self>) -> KeyWord {
        match stored {
            Some(Self::GivenUp) => KeyWord::GivenUp,
            Some(Self::Saved(saved)) => SavedRestore::word(Some(saved)),
            None => KeyWord::Absent,
        }
    }

    /// Whether this build knows the format of `bytes`.
    fn knows(bytes: &[u8]) -> bool {
        restore_step::knows_format(
            bytes.starts_with(RESTORE_RECEIPT_FORMAT), bytes.starts_with(STAMPED_HEAD_FORMAT), bytes.starts_with(GIVEN_UP_FORMAT),
        )
    }

    fn decode(
        bytes: &[u8], database: Uuid, retry: [u8; 32], facts: &dyn rtdb_history::frame_facts::FrameFacts,
        replication: logkeeper_contract::Replication,
    ) -> Result<Self> {
        if GivenUpRestore::names(bytes, database, retry)? { return Ok(Self::GivenUp); }
        Ok(Self::Saved(match RecordedHeadRestore::decode(bytes, database, retry)? {
            Some(stamp) => SavedRestore::Stamp(stamp),
            None => SavedRestore::Rewind(Box::new(RecordedRestore::decode(bytes, database, retry, facts, replication)?)),
        }))
    }
}

/// What the key of a restore that hides a head holds, for a Drop that would end the database under it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HiddenReceipt {
    /// Nothing is stored, or the restore can be finished or released from what is stored.
    Settles,
    /// The receipt of a stamp. Only the keepers of its segment can finish the stamp until its private head is parked.
    Stamp,
    /// The receipt is absent although the private head is parked, which happens only after it was stored, or its bytes fail
    /// their seal, their encoding or their check against the private segment, or its key is destroyed. It is stored once and
    /// never replaced, and a destroyed key never returns, so nobody can finish the restore.
    Unreadable,
}

impl HiddenReceipt {
    /// Reads the receipt of the restore that `hidden` names. A read that fails or gives no answer is an error and never a
    /// damaged receipt: so do a key home that does not answer, is damaged or knows no key. A receipt in a format that this
    /// build does not know is an error too, because another build can read it.
    pub async fn read(
        store: &rtdb_unit_store::unit_store::UnitStore, domain: &str, hidden: &rtdb_log::HiddenBase,
    ) -> Result<Self> {
        let log = &hidden.log;
        let fits = |kept: &[u8]| -> Result<Option<bool>> {
            // A private head without a segment gives nothing to check the receipt against, so nothing is proven.
            let Some(segment) = hidden.working.value.segment() else { return Ok(None) };
            let through = hidden.base.head.value.recorded();
            Ok(Some(log.kept_end(&segment, through, next(through)?, kept).is_some()))
        };
        Self::judged(Self::found(store, domain, hidden, log.database(), hidden.retry, fits).await?)
    }

    async fn found(
        store: &rtdb_unit_store::unit_store::UnitStore, domain: &str, hidden: &rtdb_log::HiddenBase, database: Uuid, retry: [u8; 32],
        fits: impl Fn(&[u8]) -> Result<Option<bool>>,
    ) -> Result<HiddenVerdict> {
        let parked = matches!(hidden.working.value, Head::Sealed { .. }) && hidden.working.version > hidden.base.head.version;
        let word = match receipt_seals::restore(store, domain, database, &retry).await {
            Ok(Some(bytes)) if !StoredReceipt::knows(&bytes) => StoredWord::OtherFormat,
            Ok(Some(bytes)) => Self::word(&hidden.log, &bytes, retry, fits)?,
            Ok(None) => StoredWord::Absent,
            // The provider's own bytes and the tombstone in the key home decide these two, and neither changes again.
            Err(error) if [rtdb_blob::error::CORRUPT_UNIT, rtdb_blob::error::UNIT_UNREADABLE].contains(&error.code) => StoredWord::Damaged,
            Err(error) => return Err(error),
        };
        Ok(judge_step::hidden(word, parked))
    }

    /// What the stored `bytes` say. `fits` checks the end that the receipt of a rewind keeps.
    fn word(log: &DatabaseLog, bytes: &[u8], retry: [u8; 32], fits: impl Fn(&[u8]) -> Result<Option<bool>>) -> Result<StoredWord> {
        Ok(match StoredReceipt::decode(bytes, log.database(), retry, log.facts(), log.verifier.now().replication()) {
            Err(_) => StoredWord::Damaged,
            Ok(StoredReceipt::GivenUp) => StoredWord::GivenUp,
            Ok(StoredReceipt::Saved(SavedRestore::Stamp(_))) => StoredWord::Stamp,
            Ok(StoredReceipt::Saved(SavedRestore::Rewind(recorded))) => StoredWord::Rewind { fits: fits(&recorded.end)? },
        })
    }

    fn judged(verdict: HiddenVerdict) -> Result<Self> {
        Ok(match verdict {
            HiddenVerdict::Settles => Self::Settles,
            HiddenVerdict::NeedsKeepers => Self::Stamp,
            HiddenVerdict::Lost => Self::Unreadable,
            HiddenVerdict::Unread => return Err(Anomaly::from_code(crate::errors::RESTORE_EVIDENCE,
                "The receipt of the restore has a format that this build does not know, so nothing is known of the restore")),
        })
    }
}

fn given_up_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_GIVEN_UP,
        "This restore was refused for good, or given up in a declared loss of its log segment. It undid nothing and never will. \
         A new restore needs a new key")
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedHeadRestore {
    database: [u8; 16],
    retry: [u8; 32],
    pub at: u64,
    time_micros: Option<i64>,
    frame_digest: [u8; 32],
    publication_epoch: u64,
    pub serving_epoch: u64,
}

impl RecordedHeadRestore {
    /// The stored bytes of a stamp's receipt, for the tests of the acts that read it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn stored_for_test(database: Uuid, retry: [u8; 32], at: u64) -> Result<bytes::Bytes> {
        Self {
            database: database.into_bytes(), retry, at, time_micros: None, frame_digest: [3; 32], publication_epoch: 1, serving_epoch: 2,
        }.encode()
    }

    fn encode(&self) -> Result<bytes::Bytes> {
        let mut bytes = STAMPED_HEAD_FORMAT.to_vec();
        ciborium::into_writer(self, &mut bytes).map_err(|_| invalid_restore())?;
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8], database: Uuid, retry: [u8; 32]) -> Result<Option<Self>> {
        let Some(input) = bytes.strip_prefix(STAMPED_HEAD_FORMAT) else { return Ok(None) };
        let receipt: Self = rtdb_value::cbor_record::decode(input).map_err(|_| invalid_restore())?;
        if !plan_step::receipt_identity_matches(receipt.database == *database.as_bytes(), receipt.retry == retry) {
            return Err(invalid_restore());
        }
        Ok(Some(receipt))
    }

    fn cut(&self) -> RecordedCut {
        RecordedCut::parked(self.time_micros, self.frame_digest)
    }

    /// A public head at or past the stamp holds it: a private one is read by nobody else, and a restore keeps the positions
    /// that it undoes.
    fn shown_by(&self, observed: &HeadObservation) -> bool {
        plan_step::head_shows_stamp(observed.head.value.recorded().0, self.at)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedRestore {
    pub restore: Restore,
    pub marker: RestoredCutSeal,
    pub sealed_restore: Vec<u8>,
    /// The fence that closed the private segment over the record ([`rtdb_log::KeptEnd`]).
    pub(super) end: Vec<u8>,
    /// The custody dependency that the record carries.
    pub(super) custody_edep: Option<u64>,
    /// The erases that the writer of this receipt had read. Nobody finishes the restore on an older reading.
    pub(super) erased: rtdb_fold_core::erasure::LedgerMark,
}

impl RecordedRestore {
    /// Whether the head showed this restore. The receipt is stored before the head is shown, so it cannot say it alone.
    ///
    /// A later restore to its cut or below drops it from the head's list, and that still says that it was shown. A receipt is
    /// written only once the record is committed and its segment is fenced over it ([`attempt::Landed`]), so no later fence
    /// finds the segment empty. A restore is given up only by a word under the same key, which is written once
    /// ([`Forks::give_up_lost_restore`], [`Forks::give_up_refused_restore`]). So no restore with a receipt was given up,
    /// and the later restore could begin only after this one was shown.
    fn shown_by(&self, log: &DatabaseLog, observed: &HeadObservation) -> Result<bool> {
        use rtdb_log::scoped_head::RestoreShown;

        let restore = SealedRestore::decode_with_replication(&self.sealed_restore, log.facts(), log.verifier.now().replication())
            .map_err(restore_proof_error)?;
        if log.scoped_heads().is_none() {
            // Nothing hides a head here, and a head that holds the marker's position holds the marker.
            return Ok(plan_step::unscoped_head_shows_restore(observed.head.value.recorded().0, restore.marker_position().0));
        }
        match observed.shows_restore(&log.db, &restore)? {
            RestoreShown::Listed | RestoreShown::Covered => Ok(true),
            RestoreShown::Absent => Ok(false),
        }
    }

    pub(super) fn encode(&self) -> Result<bytes::Bytes> {
        let mut bytes = RESTORE_RECEIPT_FORMAT.to_vec();
        ciborium::into_writer(self, &mut bytes).map_err(|_| invalid_restore())?;
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8], database: Uuid, retry: [u8; 32], facts: &dyn rtdb_history::frame_facts::FrameFacts,
        replication: logkeeper_contract::Replication,
    ) -> Result<Self> {
        let bytes = bytes.strip_prefix(RESTORE_RECEIPT_FORMAT).ok_or_else(invalid_restore)?;
        let recorded: Self = rtdb_value::cbor_record::decode(bytes).map_err(|_| invalid_restore())?;
        let scope = recorded.restore.scope_change.as_ref().ok_or_else(invalid_restore)?;
        let seal = WriterSeal::decode(&recorded.marker.sealed).ok_or_else(invalid_restore)?;
        let sealed_restore = rtdb_log::sealed_frame::SealedRestore::decode_with_replication(&recorded.sealed_restore, facts, replication).map_err(restore_proof_error)?;
        let at = sealed_restore.marker_position();
        let identity = plan_step::receipt_identity_matches(scope.database == database.into_bytes(), scope.retry_digest == retry);
        let same_log = rtdb_log::log_address::database_id(seal.genesis.log_ref.log) == database;
        let sealed = recorded.seals_marker(&sealed_restore, seal, at)?;
        if !restore_step::is_consistent(identity, same_log, sealed, recorded.names_cut(&sealed_restore, scope.cut_time_micros)) {
            return Err(invalid_restore());
        }
        let proof = scope.proof.as_ref().ok_or_else(invalid_restore)?;
        rtdb_tx::restore_proof::authenticates_restore(
            proof, scope.database, Version(recorded.restore.position), scope.cut_time_micros, facts, replication,
        ).map_err(restore_proof_error)?;
        Ok(recorded)
    }

    /// Whether `seal` closes a segment that holds the marker of `sealed_restore` alone, at `at`, right behind the parked root.
    fn seals_marker(&self, sealed_restore: &SealedRestore, seal: WriterSeal, at: Lsn) -> Result<bool> {
        let recorded = self;
        let differs = seal.genesis.base != at
            || next(Lsn(recorded.restore.through)).map_err(|_| invalid_restore())? != at
            || sealed_restore.sealed != seal || sealed_restore.frame.opening.header.digest() != recorded.marker.frame_digest
            || !seal.seal.is_some_and(|batch| batch.last == at);
        Ok(!differs)
    }

    /// Whether the signed marker names the cut, the times and the restore before it that this receipt names.
    fn names_cut(&self, sealed_restore: &SealedRestore, cut_time_micros: Option<i64>) -> bool {
        let recorded = self;
        let expected_cap_time = record_step::expected_cap(recorded.restore.position, cut_time_micros);
        let differs = sealed_restore.marker_version().0 != recorded.restore.at
            || sealed_restore.cap_position().0 != recorded.restore.position
            || sealed_restore.cap_time_micros() != expected_cap_time
            || sealed_restore.restore_time_micros() != recorded.restore.marker_commit.map(|time| time.0)
            || !evidence_step::follows_same(sealed_restore.previous_marker().map(|version| version.0), recorded.restore.previous_marker);
        !differs
    }
}

/// A saved private receipt and a recovered marker must answer the
/// same request before either can publish a successor.
fn matches_restore(scope: &RestoreScopeChange, to: TerminalCut, position: u64, bound: &RestoreScopeChange) -> bool {
    position == to.position && bound.database == scope.database && bound.retry_digest == scope.retry_digest
        && bound.predecessor_epoch == scope.predecessor_epoch && bound.successor_epoch == scope.successor_epoch
        && bound.pool == scope.pool && bound.cell == scope.cell
        && plan_step::cut_time_agrees(to.time_micros, bound.cut_time_micros)
        && record_step::keeps_fork(
            scope.kept_database.map(u128::from_be_bytes), bound.kept_database.map(u128::from_be_bytes),
        )
}

/// The step of a restore that is prepared at `at`: an earlier writer's record is taken, else the pending one is sent.
fn handed<T>(
    recovered: Option<(attempt::ClosedSegment, logkeeper_contract::AcceptedPage)>, pending: Option<rtdb_log::segment_log::SealedRecord>,
    at: Lsn, gate: Option<Arc<rtdb_lineage::lineage::fork_fence::FenceGate>>, prepared: T,
) -> Result<RestoreStep<T>> {
    match (restore_step::hand(recovered.is_some(), pending.is_some()), recovered, pending) {
        (Hand::Take, Some((closed, _)), _) => Ok(RestoreStep::Recorded { closed, prepared }),
        (Hand::Send, _, Some(record)) => Ok(RestoreStep::Append { at, record, gate, prepared }),
        (Hand::Take | Hand::Send | Hand::Nothing, _, _) => Err(invalid_restore()),
    }
}

/// What a committed restore says of itself before its record is read.
fn committed_scope(log: &DatabaseLog, retry_digest: [u8; 32], predecessor_epoch: u64, base: HeadVersion) -> Result<RestoreScopeChange> {
    Ok(RestoreScopeChange {
        database: log.database().into_bytes(), retry_digest, predecessor_epoch, successor_epoch: successor_epoch(base)?,
        pool: log.db.pool.name.as_str().into(), cell: log.db.cell.as_str().into(),
        cut_time_micros: None, proof: None, kept_database: None,
    })
}

/// Refuses a restore to `position` once the restorable floor stands above it.
fn require_kept_basis(floor: u64, position: u64) -> Result<()> {
    if !judge_step::kept(floor, position) {
        return Err(Anomaly::from_code(
            rtdb_fold_persisted::errors::CUT_RETIRED,
            "A concurrent floor raise or trim advanced past the selected restore basis",
        ));
    }
    Ok(())
}

fn successor_epoch(version: HeadVersion) -> Result<u64> {
    rtdb_value::counter::next_u64(version.0, invalid_restore)
}

fn assign_restore_commit(previous: Option<Timestamp>, observed: Timestamp) -> Result<Timestamp> {
    use rtdb_tx::system_time::{TimeReq, assign, time_refusal};

    assign(None, previous.map(|time| time.0), TimeReq::Observed(observed.0))
        .map(Timestamp).map_err(time_refusal)
}

fn head_moved() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_HEAD_MOVED, "The head moved since the restore read it; retry")
}

fn restore_proof_error(error: Anomaly) -> Anomaly {
    if rtdb_log::read_elsewhere(&error) { error } else { invalid_restore() }
}

fn invalid_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_EVIDENCE, "The restore's head, record or receipt disagrees with its scope")
}

fn parked_restore_cut(parked: Lsn, opening: &RestoredRecordOpening, frame_digest: [u8; 32]) -> Result<RecordedCut> {
    if parked != opening.fields.marker_position {
        return Err(invalid_restore());
    }
    Ok(RecordedCut::parked(opening.fields.cap_time_micros, frame_digest))
}

#[cfg(test)]
#[test]
fn a_parked_restore_uses_the_signed_marker_lsn_and_cap_time_on_an_offset_stream() {
    use rtdb_history::frame_header::RestoredControlFields;
    use rtdb_value::coord::Version;

    let mut opening = RestoredRecordOpening {
        fields: RestoredControlFields {
            marker_position: Lsn(8), marker_version: Version(48), cap_position: Version(42),
            cap_time_micros: Some(20), previous_marker: None, restore_time_micros: Some(100),
        },
        salt: [0; 32],
    };
    let digest = [1; 32];
    assert_eq!(parked_restore_cut(Lsn(8), &opening, digest).unwrap(), RecordedCut::parked(Some(20), digest));
    assert_eq!(parked_restore_cut(Lsn(48), &opening, digest).unwrap_err().code, crate::errors::RESTORE_EVIDENCE);
    opening.fields.cap_position = Version(0);
    opening.fields.cap_time_micros = None;
    assert_eq!(parked_restore_cut(Lsn(8), &opening, digest).unwrap(), RecordedCut::parked(None, digest));
}

fn restore_seal(frame_digest: [u8; 32], witness: WriterSeal) -> Result<RestoredCutSeal> {
    let sealed = witness.bytes().ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_CUT_SEAL, "The surviving cut's Exact seal is missing"))?;
    Ok(RestoredCutSeal { frame_digest, sealed })
}

pub const BIRTH_EVIDENCE_MISSING: &str = "rtdb/birth-evidence-missing";

pub(super) fn birth_evidence_missing() -> Anomaly {
    Anomaly::from_code(
        crate::errors::BIRTH_EVIDENCE_MISSING,
        "The forked database's signed birth evidence is missing",
    )
}

impl ForkHistory<'_> {
    pub(super) async fn restore_floor(&self, log: &DatabaseLog, observed: &HeadObservation) -> Result<(RestorableFloor, Option<RestoreCutProof>)> {
        let floor = RestorableFloor::from_head(&observed.head).map_err(log_anomaly)?;
        let meta = &self.database.require_prefix()?.transactions.head().meta;
        // Every log begins at position 0, a fork child's too.
        let root_lsn = meta.is_forked().then_some(Lsn(0));
        let unwoken = evidence_step::stands_unwoken(root_lsn.map(|root| self.unwoken_birth(observed, root)).transpose()?);
        Ok(match floor_step::source(floor.position, meta.succeeds_loss().is_some(), root_lsn.is_some(), unwoken) {
            FloorSource::Head | FloorSource::Beginning => (floor, None),
            FloorSource::Loss => {
                let predecessor = meta.succeeds_loss().ok_or_else(invalid_restore)?;
                let floor = self.loss_floor(log, observed, predecessor, root_lsn.unwrap_or(Lsn(0))).await?;
                (floor, Some(RestoreCutProof::DeclaredLoss))
            }
            FloorSource::Unwoken => {
                let version = meta.inherited_birth_version().ok_or_else(invalid_restore)?;
                self.unwoken_fork_floor(log, observed, version).await?
            }
            FloorSource::Birth => {
                let birth = self.fork_birth_proof(log, observed, root_lsn.ok_or_else(invalid_restore)?).await?;
                let fork = birth.forked(log.facts())?.ok_or_else(invalid_restore)?;
                let cut = fork.branch().ok_or_else(invalid_restore)?;
                let own = fork.child().0 == log.database().into_bytes();
                let inherited = meta.inherited_birth_version().map(|version| version.0);
                let position = floor_step::birth_floor(own, inherited, cut.cut.basis.version().0).ok_or_else(invalid_restore)?;
                (RestorableFloor { position, time_micros: cut.time_micros() }, Some(RestoreCutProof::ForkBirth(birth.encode()?)))
            }
        })
    }

    fn unwoken_birth(&self, observed: &HeadObservation, root_lsn: Lsn) -> Result<bool> {
        let state = self.database.require_prefix()?;
        let is_cold_birth = matches!(observed.head.value, Head::Sealed { proof: DurablePoint::Empty, .. });
        Ok(plan_step::unwoken_birth_matches(is_cold_birth, observed.head.value.recorded().0, state.head.0, root_lsn.0))
    }

    async fn unwoken_fork_floor(
        &self, log: &DatabaseLog, observed: &HeadObservation, version: Version,
    ) -> Result<(RestorableFloor, Option<RestoreCutProof>)> {
        use rtdb_fold_persisted::durable_roots::{ForkCut, retained::RegisteredForkBirth};

        let image = self.database.options.parent_roots.image_of_head(&log.db, &observed.head).await?.ok_or_else(invalid_restore)?;
        let birth = RegisteredForkBirth::current(self.database.store.as_ref(), self.database.options.database).await?
            .ok_or_else(birth_evidence_missing)?;
        if !floor_step::stands_on_birth(birth.image() == &image, matches!(birth.fork().cut, ForkCut::DeclaredLoss { .. })) {
            return Err(invalid_restore());
        }
        let (opened, selected) = rtdb_fold_persisted::catalog::roots::open_fork_birth(&birth, &self.database.catalogs).await?;
        let installed = &self.database.require_prefix()?.transactions.head().meta;
        let own = opened.meta.birth_edge() == installed.birth_edge() && opened.meta.lineage_id() == installed.lineage_id();
        let position = floor_step::birth_floor(own, Some(version.0), selected.basis.version().0).ok_or_else(invalid_restore)?;
        let time_micros = record_step::recorded_time(selected.system_time.0);
        Ok((RestorableFloor { position, time_micros }, None))
    }

    async fn loss_floor(&self, log: &DatabaseLog, observed: &HeadObservation, predecessor: [u8; 16], root_lsn: Lsn) -> Result<RestorableFloor> {
        let birth = self.fork_birth_proof(log, observed, root_lsn).await?;
        let fork = birth.forked(log.facts())?.ok_or_else(invalid_restore)?;
        let rtdb_history::lineage::ForkOrigin::SucceedsLoss { lost, start } = fork.origin() else {
            return Err(invalid_restore());
        };
        let point = match start {
            rtdb_history::lineage::LossStart::Empty => None,
            rtdb_history::lineage::LossStart::At(point) => Some(point),
        };
        let signed = LossBirth {
            own: fork.child().0 == log.database().into_bytes(), succeeds: lost.0 == predecessor,
            cut: point.map(|point| point.cut.basis.version.0),
        };
        let root = match (point, fork.import_cut()) {
            (None, _) => LossRoot::Unread,
            (Some(_), Some(cut)) => {
                let cold = rtdb_fold_persisted::durable_roots::birth_object(
                    self.database.store.as_ref(), self.database.options.database,
                ).await?.ok_or_else(birth_evidence_missing)?;
                let ColdRoot::Imported(imported) = cold.decode()? else { return Err(invalid_restore()) };
                let genesis = &birth.witness.genesis;
                LossRoot::Imported {
                    signed: cut.agrees(
                        logkeeper_contract::root_digest(&cold.root), log.database().into_bytes(),
                        imported.predecessor().into_bytes(), imported.birth_version().0, imported.root_publish.t_through.0,
                    ),
                    placed: fork.open_import(genesis.base.0, birth.frame.opening.header.coordinates()?).is_some(),
                    owned: imported.lost.is_some() || (imported.owner == log.database()
                        && matches!(cold.basis, rtdb_log::RootBasis::Empty)
                        && matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty { .. })),
                }
            }
            (Some(_), None) => LossRoot::Inherited(
                self.database.require_prefix()?.transactions.head().meta.inherited_birth_version().map(|version| version.0),
            ),
        };
        let position = floor_step::loss_floor(signed, root).ok_or_else(invalid_restore)?;
        Ok(RestorableFloor { position, time_micros: point.and_then(|point| point.time_micros()) })
    }

    /// The version this database's own history begins at: the cut its fork parent's history was selected at, or a
    /// regional replacement's certified cut, which its `Imported` birth root names in place of an ancestor.
    async fn birth_version(&self) -> Result<Option<Version>> {
        if let Some(inherited) = self.database.require_prefix()?.transactions.head().meta.inherited_birth_version() {
            return Ok(Some(inherited));
        }
        let birth = rtdb_fold_persisted::durable_roots::birth_object(self.database.store.as_ref(), self.database.options.database).await?;
        Ok(match birth.map(|image| image.decode()).transpose()? {
            Some(ColdRoot::Imported(imported)) => Some(imported.birth_version()),
            _ => None,
        })
    }

    async fn fork_birth_proof(&self, log: &DatabaseLog, observed: &HeadObservation, root_lsn: Lsn) -> Result<SealedBirth> {
        let birth = observed.fork_birth(&log.db).map_err(log_anomaly)?;
        if let Some(birth) = birth {
            return Ok(birth);
        }
        if log.scoped_heads().is_some() {
            return Err(birth_evidence_missing());
        }
        use rtdb_reclaim_ledger::seal_archive::Archive;
        let options = &self.database.options;
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.now().replication());
        if let Some(birth) = rtdb_fold_persisted::history::evidence::archived_birth(&archive, |_| true).await? {
            return Ok(birth);
        }
        let at = next(root_lsn)?;
        if at > self.database.require_prefix()?.head {
            return Err(birth_evidence_missing());
        }
        let frame = log.observed_frame(observed, at).await?
            .into_option_or_loss()?
            .ok_or_else(birth_evidence_missing)?;
        SealedBirth::from_frame(frame)
    }

    /// Resolves an administrative TIME on the same surviving version line used by reads and forks.
    pub async fn resolve_restore_time(&self, log: &DatabaseLog, observed: &HeadObservation, time: Timestamp) -> Result<TerminalCut> {
        let (floor, _) = self.restore_floor(log, observed).await?;
        let opened = self.open_restore_basis(observed, floor, BasisRequest::AsOf(time)).await?;
        Ok(TerminalCut { position: opened.cut().position(), time_micros: opened.recorded_time().map(|time| time.0) })
    }

    async fn open_restore_basis(
        &self, observed: &HeadObservation, floor: RestorableFloor, request: BasisRequest,
    ) -> Result<rtdb_history::basis::OpenedBasis<()>> {
        let state = self.database.require_prefix()?;
        let head = state.transactions.head();
        let frontier = self.unwoken_version()?.map_or_else(|| state.stream.version(state.head), Ok)?;
        let basis = if floor_step::reads_recorded(
            matches!(observed.head.value, Head::Sealed { .. }), observed.cut.frame_digest.is_some(), self.unwoken_version()?.is_some(),
        ) {
            BasisHead::Recorded { version: frontier, time: observed.cut.time_micros.map(Timestamp) }
        } else {
            BasisHead::Applied(frontier)
        };
        let floor_time = floor.time_micros.map(Timestamp);
        let inherited = self.birth_version().await?.filter(|version| version.0 == floor.position)
            .map(|version| (version, floor_time));
        open_basis(head, &self.database.buffers, basis, request, Version(floor.position),
            Timestamp(port_step::time_or_least(floor.time_micros)), inherited, ()).await
    }

    /// Refuses a restore to `position` at or below an erase whose entry the ledger of its database retired. The refusal names the
    /// earliest version to which a restore still goes, once the masks of this head know of the retirement.
    async fn require_unretired_basis(&self, position: u64, floor: u64) -> Result<()> {
        let options = &self.database.options;
        let Err(refused) = rtdb_erase_ledger::retirement::require_lineage_basis(
            self.database.store.as_ref(), &options.domain, options.database, position,
        ).await else { return Ok(()) };
        Err(match self.require_named_erases(position, floor) {
            Err(named) if named.code == refused.code => named,
            _ => refused,
        })
    }

    /// Refuses a restore to `position` that can undo the wake of an erase whose entry is retired. Nothing names the rows of such
    /// an erase any more, so the restore could tell nobody of them. An erase of an ancestor counts from the version at which
    /// this history took it over. It is judged on the masks that the wakes are taken from, and before the record: a restore
    /// whose record stands is finished and never refused.
    pub(super) fn require_named_erases(&self, position: u64, floor: u64) -> Result<()> {
        use rtdb_history::row_deadline::restored_wake::earliest_restore;

        let head = self.database.erasure().masked(self.database.require_prefix()?.transactions.head())?;
        let Some(unnamed) = head.unnamed_erase_after(Version(position)) else { return Ok(()) };
        let refused = rtdb_erase_ledger::retirement::erase_retired();
        Err(match earliest_restore(unnamed.0, floor, self.restore_head()?.0) {
            Some(floor) => refused.with_remedy(rtdb_value::error::Remedy::CutBeforeFloor { floor }),
            None => refused,
        })
    }

    fn unwoken_version(&self) -> Result<Option<Version>> {
        let state = self.database.require_prefix()?;
        let meta = &state.transactions.head().meta;
        Ok(if meta.is_forked() && state.head == Lsn(0) { meta.inherited_birth_version() } else { None })
    }

    /// The version of the head that a restore meets.
    fn restore_head(&self) -> Result<Version> {
        let state = self.database.require_prefix()?;
        self.unwoken_version()?.map_or_else(|| state.stream.version(state.head), Ok)
    }

    pub fn at_restore_head(&self, version: Version) -> Result<bool> {
        Ok(order_step::at_head(version.0, self.restore_head()?.0))
    }

    /// What a restore to `cut` appends over this head. `rooted` says that a published root holds it.
    fn ordered_restore(&self, cut: Version, custody: bool, rooted: bool) -> Result<RestoreOrder> {
        Ok(order_step::ordered(cut.0, self.restore_head()?.0, custody, rooted))
    }

    pub async fn exact_restore_cut(&self, log: &DatabaseLog, to: TerminalCut) -> Result<(Option<Timestamp>, Option<RestoreCutProof>)> {
        let state = self.database.require_prefix()?;
        let head = state.transactions.head();
        let target = Version(to.position);
        let position = target.0;
        let frontier = if let Some(inherited) = self.unwoken_version()? {
            inherited
        } else {
            head.cut().basis.version().max(state.stream.version(state.head)?)
        };
        if target > frontier {
            return Err(unsealable_restore_cut());
        }
        let observed = log.observe_head().await.map_err(log_anomaly)?;
        let (floor, inherited) = self.restore_floor(log, &observed).await?;
        let opened = self.open_restore_basis(&observed, floor, BasisRequest::Exact(target)).await?;
        self.require_unretired_basis(position, floor.position).await?;
        let at_birth = self.birth_version().await?.is_some_and(|inherited| target <= inherited);
        let time = opened.recorded_time();
        if !plan_step::cut_time_agrees(to.time_micros, time.map(|time| time.0)) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_CUT, "The restore cut's time disagrees with its recorded time"));
        }
        let facts = CutFacts {
            position, floor: floor.position, floor_proof: inherited.is_some(), at_birth, at_head: self.at_restore_head(target)?,
        };
        Ok((time, self.cut_proof(log, target, facts, inherited).await?))
    }

    /// The proof that [`judge_step::evidence`] asks for of the cut at `target`. `inherited` came with the restorable floor.
    async fn cut_proof(
        &self, log: &DatabaseLog, target: Version, facts: CutFacts, inherited: Option<RestoreCutProof>,
    ) -> Result<Option<RestoreCutProof>> {
        Ok(match judge_step::evidence(facts) {
            CutEvidence::Floor => inherited,
            CutEvidence::Genesis => Some(RestoreCutProof::Genesis),
            CutEvidence::Head => None,
            CutEvidence::Foreign => return Err(unsealable_restore_cut()),
            CutEvidence::BirthMissing => return Err(missing_restore_evidence()),
            CutEvidence::Frame => {
                let view = self.database.write_view();
                let cut = rtdb_value::coord::Cut::new(log.database().into_bytes(), target.0);
                let evidence = view.original_home_frame(cut, view.cut_lsn(target)?, HomeFrameLookup::Parked(log), None).await?
                    .ok_or_else(|| Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The committed restore cut's seal is pending"))?;
                Some(RestoreCutProof::Exact(ExactRestoreCut {
                    frame: evidence.frame.encode()?,
                    seal: restore_seal(evidence.digest(), evidence.witness)?,
                }))
            }
        })
    }

    /// The restore that `retry` recorded. One that was given up answers [`crate::errors::RESTORE_GIVEN_UP`].
    pub async fn recorded_restore(&self, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        Ok(self.saved_restore(retry).await?.and_then(SavedRestore::into_rewind))
    }

    async fn stored_receipt(&self, retry: [u8; 32]) -> Result<Option<StoredReceipt>> {
        let options = &self.database.options;
        let stored = receipt_seals::restore(self.database.store.as_ref(), &options.domain, options.database, &retry).await?;
        stored.map(|bytes| StoredReceipt::decode(
            &bytes, options.database, retry, self.database.db_log.facts(), self.database.db_log.replication(),
        )).transpose()
    }

    /// The receipt of `retry`. One that was given up answers [`crate::errors::RESTORE_GIVEN_UP`].
    async fn saved_restore(&self, retry: [u8; 32]) -> Result<Option<SavedRestore>> {
        match self.stored_receipt(retry).await? {
            Some(StoredReceipt::Saved(saved)) => Ok(Some(saved)),
            Some(StoredReceipt::GivenUp) => Err(given_up_restore()),
            None => Ok(None),
        }
    }

    pub async fn recorded_stamped_head(&self, retry: [u8; 32]) -> Result<Option<RecordedHeadRestore>> {
        Ok(match self.stored_receipt(retry).await? {
            Some(StoredReceipt::Saved(SavedRestore::Stamp(recorded))) => Some(recorded),
            Some(StoredReceipt::Saved(SavedRestore::Rewind(_)) | StoredReceipt::GivenUp) | None => None,
        })
    }

    /// The stamp that `retry` recorded, if the head shows it. A pending restore hides the head, and the answer is unknown then.
    pub async fn visible_stamped_head(&self, log: &DatabaseLog, retry: [u8; 32]) -> Result<Option<RecordedHeadRestore>> {
        let Some(receipt) = self.recorded_stamped_head(retry).await? else { return Ok(None) };
        let observed = log.observe_head().await.map_err(|refusal| log_anomaly(refusal).with_prior_use_unknown())?;
        Ok(receipt.shown_by(&observed).then_some(receipt))
    }

    /// The restore that `retry` recorded, if the head shows it. A receipt whose head cannot be read answers an unknown
    /// outcome, never "restored" and never "not restored".
    pub async fn visible_restore(&self, log: &DatabaseLog, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        let Some(recorded) = self.recorded_restore(retry).await? else { return Ok(None) };
        let observed = log.observe_head().await.map_err(|refusal| log_anomaly(refusal).with_prior_use_unknown())?;
        Ok(recorded.shown_by(log, &observed)?.then_some(recorded))
    }

    /// The cut time published with a parked head and checked by terminal sealing.
    /// At a scoped restore marker it is the reported cut time, if the cut had one.
    /// Elsewhere it is the latest batch time through the cut, if any.
    pub async fn restore_cap_time(&self, version: Version) -> Result<Option<Timestamp>> {
        surviving_data_time(self.database.require_prefix()?.transactions.head(), &self.database.buffers, version).await
    }

    /// The head's last restore, from its fold.
    pub fn last_restored(&self) -> Result<Option<Restored>> {
        let meta = &self.database.require_prefix()?.transactions.head().meta;
        Ok(meta.restores().last().map(|restore| Restored {
            cap: restore.cap, at: restore.through, root: restore.root,
        }))
    }
}

fn unsealable_restore_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The restore cut identifies no committed frame")
}

fn missing_restore_evidence() -> Anomaly {
    Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The restore cut's evidence is unavailable")
}


fn unrooted_restore() -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORE_UNROOTED, "A rewind needs a published root")
}

/// Why a restore is given up.
enum GivenUpBy<'r> {
    /// Its own segment lost its keepers, under the operator's evidence.
    Loss(&'r logkeeper_contract::LossEvidence),
    /// The order under this key was refused for good.
    Refusal([u8; 32]),
}

/// The calls of [`give_up_run`].
struct GiveUpPort<'r, 'a> {
    forks: &'r mut Forks<'a>,
    log: &'r DatabaseLog,
    by: GivenUpBy<'r>,
    /// The parked head that the refused order would replace.
    base: Option<Versioned<Head>>,
    lost: Option<rtdb_log::LostRestore<'r>>,
}

impl GiveUpPort<'_, '_> {
    async fn run(self) -> Result<bool> {
        let hidden = matches!(self.by, GivenUpBy::Loss(_));
        let Ok((end, _)) = drive(lent(give_up_run::begin(hidden), self), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(give_up_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| match refusal {
            give_up_run::Refusal::Failed(error) => error,
            give_up_run::Refusal::Stray => invalid_restore(),
        })
    }

    async fn answer(&mut self, ask: give_up_run::Ask) -> Result<give_up_run::Told<Anomaly>> {
        use give_up_run::{Ask, Told};

        let log = self.log;
        match ask {
            Ask::Judge => return self.judge().await,
            Ask::Word => {
                let (base, retry) = match (&self.by, &self.lost, &self.base) {
                    (GivenUpBy::Loss(_), Some(lost), _) => (&lost.base, lost.retry),
                    (GivenUpBy::Refusal(retry), _, Some(base)) => (base, *retry),
                    _ => return Err(invalid_restore()),
                };
                self.forks.store_given_up(log, base, retry).await?;
                return Ok(Told::Done);
            }
            Ask::Release => {
                let lost = self.lost.take().ok_or_else(invalid_restore)?;
                let segment = lost.segment.id;
                lost.release().await?;
                tracing::warn!(database = %log.database(), segment = %format_args!("{:032x}", segment.0),
                    "A declared loss gave up a pending restore whose own segment lost its keepers; the database is as it was before that restore");
            }
        }
        Ok(Told::Done)
    }

    /// Whether the restore can be given up: its own segment is proven lost, or its order was refused and hides no head.
    async fn judge(&mut self) -> Result<give_up_run::Told<Anomaly>> {
        use give_up_run::Told;

        let log = self.log;
        let evidence = match self.by {
            GivenUpBy::Loss(evidence) => evidence,
            GivenUpBy::Refusal(_) => return self.judge_refusal().await,
        };
        match log.hidden_restore(evidence).await? {
            rtdb_log::HiddenRestore::Settles => return Ok(Told::Settles),
            rtdb_log::HiddenRestore::Unproven { refusal, .. } => return Err(log_anomaly(refusal)),
            rtdb_log::HiddenRestore::Lost(lost) => self.lost = Some(lost),
        }
        Ok(Told::Open)
    }

    async fn judge_refusal(&mut self) -> Result<give_up_run::Told<Anomaly>> {
        use give_up_run::Told;

        let log = self.log;
        let standing = match log.scoped_heads() {
            Some(_) => Some(log.standing_retry().await?.is_some()),
            None => None,
        };
        if restore_step::leaves_nothing(standing) { return Ok(Told::Settles); }
        let base = log.head().await.map_err(log_anomaly)?;
        if !matches!(base.value, Head::Sealed { .. }) { return Ok(Told::Settles); }
        self.base = Some(base);
        Ok(Told::Open)
    }
}

/// The calls of [`word_run`] for the order `retry`.
struct WordPort<'r, 'a> {
    forks: &'r mut Forks<'a>,
    log: &'r DatabaseLog,
    /// The parked head that the restore would replace.
    base: &'r Versioned<Head>,
    retry: [u8; 32],
    /// What the word is stored with, whose keys come after it.
    publication: Option<super::flush::Publication>,
}

impl WordPort<'_, '_> {
    async fn answer(&mut self, ask: word_run::Ask) -> Result<word_run::Told<Anomaly>> {
        use word_run::{Ask, Told};

        let (log, base, retry) = (self.log, self.base, self.retry);
        match ask {
            Ask::Base => {
                if self.forks.database.seat.phase.writer().is_some() {
                    return Err(Anomaly::from_code(crate::errors::RESTORE_AWAKE, "An awake writer restores with restore_to"));
                }
                self.forks.database.check_quarantine(log).await?;
                self.forks.open_restore_base(log, base).await?;
                let epoch = AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?;
                self.publication = Some(self.forks.database.flush_read().publications_under(epoch)?.publication());
            }
            // A repeat writes the same bytes, which the store accepts, and so publishes what an interrupted call left out.
            Ask::Store => {
                let publication = self.publication.as_ref().ok_or_else(invalid_restore)?;
                let options = &self.forks.database.options;
                let word = GivenUpRestore { database: *log.database().as_bytes(), retry };
                receipt_seals::record_restore(
                    publication.store.as_ref(), &options.domain, options.database, &retry, word.encode()?,
                ).await?;
            }
            Ask::Look => {
                let options = &self.forks.database.options;
                let found = receipt_seals::restore(self.forks.database.store.as_ref(), &options.domain, options.database, &retry).await?;
                return Ok(Told::Receipt(found.is_some_and(|word| !word.starts_with(GIVEN_UP_FORMAT))));
            }
            Ask::Keys => { self.publication.as_ref().ok_or_else(invalid_restore)?.keys.publish().await?; }
        }
        Ok(Told::Done)
    }
}

/// The calls of [`mark_run`] for the order `retry`.
struct MarkPort<'r, 'a> {
    options: &'r crate::WriterOptions,
    registers: &'a rtdb_log::scoped_head::ScopedHeadRegisters,
    log: &'r DatabaseLog,
    expected: HeadVersion,
    retry: [u8; 32],
    predecessor_epoch: u64,
    /// The head that the last read found bare. Only this one is marked.
    base: Option<rtdb_log::scoped_head::UnmarkedBase<'a>>,
    begun: Option<rtdb_log::scoped_head::BegunRestore<'a>>,
}

impl MarkPort<'_, '_> {
    async fn answer(&mut self, ask: mark_run::Ask) -> Result<mark_run::Told<Anomaly>> {
        use mark_run::{Ask, Told};
        use rtdb_log::scoped_head::RestoreStart;

        let options = self.options;
        Ok(match ask {
            Ask::Read { .. } => match self.registers.start_restore(&self.log.db, self.expected, self.retry, self.predecessor_epoch)
                .await.map_err(log_anomaly)? {
                RestoreStart::Pending(begun) => {
                    self.begun = Some(begun);
                    Told::Stands
                }
                RestoreStart::Unmarked(base) => {
                    self.base = Some(base);
                    Told::Bare
                }
            },
            Ask::Arm { .. } => {
                if let Some(reporter) = &options.due_reporter {
                    let at_micros = record_step::review_at(options.wall.now().as_micros(), RESTORE_REVIEW_MICROS);
                    reporter.arm_restore(options.database, at_micros).await?;
                }
                Told::Done
            }
            Ask::Mark { .. } => match self.base.take().ok_or_else(invalid_restore)?.mark().await.map_err(log_anomaly)? {
                Some(begun) => {
                    self.begun = Some(begun);
                    Told::Stands
                }
                None => Told::Moved,
            },
        })
    }
}

/// The calls of [`parked_drop_run`] for the segment under the parked head `base`, whose root is `checkpoint`.
struct ParkedDropPort<'r> {
    database: &'r super::WriterCore,
    log: &'r DatabaseLog,
    base: &'r Versioned<Head>,
    checkpoint: &'r logkeeper_contract::Checkpoint,
    /// The segment as its keepers describe it.
    segment: Option<SegmentRef>,
    /// Its key is destroyed for good.
    gone: bool,
    /// Why nobody can say what is left of it.
    unclear: Option<Refusal>,
}

impl ParkedDropPort<'_> {
    /// The segment and the positions of its drop. The keepers' description says what came before it.
    fn drop_row(&self) -> (logkeeper_contract::SegmentId, rtdb_reclaim_ledger::collection::SegmentExtent) {
        use rtdb_reclaim_ledger::collection::SegmentExtent;

        let through = self.checkpoint.through;
        match &self.segment {
            Some(segment) => (segment.id, SegmentExtent::fenced(&segment.genesis, through)),
            None => {
                let header = self.checkpoint.genesis();
                (header.id(), SegmentExtent { base: header.base.0, end: through.0, begins_log: false, predecessor: None })
            }
        }
    }

    fn described(&self) -> Result<&SegmentRef> { self.segment.as_ref().ok_or_else(invalid_restore) }

    fn found(&mut self, probe: Option<rtdb_log::SegmentRetirementProbe>) -> parked_drop_run::Found {
        use parked_drop_run::Found;
        use rtdb_log::{SegmentKeyState, SegmentRetirementProbe};

        match probe {
            None => Found::None,
            Some(SegmentRetirementProbe::Tombstoned { opened }) => {
                (self.segment, self.gone) = (opened, true);
                Found::Gone { described: self.segment.is_some() }
            }
            Some(SegmentRetirementProbe::Undropped { segment, key: SegmentKeyState::Live }) => {
                self.segment = Some(segment);
                Found::Live
            }
            Some(SegmentRetirementProbe::Undropped { segment, key }) => {
                (self.segment, self.unclear) = (Some(segment), Some(SegmentRetirementProbe::unresolved_refusal(&key, None)));
                Found::Unclear { described: true }
            }
            Some(SegmentRetirementProbe::Unresolved { key, keeper }) => {
                self.unclear = Some(SegmentRetirementProbe::unresolved_refusal(&key, keeper.as_ref()));
                Found::Unclear { described: false }
            }
        }
    }

    async fn act(&mut self, ask: parked_drop_run::Ask) -> Result<parked_drop_run::Told<Anomaly>> {
        use parked_drop_run::{Ask, Told};

        let Self { database, log, base, checkpoint, gone, .. } = *self;
        let store = database.store.as_ref();
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(store);
        let (id, extent) = self.drop_row();
        match ask {
            Ask::Probe => {
                let probe = super::cut_evidence::probe_parked_segment(log, store, &database.options, checkpoint)
                    .await.map_err(log_anomaly)?;
                return Ok(Told::Found(self.found(probe)));
            }
            Ask::Owe => {
                records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(id.0), extent).await?;
                if gone { let _ = records.settle_observed_tombstone(log, id, extent).await?; }
            }
            Ask::Older => return Ok(Told::Yes(crate::recovery::walk_covered_predecessors(log, store, self.described()?, None).await?)),
            Ask::Outstanding => {
                let owed = records.outstanding_segment_drops(log.database()).await?;
                return Ok(Told::Yes(owed.iter().any(|(_, record)| record.extent.end < extent.base)));
            }
            Ask::Tiled => {
                let retirements = records.segment_retirements(log.database()).await?;
                return Ok(Told::Yes(rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                    &retirements, Uuid::from_u128(id.0), extent.base, extent.end,
                )));
            }
            // A park that stopped between its seal and its register write left this root pending.
            Ask::Register => {
                let selected = records.read_root_register(log.database()).await?.map(|register| register.selects_seal(checkpoint));
                if admit_step::awaits_register(selected) {
                    rtdb_fold_persisted::durable_roots::register_woken_root(
                        store, log.database(), AppendAuthority::succeeding(base).ok_or_else(invalid_restore)?, checkpoint,
                    ).await?;
                }
            }
            Ask::Drop => database.write_view().drop_parked_history(log, self.described()?, checkpoint).await?,
        }
        Ok(Told::Done)
    }
}

/// The head of an awake writer, flushed into a registered root. The restore's record is appended over it.
struct FlushedPoint {
    head: rtdb_fold_persisted::head::HeadState,
    registered: RegisteredRetainedRoot,
    /// The system time of the version that the restore goes back to.
    cap: Timestamp,
}

/// Why the segment under a parked head was not dropped. `unclear` is why nobody can say what is left of it.
fn undropped(refusal: parked_drop_run::Refusal<Anomaly>, unclear: Option<Refusal>) -> Anomaly {
    match refusal {
        parked_drop_run::Refusal::Failed(error) => error,
        parked_drop_run::Refusal::Retained => Anomaly::from_code(
            crate::errors::PARK_TAIL_RETAINED, "An older segment is still unretired ahead of the parked restore segment",
        ),
        parked_drop_run::Refusal::Unclear => log_anomaly(unclear.unwrap_or(Refusal::Unreachable)),
        parked_drop_run::Refusal::Stray => invalid_restore(),
    }
}

fn no_rewind(refusal: rewind_run::Refusal<Anomaly>) -> Anomaly {
    match refusal {
        rewind_run::Refusal::Failed(error) => error,
        rewind_run::Refusal::Unfit | rewind_run::Refusal::Used | rewind_run::Refusal::Stray => invalid_restore(),
    }
}

/// The restore of an awake writer to the system time `asked`, up to its record.
struct AwakePort<'r, 'd> {
    forks: &'r mut Forks<'d>,
    asked: Timestamp,
    /// Holds the chosen cut across the flush, so that compaction, a floor raise and a trim honour it (C15-10).
    pin: Option<super::read_pins::ReadPin>,
    /// The recorded time of the chosen cut.
    recorded: Option<Timestamp>,
    point: Option<FlushedPoint>,
    /// The restorable floor as the last judgment read it.
    floor: u64,
}

impl AwakePort<'_, '_> {
    /// Orders the asked cut against the head as it is, under the seat's own epoch.
    async fn judge(&mut self) -> Result<rewind_run::Told<Anomaly>> {
        use rewind_run::Told;

        let forks = &mut *self.forks;
        let writer_epoch = forks.database.authority()?;
        let seat = forks.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        let observed = log.observe_head().await.map_err(log_anomaly)?;
        if admit_step::seat_stands(seat.epoch.0, writer_epoch.epoch.0, seat.matches_observed(&observed)) {
            let history = forks.database.fork_history();
            let (floor, _) = history.restore_floor(log, &observed).await?;
            let selected = history.open_restore_basis(&observed, floor, BasisRequest::AsOf(self.asked)).await?;
            let position = selected.cut().position();
            self.recorded = selected.recorded_time();
            self.pin = Some(forks.database.read_pins.pin(Version(position), self.recorded.unwrap_or(Timestamp::MIN)));
            forks.require_restorable_lane_history(log, &observed.head, Version(position), floor.position).await?;
            history.require_unretired_basis(position, floor.position).await?;
            return Ok(Told::Ordered(history.ordered_restore(selected.cut().version(), false, true)?));
        }
        Err(rtdb_log::no_writer())
    }

    fn place(&self) -> Result<rewind_run::Told<Anomaly>> {
        let at = self.forks.database.seat.phase.writer().ok_or_else(rtdb_log::no_writer)?.next;
        Ok(rewind_run::Told::Stands { last: self.forks.database.require_prefix()?.head.0, at: at.0 })
    }

    async fn answer(&mut self, ask: rewind_run::Ask) -> Result<rewind_run::Told<Anomaly>> {
        use rewind_run::{Ask, Told};

        let forks = &mut *self.forks;
        match ask {
            Ask::Judge => return self.judge().await,
            Ask::Flush => {
                let observed = forks.database.require_prefix()?.stream.version(forks.database.require_prefix()?.head)?;
                let (registered, _) = forks.local_retained_root_covering(observed).await?;
                let head = forks.database.require_prefix()?.transactions.head().clone();
                if !head.live().last_writes().is_empty() {
                    return Err(Anomaly::from_code(crate::errors::RESTORE_UNFLUSHED,
                        "Rows remain above the restore's flush; restore again"));
                }
                self.point = Some(FlushedPoint { head, registered, cap: Timestamp(port_step::time_or_least(self.recorded.map(|time| time.0))) });
            }
            Ask::Keep { position } => {
                let seat_log = &forks.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log;
                let rechecked = seat_log.observe_head().await.map_err(log_anomaly)?;
                let history = forks.database.fork_history();
                let (rechecked_floor, _) = history.restore_floor(seat_log, &rechecked).await?;
                require_kept_basis(rechecked_floor.position, position)?;
                history.open_restore_basis(&rechecked, rechecked_floor, BasisRequest::Exact(Version(position))).await?;
                forks.require_restorable_lane_history(seat_log, &rechecked.head, Version(position), rechecked_floor.position).await?;
                self.floor = rechecked_floor.position;
            }
            Ask::Place => return self.place(),
            Ask::Erases => forks.database.erasure_work().refresh_ledgers_now().await?,
            Ask::Name { position } => forks.database.fork_history().require_named_erases(position, self.floor)?,
        }
        Ok(Told::Done)
    }
}

/// The restore of the parked head `base` to the ordered cut `to`, up to its record. The mark hides that head.
struct HiddenPort<'r, 'd> {
    forks: &'r mut Forks<'d>,
    log: &'r DatabaseLog,
    base: &'r Versioned<Head>,
    /// The private head that the attempt works on.
    working: HeadVersion,
    to: TerminalCut,
    order: RestoreOrder,
    /// The place that the record takes.
    at: Lsn,
    /// The recorded time of the cut and the evidence that the record names for it.
    time: Option<Timestamp>,
    proof: Option<RestoreCutProof>,
    /// The restorable floor in force on `base`.
    floor: u64,
}

impl HiddenPort<'_, '_> {
    async fn answer(&mut self, ask: rewind_run::Ask) -> Result<rewind_run::Told<Anomaly>> {
        use rewind_run::{Ask, Told};

        let (log, base) = (self.log, self.base);
        let forks = &mut *self.forks;
        match ask {
            Ask::Judge => {
                (self.time, self.proof) = forks.database.fork_history().exact_restore_cut(log, self.to).await?;
                self.floor = RestorableFloor::from_head(base).map_err(log_anomaly)?.position;
                forks.require_restorable_lane_history(log, base, Version(self.to.position), self.floor).await?;
                return Ok(Told::Ordered(self.order));
            }
            // The head is parked, so every row of it is in its root.
            Ask::Flush => {}
            Ask::Keep { position } => self.keep(position).await?,
            Ask::Place => return Ok(Told::Stands { last: forks.database.require_prefix()?.head.0, at: self.at.0 }),
            // This reading covers every erase that the restore follows. The hold party stops a new hold and not an erase. An
            // ancestor can still erase: its entry stands in its own ledger, and every read and every finisher of this
            // restore takes it from there. This database's own erase needs the head, which the mark hides.
            Ask::Erases => forks.database.erasure_work().refresh_ledgers_now().await?,
            Ask::Name { position } => forks.database.fork_history().require_named_erases(position, self.floor)?,
        }
        Ok(Told::Done)
    }

    /// A head in the register is hidden by the mark. Without one, the bare head can still have moved.
    async fn keep(&mut self, position: u64) -> Result<()> {
        let log = self.log;
        if log.scoped_heads().is_none() {
            let current = log.head().await.map_err(log_anomaly)?;
            if !evidence_step::unmoved(current.version.0, self.working.0) { return Err(head_moved()); }
            require_kept_basis(RestorableFloor::from_head(&current).map_err(log_anomaly)?.position, position)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_receipt_refuses_format_v2_without_predecessor_marker() {
        let legacy = b"RTDB-RESTORED\x02\xa0";
        assert_eq!(RecordedRestore::decode(
            legacy, Uuid::from_u128(1), [2; 32], &rtdb_history::frame_facts::AlignedFacts, logkeeper_contract::Replication::Standard,
        ).unwrap_err().code.name, "rtdb/restore-evidence");
    }

    #[test]
    fn restore_receipt_refuses_format_v3_without_sealed_restore_opening() {
        let legacy = b"RTDB-RESTORED\x03\xa0";
        assert_eq!(RecordedRestore::decode(
            legacy, Uuid::from_u128(1), [2; 32], &rtdb_history::frame_facts::AlignedFacts, logkeeper_contract::Replication::Standard,
        ).unwrap_err().code.name, "rtdb/restore-evidence");
    }
}

/// A rewind's frame, a G3 restore record: it touches every unit (§2.10-H.1.1).
struct Rewind;

impl rtdb_lineage::lineage::fork_fence::FrameClass for Rewind {
    fn gated(&self) -> Result<Option<rtdb_lineage::lineage::fork_fence::GatedFrame>> {
        Ok(Some(rtdb_lineage::lineage::fork_fence::GatedFrame::Restore))
    }
}

/// The gate ticket of a rewind sent at `at`: refused `ErasureFenced` while any instance applies to this member.
async fn rewind_ticket(
    gate: &rtdb_lineage::lineage::fork_fence::FenceGate, at: Lsn,
) -> Result<rtdb_lineage::lineage::fork_fence::GateTicket> {
    use rtdb_lineage::{lineage::fork_fence::GateCheck, lineage::fork_fence::FenceGate};
    match gate.check(&FenceGate::classify([Rewind])?, |_, _| None, at).await? {
        GateCheck::Admitted(ticket) => Ok(ticket),
        // A rewind is a gated restore record, so without a ticket it is not sent.
        GateCheck::Exempt => Err(invalid_restore()),
    }
}
