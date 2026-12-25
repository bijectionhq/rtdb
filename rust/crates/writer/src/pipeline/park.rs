//! Park on the head register (SPEC r4 §3.3, §9 Q3): stop, flush, cut a root exact at the head, fence only to learn the
//! recovered end, then `seal(Cold { root, through })`. Nothing touches the log between the fence and the seal.

use crate::due::{Disposition, DueSet};
use rtdb_fold_persisted::durable_roots::{ColdImage, RootRef, publication::put_cold};
use rtdb_log::{ComparedEnd, RecoveredEnd, fenced_end, no_writer, scoped_head::RecordedCut};
use rtdb_log::write_anomaly;
use logkeeper_contract::{Head, HeadVersion, KeyDigest, Lsn, Refusal, TenureEvidence, TenureSigner, Versioned, WriteError};
use rtdb_value::error::{Anomaly, Kind, Result, UnavailableKind};

use super::{
    AppendAuthority, WriterCore,
    flush::CutRoot,
    seat::{SeatLifecycle, fence_follows, fence_sent, move_keeps_writer},
};

fn tail_moving() -> Anomaly {
    Anomaly::from_code(crate::errors::PARK_TAIL_MOVING,
        "The fence recovered an end past the parked root, which a fenced writer cannot fold; fail the database over")
}

/// What `seal(Cold { root, through, chain })` installs, and what the parked database owes. The end is the recovered end
/// of the writer's segment, with the log's chain digest there, which the fence certificate binds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColdParked {
    /// The root the head parks on; its object is written once the seal gives it a basis.
    pub root: CutRoot,
    pub end: ComparedEnd,
    pub due: DueSet,
    pub owes_maintenance: bool,
    /// The first record past a suspension's fence that commits more than erasure.
    pub non_erase_at: Option<u64>,
    pub(super) recorded: RecordedCut,
    /// Taken before the fence by the writer that cut the root. Only that writer can seal and register it.
    pub(super) admission: rtdb_reclaim_ledger::collection::ParkAdmission,
}

/// The prepared final root and the segment authority that can certify it before a park fences.
pub struct ParkImage<'a> {
    pub database: uuid::Uuid,
    pub epoch: rtdb_value::coord::WriterEpoch,
    pub root: &'a RootRef,
    pub segment: logkeeper_contract::SegmentId,
    pub signer: TenureSigner,
    pub evidence: TenureEvidence,
}

/// Certifies the exact root while the writer has closed admission and still holds its tenure.
#[async_trait::async_trait]
pub trait CertifyPark: Send + Sync {
    async fn certify(&self, image: ParkImage<'_>) -> Result<()>;
}

/// What a writer does before it fences its own segment for a move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveBasis {
    /// It finishes an erase that it owes and confirms the end of its log, both of which read records.
    Settled,
    /// Neither, for a node that cannot open its records. A writer that is still recovering an append can also go this way.
    /// The successor replays the fenced log to its end and finishes the erase before it serves, as after a node's death.
    /// Nothing acknowledged rests on the difference: the fence closes the log above every acknowledged write.
    Unread,
}

/// What a writer's attempt to fence its own segment for a move left of it.
#[derive(Debug)]
pub enum FencedForMove {
    /// The keepers confirmed the fence, and the writer is withdrawn.
    Fenced(MoveCut),
    /// The attempt failed before any fence was sent. The writer still holds its seat, and its database is served as before.
    NotFenced(Anomaly),
    /// The segment may be closed: a fence was sent, or one had been seen, and nothing confirms it. The writer is
    /// withdrawn. A writer that lost its seat before the fence also answers this.
    Unknown(Anomaly),
}

impl FencedForMove {
    /// The cut a successor seals over, or why there is none.
    pub fn confirmed(self) -> Result<MoveCut> {
        match self {
            Self::Fenced(cut) => Ok(cut),
            Self::NotFenced(error) | Self::Unknown(error) => Err(error),
        }
    }
}

/// The checked Hot predecessor and recovered end of a confirmed voluntary fence.
#[derive(Debug)]
pub struct MoveCut {
    version: HeadVersion,
    writer: KeyDigest,
    end: Lsn,
}

impl MoveCut {
    pub fn version(&self) -> HeadVersion { self.version }
    pub fn writer(&self) -> KeyDigest { self.writer }
    pub fn end(&self) -> Lsn { self.end }
}

/// The control data selected by an exact writer Park.
pub enum ParkControl {
    Suspension { expected: logkeeper_contract::HeadVersion, standing: bytes::Bytes },
    Move { expected: logkeeper_contract::HeadVersion, id: uuid::Uuid, envelope: bytes::Bytes },
}

impl ColdParked {
    pub fn recorded_cut(&self) -> RecordedCut { self.recorded }
}

impl WriterCore {
    /// Returns the single writer's authority once home holds the full history for a park.
    pub(super) async fn prepare_park(&mut self) -> Result<AppendAuthority> {
        self.refresh().await?;
        Ok(self.settled_prefix()?.authority)
    }
}

impl SeatLifecycle<'_> {
    /// What a park makes of `error`. A round that finds records above the log's commit names no head, which any read
    /// answers [`UnavailableKind::LogUnavailable`]; to a park, before its fence, that is the tail moving, and it refuses
    /// as such.
    async fn tail_moving_or(&self, error: Anomaly) -> Anomaly {
        match self.database.db_log.fresh_head().await {
            Ok(rtdb_log::segment_log::FreshHead::Uncommitted) if error.is(&Kind::Unavailable(UnavailableKind::LogUnavailable)) => tail_moving(),
            _ => error,
        }
    }

    /// Stops admitting writes, flushes, and cuts a root exact at the head from what is flushed, while this writer still
    /// holds its segment; then fences the segment only to learn the end it recovered. The writer is withdrawn: its
    /// segment accepts no more appends. [`SeatLifecycle::seal_parked`] then installs the root.
    /// An end past the root, which an append that timed out yet reached a keeper causes, refuses
    /// `rtdb/park-tail-moving`: the fenced writer cannot fold it, so the database fails over instead.
    /// A root register that already covers a cut past the head refuses `rtdb/root-regressed` before the fence, and the
    /// writer keeps serving.
    pub async fn park_cold(&mut self) -> Result<ColdParked> {
        self.park_cold_with(None).await
    }

    pub(crate) async fn park_cold_with(&mut self, certify: Option<&dyn CertifyPark>) -> Result<ColdParked> {
        let writer_epoch = match self.database.prepare_park().await {
            Ok(writer_epoch) => writer_epoch,
            Err(error) => return Err(self.tail_moving_or(error).await),
        };
        let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
        let opened = self.begin_parking()?;
        let parked = async {
            self.database.erasure_work().finish_owed_erasure().await?;
            let owes_maintenance = self.database.flush_writer().flush_down(writer_epoch).await?;
            self.database.refresh().await?;
            if !self.database.flush_read().settled_for_flush(writer_epoch)? {
                return Err(Anomaly::from_code(crate::errors::PARK_UNSETTLED,
                    "A write is still applying or awaiting settlement; park again once it settles"));
            }
            self.database.flush_writer().cover_before_park(writer_epoch).await?;
            self.drop_rolled_for_park(writer_epoch).await?;
            self.database.flush_writer().open_for_checkpoint(writer_epoch).await?;
            let end = self.database.require_prefix()?.head;
            let non_erase_at = self.database.write_view().non_erase_through(end).await?;
            // The register's own refusal would come once the head is Cold, where every later wake would meet it again.
            let admission = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref())
                .admit_park(self.database.options.database, writer_epoch, end.0).await?;
            let through = self.database.require_prefix()?.stream.version(end)?;
            let chain = self.database.flush_read().chain_at(through).await?;
            let last_masking = self.database.flush_read().last_masking().await?.min(end);
            let history_floor = super::flush::history_floor_in_force(&seat.log).await?;
            let applied = &self.database.require_prefix()?.transactions.head().meta;
            let (reached, window) = (applied.head().system_time, applied.readable_window());
            let lane = self.database.history_lane(reached, window).await?;
            let root = self.database.flush_writer().cut_root(writer_epoch, end, chain, last_masking, history_floor, lane, Vec::new()).await?;
            let (_, due) = self.database.erasure().due_report(root.through != opened, Disposition::Parked).await?;
            let frame = self.database.write_view().adapter_frame_digest(through.0).await?;
            let time = self.database.fork_history().restore_cap_time(through).await?;
            let recorded = RecordedCut::parked(time.map(|time| time.0), frame);
            let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
            if seat.epoch != writer_epoch.epoch || !seat.matches_observed(&observed) {
                return Err(no_writer());
            }
            // The parked segment drops under this root with no writer left to settle a restore.
            self.database.require_settled_restore(&observed)?;
            if let Some(certify) = certify {
                let certified = async {
                    let (signer, evidence) = seat.writer.tenure().await.map_err(rtdb_log::log_error)?;
                    certify.certify(ParkImage {
                        database: seat.log.database(), epoch: writer_epoch.epoch, root: &root,
                        segment: seat.segment().id, signer, evidence,
                    }).await
                }.await;
                certified.map_err(|error| {
                    Anomaly::from_code(Kind::Busy(rtdb_value::error::BusyKind::UncertifiedCoverage).code(),
                        "The final park image could not be certified")
                        .with_context("recovery_error", error.to_string().into())
                })?;
            }
            seat.writer.keep_votes().await;
            // Until the park seal records the closed segment, Logkeeper serves its committed frames only before the fence.
            if certify.is_some() {
                let latest = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
                if seat.epoch != writer_epoch.epoch || !seat.matches_observed(&latest) {
                    return Err(no_writer());
                }
            }
            self.database.write_view().keep_segment_evidence(writer_epoch, &seat.log, &seat.segment(), end).await?;
            seat.stand().mark_fenced();
            let fenced = RecoveredEnd::of(seat.log.verifier.as_ref(), &seat.segment(),
                seat.log.maintenance.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
            self.database.writes().withdraw_writer();
            if fenced.end() != end {
                return Err(tail_moving());
            }
            let Some(end) = fenced.compared(&self.database.require_prefix()?.consumed()) else {
                return Err(Anomaly::from_code(crate::errors::PARK_HEAD, "The park's fence names another history than its image holds"));
            };
            Ok(ColdParked { due, root, end, owes_maintenance, non_erase_at, recorded, admission })
        }.await;
        self.end_parking(parked.is_ok());
        match parked {
            Err(error) => Err(self.tail_moving_or(error).await),
            parked => parked,
        }
    }

    /// Fences the segment on `basis` and checks that the recovered end follows what this writer applied
    /// ([`fence_follows`]). The writer stays only when no fence can have been sent
    /// ([`move_keeps_writer`]). The stand's own mark says whether one was: it is set before the fence is, and by every
    /// observation of another writer's.
    pub async fn fence_for_move(&mut self, basis: MoveBasis) -> Result<FencedForMove> {
        let fenced = async {
            match basis {
                MoveBasis::Settled => {
                    self.database.writes().settle_on_exit().await?;
                    self.database.refresh().await?;
                    self.database.authority()?;
                }
                MoveBasis::Unread => {
                    self.database.require_locally_clear()?;
                    if self.database.seat.phase.writer().is_none() { return Err(no_writer()); }
                }
            }
            let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
            let version = super::seat::seat_version(&seat).await?;
            seat.writer.keep_votes().await;
            seat.stand().mark_fenced();
            let (end, chain) = fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
                seat.log.maintenance.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
            let (segment, applied) = (seat.segment(), self.database.require_prefix()?);
            let named = applied.consumed().admits_end(segment.id, segment.genesis.base, end, &chain);
            if !fence_follows(applied.head.0, end.0, named) {
                return Err(Anomaly::from_code(crate::errors::PARK_HEAD, "The move's fence names another history than its writer applied"));
            }
            Ok(MoveCut { version, writer: segment.genesis.writer, end })
        }.await;
        let seen = self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen());
        let sent = fence_sent(fenced.is_ok(), seen);
        let kept = move_keeps_writer(sent, self.database.seat.phase.writer().is_some());
        if !kept { self.database.writes().withdraw_writer(); }
        Ok(match fenced {
            Ok(cut) => {
                self.database.seat.unseat();
                FencedForMove::Fenced(cut)
            }
            Err(error) if kept => FencedForMove::NotFenced(error),
            Err(error) => FencedForMove::Unknown(error),
        })
    }

    /// Seals the head to `parked` and writes its root object on the basis the seal gave it. A seal whose own fence
    /// recovers an end past the root, which a keeper that accepted a record after this writer's fence can cause, refuses
    /// `rtdb/park-tail-moving`, and one the log refuses for a chain digest other than the recovered one
    /// `rtdb/chain-mismatch`.
    pub async fn seal_parked(&mut self, parked: ColdParked) -> Result<Versioned<Head>> {
        self.seal_parked_under(parked, None).await
    }

    pub(super) async fn seal_parked_under(
        &mut self, parked: ColdParked, prepared: Option<ParkControl>,
    ) -> Result<Versioned<Head>> {
        let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
        let own = self.database.seat.phase.opened().ok_or_else(no_writer)?.authority;
        let admission = parked.admission;
        // Another writer's cut: its admission says nothing for this one, and its root lies below this one's segment.
        if !admission.belongs_to(own.epoch.0) { return Err(no_writer()); }
        let version = super::seat::seat_version(&seat).await?;
        let next = parked.root.park(parked.end)?;
        let sealed = match prepared {
            Some(ParkControl::Suspension { expected, standing }) => {
                seat.log.seal_parked_with_standing(expected, next, parked.recorded, standing).await
            }
            Some(ParkControl::Move { expected, id, envelope }) => {
                seat.log.seal_parked_for_move(expected, next, parked.recorded, id, envelope).await
            }
            None => seat.log.seal_parked(version, next, parked.recorded).await,
        };
        match sealed {
            Ok(head) => {
                self.database.seat.unseat();
                // The head is sealed, so no failure from here on says that it is not.
                //
                // The seal expects the head's current version, which an annex change (a raised restorable floor) or a
                // roll in place moves past the seat's own. The parked root and its certification are this writer's, so
                // they go under the epoch it installed, as every record it certified did.
                debug_assert!(version.0 >= own.epoch.0, "head versions only grow");
                let image = ColdImage::of_cold_head(&head.value)
                    .ok_or_else(|| Anomaly::from_code(crate::errors::PARK_HEAD, "A park's seal installed no Cold head").with_prior_use_unknown())?;
                let stored = put_cold(self.database.store.as_ref(), self.database.options.database, own.epoch.0, &image).await
                    .map_err(Anomaly::with_prior_use_unknown)?;
                self.database.flush_read().register_parked_root(own, &head, admission, stored).await.map_err(Anomaly::with_prior_use_unknown)?;
                Ok(head)
            }
            Err(WriteError::Definite(Refusal::TailBeyondRoot { .. })) => Err(tail_moving()),
            Err(error) => Err(write_anomaly(error)),
        }
    }

    /// Drops every rolled segment before the Cold seal, below the boundary roots the park's flush loop published: the
    /// Cold head names no segment, so a segment left in the tail would keep its `K_S` with no writer to reach it. It
    /// neither publishes nor rolls. Refuses `rtdb/park-tail-retained` while one stays, as a drop the log answered
    /// `Needed` or `Pending` leaves it.
    async fn drop_rolled_for_park(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let (has_tail, immediate_pred) = match self.database.db_log.seat() {
            Some(seat) => {
                let stand = seat.stand();
                (!stand.tail.is_empty(), super::flush::immediate_covered_predecessor(&stand, &seat.log.db))
            }
            None => return Err(no_writer()),
        };
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
        let retirements = records.segment_retirements(self.database.options.database).await?;
        let has_outstanding = retirements.iter().any(|(_, record)| record.state.deadline().is_none());
        let has_untiled_barrier = immediate_pred.is_some_and(|(pred_id, pred_base, pred_end)| {
            !rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                &retirements, uuid::Uuid::from_u128(pred_id.0), pred_base, pred_end,
            )
        });
        if !has_tail && !has_outstanding && !has_untiled_barrier {
            return Ok(());
        }
        // Segment retirement requires its predecessor cut to be protected by the root register.
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        self.database.flush_writer().drop_covered_segments(writer_epoch).await?;
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
        let after = records.segment_retirements(self.database.options.database).await?;
        let still_outstanding = after.iter().any(|(_, record)| record.state.deadline().is_none());
        let (still_has_tail, after_pred) = match self.database.db_log.seat() {
            Some(seat) => {
                let stand = seat.stand();
                (!stand.tail.is_empty(), super::flush::immediate_covered_predecessor(&stand, &seat.log.db))
            }
            None => (false, None),
        };
        let still_untiled_barrier = after_pred.is_some_and(|(pred_id, pred_base, pred_end)| {
            !rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                &after, uuid::Uuid::from_u128(pred_id.0), pred_base, pred_end,
            )
        });
        if still_outstanding || still_has_tail || still_untiled_barrier {
            return Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,
                "A rolled segment is still retained; park again once it drops"));
        }
        Ok(())
    }
}
