//! Park on the head register (SPEC r4 §3.3, §9 Q3): stop, flush, cut a root exact at the head, fence only to learn the
//! recovered end, store the root object and read it back, then seal the head on it. Nothing touches the log between the
//! fence and the seal.

use rtdb_value::error::public;
use rtdb_fold_persisted::obligations::Disposition;
use rtdb_history::attachment::due::DueSet;
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, RootRef};
use rtdb_log::{ComparedEnd, RecoveredEnd, fenced_end, errors::no_writer, scoped_head::RecordedCut};
use rtdb_log::write_anomaly;
use rtdb_log::physical::{
    Checkpoint, Generation, HeadVersion, KeyDigest, Lsn, NO_ROOT, root_digest, Head, Cause, Versioned, WriteFailure,
};
use rtdb_value::error::{Anomaly, Result};

use super::{
    AppendAuthority, WriterCore,
    flush::{CutRoot, root_basis::{RolledLeft, keeps_rolled}},
    seat::{SeatLifecycle, SeatStatus, fence_follows, fence_sent, move_keeps_writer},
};

#[path = "park_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod park_step;

fn tail_moving() -> Anomaly {
    Anomaly::from_code(crate::errors::PARK_TAIL_MOVING,
        "The fence recovered an end past the parked root, which a fenced writer cannot fold; fail the database over")
}

/// What the park's seal installs, and what the parked database owes. The end is the recovered end
/// of the writer's segment, with the log's chain digest there, which the fence certificate binds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColdParked {
    /// The root the head parks on.
    pub root: CutRoot,
    /// The root on the checkpoint that the fence gave it, as its object holds it.
    pub(super) image: ColdImage,
    pub end: ComparedEnd,
    pub due: DueSet,
    pub owes_maintenance: bool,
    /// The first record past a suspension's fence that commits more than erasure.
    pub non_erase_at: Option<u64>,
    pub(super) recorded: RecordedCut,
    /// Taken before the fence by the writer that cut the root. Only that writer can seal and register it.
    pub(super) admission: rtdb_reclaim_ledger::collection::ParkAdmission,
}

/// The prepared final root and what the writer can state of its own hold on the log before a park fences.
pub struct ParkImage<'a> {
    pub database: uuid::Uuid,
    pub epoch: rtdb_storage_encoding::coord::WriterEpoch,
    pub root: &'a RootRef,
    pub segment: rtdb_log::physical::SegmentId,
    /// The hold that the parking writer has on the log.
    pub generation: Generation,
    /// The committed cut of `root`, in the segment of `generation`. It names `root` by its digest.
    pub checkpoint: Checkpoint,
}

/// Certifies the exact root while the writer has closed admission and still holds its log.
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

/// The checked open predecessor and recovered end of a confirmed voluntary fence.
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
    Suspension { expected: rtdb_log::physical::HeadVersion, standing: bytes::Bytes },
    Move { expected: rtdb_log::physical::HeadVersion, id: uuid::Uuid, envelope: bytes::Bytes },
}

impl ColdParked {
    pub fn recorded_cut(&self) -> RecordedCut { self.recorded }
}

impl SeatStatus<'_> {
    /// The hold on the log that this writer has at `epoch`, and the committed checkpoint of that hold at `through`, a batch
    /// end of its segment. The checkpoint names no root. Refuses a cut of an earlier segment, whose hold is over.
    pub(super) async fn committed_tenure(
        &self, epoch: rtdb_storage_encoding::coord::WriterEpoch, through: Lsn,
    ) -> Result<(Generation, Checkpoint)> {
        let generation = self.generation(epoch).await?;
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let checkpoint = seat.writer.checkpoint(through, NO_ROOT).await.map_err(rtdb_log::log_error)?;
        if !generation.is_of(checkpoint.genesis().id()) {
            return Err(rtdb_log::log_error(Cause::Fenced));
        }
        Ok((generation, checkpoint))
    }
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
    /// answers [`rtdb_value::error::public::LOG_UNAVAILABLE`]; to a park, before its fence, that is the tail moving, and it refuses
    /// as such.
    async fn tail_moving_or(&self, error: Anomaly) -> Anomaly {
        let uncommitted = matches!(self.database.db_log.fresh_head().await, Ok(rtdb_log::segment_log::FreshHead::Uncommitted));
        let unavailable = error.has_detail(public::LOG_UNAVAILABLE);
        if park_step::finds_moving_tail(uncommitted, unavailable) { tail_moving() } else { error }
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
        let parked = self.park_opened(&seat, writer_epoch, opened, certify).await;
        self.end_parking(parked.is_ok());
        match parked {
            Err(error) => Err(self.tail_moving_or(error).await),
            parked => parked,
        }
    }

    async fn park_opened(
        &mut self, seat: &rtdb_log::segment_log::SeatedLog, writer_epoch: AppendAuthority, opened: Lsn,
        certify: Option<&dyn CertifyPark>,
    ) -> Result<ColdParked> {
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
        // The register's own refusal would come once the head is sealed, where every later wake would meet it again.
        let admission = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref())
            .admit_park(self.database.options.database, writer_epoch, end.0).await?;
        let (root, due, recorded) = self.park_root(seat, writer_epoch, opened, end).await?;
        self.certify_park(seat, writer_epoch, &root, certify).await?;
        self.database.write_view().keep_segment_evidence(writer_epoch, &seat.log, &seat.segment(), end).await?;
        seat.stand().mark_fenced();
        let segment = seat.segment();
        let fence = seat.log.fence(&segment).await.map_err(write_anomaly)?;
        let fenced = RecoveredEnd::of(seat.log.verifier.as_ref(), &segment, fence.clone())?;
        self.database.writes().withdraw_writer();
        if !park_step::fenced_at_root(fenced.end().0, end.0) {
            return Err(tail_moving());
        }
        let Some(end) = fenced.compared(&self.database.require_prefix()?.consumed()) else {
            return Err(Anomaly::from_code(crate::errors::PARK_HEAD, "The park's fence names another history than its image holds"));
        };
        let image = root.on(Checkpoint::sealed(segment.genesis.header(), end.through(), end.chain(), NO_ROOT, fence, None))?;
        Ok(ColdParked { due, root, image, end, owes_maintenance, non_erase_at, recorded, admission })
    }

    async fn park_root(
        &mut self, seat: &rtdb_log::segment_log::SeatedLog, writer_epoch: AppendAuthority, opened: Lsn, end: Lsn,
    ) -> Result<(CutRoot, DueSet, RecordedCut)> {
        let through = self.database.require_prefix()?.stream.version(end)?;
        let chain = self.database.flush_read().chain_at(through).await?;
        let last_masking = Lsn(park_step::masked_through(self.database.require_prefix()?.last_masking().0, end.0));
        let history_floor = super::flush::history_floor_in_force(&seat.log).await?;
        let applied = &self.database.require_prefix()?.transactions.head().meta;
        let (reached, window) = (applied.head().system_time, applied.readable_window());
        let lane = self.database.history_lane(reached, window).await?;
        let root = self.database.flush_writer().cut_root(writer_epoch, end, chain, last_masking, history_floor, lane, Vec::new()).await?;
        let (_, due) = self.database.erasure().due_report(park_step::root_moved(root.through.0, opened.0), Disposition::Parked).await?;
        let frame = self.database.write_view().adapter_frame_digest(through.0).await?;
        let time = self.database.fork_history().restore_cap_time(through).await?;
        let recorded = RecordedCut::parked(time.map(|time| time.0), frame);
        Ok((root, due, recorded))
    }

    async fn certify_park(
        &self, seat: &rtdb_log::segment_log::SeatedLog, writer_epoch: AppendAuthority, root: &RootRef,
        certify: Option<&dyn CertifyPark>,
    ) -> Result<()> {
        let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
        if !park_step::still_seated(seat.epoch.0, writer_epoch.epoch.0, seat.matches_observed(&observed)) {
            return Err(no_writer());
        }
        // The parked segment drops under this root with no writer left to settle a restore.
        self.database.require_settled_restore(&observed)?;
        if let Some(certify) = certify {
            let certified = async {
                let digest = root_digest(&ColdRoot::Root(root.clone()).encode()?);
                // Admission is closed and this call has the writer, so nothing rolls between the two reads.
                let generation = seat.writer.generation().await.map_err(rtdb_log::log_error)?;
                let checkpoint = seat.writer.checkpoint(root.through, digest).await.map_err(rtdb_log::log_error)?;
                certify.certify(ParkImage {
                    database: seat.log.database(), epoch: writer_epoch.epoch, root,
                    segment: seat.segment().id, generation, checkpoint,
                }).await
            }.await;
            certified.map_err(|error| {
                Anomaly::from_code(public::UNCERTIFIED_COVERAGE.code(),
                    "The final park image could not be certified")
                    .with_context("recovery_error", error.to_string().into())
            })?;
        }
        seat.writer.keep_votes().await;
        // Until the park seal records the closed segment, Logkeeper serves its committed frames only before the fence.
        if certify.is_some() {
            let latest = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
            if !park_step::still_seated(seat.epoch.0, writer_epoch.epoch.0, seat.matches_observed(&latest)) {
                return Err(no_writer());
            }
        }
        Ok(())
    }

    /// What a move does on `basis` before its fence.
    async fn ready_for_move(&mut self, basis: MoveBasis) -> Result<()> {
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
        Ok(())
    }

    /// Fences the segment on `basis` and checks that the recovered end follows what this writer applied
    /// ([`fence_follows`]). The writer stays only when no fence can have been sent
    /// ([`move_keeps_writer`]). The stand's own mark says whether one was: it is set before the fence is, and by every
    /// observation of another writer's.
    pub async fn fence_for_move(&mut self, basis: MoveBasis) -> Result<FencedForMove> {
        let fenced = async {
            self.ready_for_move(basis).await?;
            let seat = self.database.db_log.seat().cloned().ok_or_else(no_writer)?;
            let version = super::seat::seat_version(&seat).await?;
            seat.writer.keep_votes().await;
            seat.stand().mark_fenced();
            let (end, chain) = fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
                seat.log.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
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

    /// Writes the root object of `parked`, reads it back and seals the head on it. A seal whose own fence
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
        // The seal expects the head's current version, which an annex change (a raised restorable floor) or a
        // roll in place moves past the seat's own. The parked root and its certification are this writer's, so
        // they go under the epoch it installed, as every record it certified did.
        debug_assert!(park_step::follows_install(version.0, own.epoch.0), "head versions only grow");
        let (next, stored) = parked.root.store(self.database.store.as_ref(), &seat.log, own, parked.image, parked.end).await?;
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
                self.database.flush_read().register_parked_root(own, &head, admission, stored).await.map_err(Anomaly::with_prior_use_unknown)?;
                Ok(head)
            }
            Err(WriteFailure::Definite(Cause::TailBeyondRoot { .. })) => Err(tail_moving()),
            Err(error) => Err(write_anomaly(error)),
        }
    }

    /// Drops every rolled segment before the seal, below the boundary roots the park's flush loop published: the
    /// sealed head names no segment, so a segment left in the tail would keep its `K_S` with no writer to reach it. It
    /// neither publishes nor rolls. Refuses `rtdb/park-tail-retained` while one is not given up. What a silent keeper still
    /// holds of a given-up one is on the durable row, and any node finishes it.
    async fn drop_rolled_for_park(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        if !self.keeps_rolled_segment().await? { return Ok(()); }
        // Segment retirement requires its predecessor cut to be protected by the root register.
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        self.database.flush_writer().drop_covered_segments(writer_epoch).await?;
        if self.keeps_rolled_segment().await? {
            return Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,
                "A rolled segment is still retained; park again once it drops"));
        }
        Ok(())
    }

    /// Whether a rolled segment, or one below the tail, was not given up.
    async fn keeps_rolled_segment(&self) -> Result<bool> {
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let (tail, below) = {
            let stand = seat.stand();
            (park_step::holds_tail(stand.tail.len()), super::flush::covered_predecessor_end(&stand, &seat.log.db))
        };
        let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
        let given_up = records.log_retirement(self.database.options.database).await?.through();
        Ok(keeps_rolled(RolledLeft { tail, below: below.map(|end| end.0), given_up: given_up.0 }))
    }
}
