//! Whole-database snapshots pinned by the parent checkpoint.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use {logkeeper_contract::{Checkpoint, CheckpointEvidence, Lsn}, logkeeper_proto::{Head, Cause, Versioned, WriteFailure}};
use rtdb_cell_bridge::standing_admission::StandingAdmission;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::durable_roots::{ColdImage as RootImage, ColdRoot};
use rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth;
use rtdb_effects::plan::{drive, lent};
use rtdb_history::succession::{Owed, Succession};
use rtdb_frame_evidence::writer_evidence::VerifiedSeal;
use rtdb_log::feed_key::{FeedKey, at_birth};
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_log::writer_seal::WriterSeal;
use rtdb_log::{DatabaseLog, log_error, write_error};
use rtdb_storage_encoding::coord::TerminalCut;
use rtdb_store::register::Db;
use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut, Version};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::{WriterHandle, runtime::{ForkImageRequest, ForkRequest, RuntimeBundle}};

use super::fork_admission::{ParentAnswer, ParentHead, parent_answer};
use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_w34_step;
use crate::lifecycle::OwnWrite;
use crate::decide::{self, Place};
use crate::maintenance::due_queue::{DueKind, DueMarker};
use rtdb_cell_registers::standing::Standing;
use rtdb_cell_registers::records::{ParkedSeal, TerminalSealEvidenceRecord};

/// How long a birth's edge on the parent may stay open before its due item or collection closes it, when the node
/// that opened it did not. Bound is measured in keeper time (`expires_at = keeper_upper + FORK_EDGE_BOUND`), never
/// local host wall clock alone, and each edge carries its attempt token so a stale closer never removes a newer
/// attempt's live edge.
const FORK_EDGE_BOUND: Duration = super::BIRTH_BOUND;

/// Durable ownership handle for one fork-edge birth attempt armed on `parent`.
pub(super) struct ArmedForkEdge {
    pub(super) parent: Db,
    pub(super) child: Db,
    pub(super) attempt: uuid::Uuid,
    /// Its id names the attempt, so nobody else arms it.
    pub(super) marker: DueMarker,
}

fn evidence_mismatch() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::FORK_EVIDENCE, "The evidence does not anchor the parent's exact cut")
}

impl Seats {
    async fn check_moving_fork_parent(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, version: Version,
        fence: crate::lifecycle::move_fence::MoveFence,
    ) -> Result<bool> {
        let runtime = self.open_fork_runtime(log, observed).await?;
        let applied = runtime.read.applied_frontier().await?;
        let frontier = fork_step::move_fence_cut_frontier(applied.version.0, applied.inherited_birth_version.map(|v| v.0));
        if !fork_step::move_fence_cut_admitted(version.0, frontier) {
            return Err(rtdb_log::moving(fence.id()?));
        }
        fence.standing.require_unquarantined(fence.database)?;
        fence.standing.writer_admission().require_unsuspended(&log.db)?;
        Ok(true)
    }

    /// Whether the parent moves. A suspended parent is refused, except to the restore that this suspension admitted: it
    /// keeps the head it is about to undo. A cut that a restore took back is refused.
    ///
    /// Each fork asks this once its edge is open. An erase pass reads the edges before it takes unit postings, so a fork whose
    /// edge it does not see finds every restore from before that erase here (`posting_wait.rs` in `rtdb-erasure`).
    pub(super) async fn require_fork_parent(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, version: Version,
    ) -> Result<bool> {
        if let Some(mark) = observed.undone_restore(&log.db, version)? {
            return Err(Anomaly::cut_undone(log.database().into_bytes(), mark.at, mark.position, mark.cap_time_micros()));
        }
        if matches!(&observed.head.value, Head::Ended { .. }) { return Ok(false); }
        if let Some((fence, _)) = crate::lifecycle::move_fence::MoveFence::open(log, observed).await? {
            return self.check_moving_fork_parent(log, observed, version, fence).await;
        }
        let standing = Standing::read_live(log, &observed.head).await?;
        standing.require_unquarantined(Db(log.database()))?;
        standing.writer_admission().require_unsuspended(&log.db)?;
        Ok(false)
    }

    /// The committed head of `parent`, freshly read, and whether the parent moves, where this node may fork it at `version`.
    async fn forkable_parent(
        &self, parent: Db, log: &DatabaseLog, version: Version,
    ) -> Result<(rtdb_log::scoped_head::HeadObservation, bool)> {
        let observed = self.observe(parent).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::UNKNOWN_DATABASE, format!("{parent} does not exist"))
        })?;
        let moving = self.require_fork_parent(log, &observed, version).await?;
        let head = match decide::place(&observed.head, self.me, &self.pool)? {
            Place::Ended { .. } => ParentHead::Ended {
                moving, keeps_cut: !moving && self.retained_terminal_cut(log, parent, &observed.head, version).await?,
            },
            Place::Writer(_) => ParentHead::WriterElsewhere,
            Place::Here | Place::Parked { .. } => ParentHead::Reachable,
        };
        match parent_answer(head) {
            ParentAnswer::Forkable => Ok((observed, moving)),
            ParentAnswer::Ended => Err(Anomaly::gone(format!("{parent} has ended"))),
            ParentAnswer::AskWriter => Err(Anomaly::from_code(
                rtdb_history::attachment::errors::DATABASE_NOT_HELD, format!("{parent}: another node writes it; its writer prepares its fork"),
            )),
        }
    }

    /// Whether the lineage registers tell of a fork of `parent` as `child`, whichever pool holds it.
    pub async fn names_fork(&self, parent: Db, child: Db) -> Result<bool> {
        let buffers = self.databases.opener().buffers();
        rtdb_unit_store::lineage::names_fork(buffers.object_store().as_ref(), parent.0, child.0).await
    }

    /// Whether `db`'s lineage register spent its id or refused its birth for good.
    pub async fn lineage_spent(&self, db: Db) -> Result<bool> {
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        Ok(rtdb_unit_store::lineage::lineage(store.as_ref(), db.0).await?.birth_refused())
    }

    /// Whether `parent` opens no fork edge any more and `child` has no birth image. A child with one is linked, and a
    /// retry adopts it whatever became of the parent ([`Self::prepared_fork_image`]).
    pub async fn forks_no_more(&self, parent: Db, child: Db) -> Result<bool> {
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        if !rtdb_unit_store::lineage::lineage(store.as_ref(), parent.0).await?.opens_no_edge() { return Ok(false); }
        // An object that landed after the birth was refused is no image that a retry adopts.
        Ok(rtdb_unit_store::lineage::lineage(store.as_ref(), child.0).await?.birth_refused()
            || rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), child.0).await?.is_none())
    }

    /// Arms the attempt-scoped due item that closes `child`'s edge on `parent` once keeper time passes its deadline,
    /// and immediately opens the [`EdgeOwner::BirthAttempt`] edge on `parent`'s lineage manifest.
    /// No crash or stall past the bound can leave an unowned edge: the due item never deletes itself before keeper time
    /// passes `expires_at`, only closes its own `attempt`, and parent collection settles any expired `BirthAttempt`
    /// edge even if a delayed open lands after the due item fired. `loss` is whether `child` succeeds `parent` after a
    /// declared loss, whose retry bears the same id at any later time.
    pub(super) async fn arm_fork_edge(&self, parent: Db, child: Db, loss: bool) -> Result<ArmedForkEdge> {
        let witness = self.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?;
        let (lo, hi) = (witness.lo_micros(), witness.hi_micros());
        let bound_micros = i64::try_from(FORK_EDGE_BOUND.as_micros()).unwrap_or(i64::MAX);
        let expires_at = fork_step::fork_edge_expires_at(hi, bound_micros);
        let entropy = self.databases.opener().store().keys().entropy().as_ref();
        let attempt = crate::fresh_uuid(entropy)?;
        let wall = fork_step::non_negative_wall_ms(self.databases.opener().settings().wall.now().as_millis());
        let mut marker = DueMarker::of_db(
            self.pool.clone(),
            cleanup_at(wall, hi, FORK_EDGE_BOUND),
            DueKind::ForkEdge,
            child,
        );
        marker.id = format!("{child}.{}", attempt.simple());
        let payload = format!("{parent}:{attempt}:{expires_at}");
        self.registers.timers().arm_named(&marker, self.node.as_str(), Some(&payload)).await?;
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        if loss {
            rtdb_unit_store::lineage::open_loss_edge(store.as_ref(), parent.0, child.0, lo, attempt, expires_at).await?;
        } else {
            rtdb_unit_store::lineage::open_birth_edge(store.as_ref(), parent.0, child.0, lo, attempt, expires_at, None).await?;
        }
        Ok(ArmedForkEdge { parent, child, attempt, marker })
    }

    /// Closes the edge of a child that has its head, whose birth reference holds the catalog from then on. The due item
    /// closes it when this does not. `collect` runs the parent's collection pass after it, which a database whose declared
    /// loss is not yet sealed leaves to its release.
    pub(super) async fn settle_fork_edge(&self, edge: &ArmedForkEdge, collect: bool) {
        let opener = self.databases.opener();
        let closed = if collect {
            self.databases.collection().close_fork_edge(&opener.domain_floor(), &self.log(edge.parent), edge.child.0).await
        } else {
            rtdb_unit_store::lineage::close_edge(opener.buffers().object_store().as_ref(), edge.parent.0, edge.child.0).await
        };
        match closed {
            Ok(true) => { let _ = self.registers.timers().clear(&edge.marker).await; }
            Ok(false) => tracing::warn!(child = %edge.child, "The edge of an unsettled birth stays open until its timer"),
            Err(error) => tracing::warn!(child = %edge.child, code = %error.code.name, "A settled birth's edge stays open until its timer"),
        }
    }

    /// Gives up `edge`'s own birth attempt after a failed preparation before head creation, leaving any newer retry's edge
    /// intact. The edge closes, and its timer is cleared, only where the birth is settled already. The failure settles
    /// nothing: the put of the birth object may still land, and until then this edge alone keeps the files it names. A retry
    /// takes the edge over. Without one the timer refuses the birth for good and then closes the edge.
    pub(super) async fn abort_fork_edge(&self, edge: &ArmedForkEdge) {
        let opener = self.databases.opener();
        match rtdb_unit_store::lineage::close_birth_edge(
            opener.buffers().object_store().as_ref(),
            edge.parent.0,
            edge.child.0,
            edge.attempt,
            None,
        ).await {
            Ok(rtdb_unit_store::lineage::AttemptEdge::Unsettled) => {
                tracing::info!(child = %edge.child, "The edge of an attempt that gave up stays open until its birth is settled");
            }
            Ok(_) => { let _ = self.registers.timers().clear(&edge.marker).await; }
            Err(error) => tracing::warn!(child = %edge.child, code = %error.code.name, "An aborted birth's edge stays open until its timer"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn ordinary_fork_image(
        &self, parent: Db, child: Db, from: ForkFrom, window: Option<Duration>,
        fixed_parent: Option<&rtdb_log::scoped_head::HeadObservation>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<RootImage> {
        if let Some(observed) = fixed_parent {
            let log = self.log(parent);
            let runtime = self.open_fork_runtime(&log, observed).await?;
            let witnessed = rtdb_log::KeeperTime::new(&log).witness().await?;
            return runtime.lifecycle.fork_image(ForkImageRequest::Cold {
                child: child.0, from, window,
                birth_time: witnessed.upper(), witnessed_floor: Some(witnessed.lower()), terms,
            }).await;
        }
        let opener = self.databases.opener();
        match self.held(parent) {
            Some(serving) => {
                let runtime = serving.runtime().await?;
                runtime.lifecycle.fork_image(ForkImageRequest::Ordinary {
                    child: child.0, from, window, terms,
                }).await
            }
            None => {
                let database = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
                let witnessed = rtdb_log::KeeperTime::new(&self.own.database(parent.0)).witness().await?;
                database.load_newest_root().await?;
                let runtime = opener.runtime(Arc::new(database)).await?;
                runtime.lifecycle.fork_image(ForkImageRequest::Cold {
                    child: child.0, from, window,
                    birth_time: witnessed.upper(), witnessed_floor: Some(witnessed.lower()), terms,
                }).await
            }
        }
    }

    pub(super) async fn registered_fork_image(&self, child: Db, image: &RootImage) -> Result<RegisteredForkBirth> {
        let buffers = self.databases.opener().buffers();
        RegisteredForkBirth::require_image(buffers.object_store().as_ref(), child.0, image).await
    }

    pub(super) async fn fold_fork_birth(
        &self, registered: &RegisteredForkBirth,
    ) -> Result<Arc<rtdb_fold_persisted::history::DbHead>> {
        self.databases.opener().reader_state(registered.database()).await?.folded_fork_birth(registered).await
            .inspect_err(|refused| self.report_refused_fork(Db(registered.fork().parent), refused))
    }

    pub(crate) async fn verify_fork_log_cut(&self, parent: Db, cut: TerminalCut, seal: &[u8]) -> Result<()> {
        let observed = self.observe(parent).await?.ok_or_else(evidence_mismatch)?;
        self.verify_fork_log_cut_at(parent, &observed, cut, seal).await
    }

    async fn verify_fork_log_cut_at(
        &self, parent: Db, observed: &rtdb_log::scoped_head::HeadObservation, cut: TerminalCut, seal: &[u8],
    ) -> Result<()> {
        let log = self.log(parent);
        let head = &observed.head.value;
        let asked = WriterSeal::decode(seal).ok_or_else(evidence_mismatch)?;
        let runtime = self.open_fork_runtime(&log, observed).await?;
        let at = runtime.lifecycle.fork(ForkRequest::Position {
            log: &log, observed, version: Version(cut.position),
        }).await?;
        let exact = if let Head::Ended { cut: ended, .. } = head {
            if at > ended.through {
                return Err(Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE, "The fork cut is past the parent's terminal end"));
            }
            self.terminal_fork_seal(parent, &log, observed, at).await?
        } else {
            match self.cut_seal_at_observation(parent, &log, observed, at).await? {
                Some(exact) => exact,
                None => self.kept_fork_seal(parent, at).await?.ok_or_else(evidence_mismatch)?,
            }
        };
        // The keeper-selected history or its retained archive establishes commitment. Its
        // original signed batch can carry the commit frontier from before that batch landed.
        require_sealed_cut(&exact, &asked, at)?;
        let time = self.cut_time_at(parent, observed, Version(cut.position)).await?;
        if !fork_w29_step::cut_time_agrees(time, cut.time_micros) {
            return Err(evidence_mismatch());
        }

        Ok(())
    }

    /// The exact seal of the batch holding `at` that an ended parent left.
    async fn terminal_fork_seal(
        &self, parent: Db, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, at: Lsn,
    ) -> Result<WriterSeal> {
        if let Some(exact) = self.kept_fork_seal(parent, at).await? { return Ok(exact); }
        let head = &observed.head.value;
        // The recorded end carries the seal of the order's cut, which a split parent parked past.
        let evidence = crate::lifecycle::pool_heads::open_sealed_terminal(log, parent, &observed.head).await?;
        match evidence.as_ref().and_then(|evidence| evidence.sealed_batch.as_ref()).and_then(|kept| WriterSeal::decode(&kept.seal))
            .filter(|witness| fork_w29_step::seal_proves_cut(witness.seal.map(|seal| seal.holds(at))))
        {
            Some(witness) => Ok(witness),
            None if at == head.recorded() => self.parked_seal_at(parent, head, at).await?.ok_or_else(evidence_mismatch),
            None => Err(evidence_mismatch()),
        }
    }

    /// Whether the ended parent still retains forks at the selected cut.
    async fn retained_terminal_cut(
        &self,
        log: &DatabaseLog,
        parent: Db,
        head: &logkeeper_proto::Versioned<Head>,
        cut: Version,
    ) -> Result<bool> {
        if !log.holds_pool(head) { return Ok(false); }
        let evidence = crate::lifecycle::pool_heads::open_sealed_terminal(log, parent, head).await?;
        let Some(until) = evidence.and_then(|evidence| evidence.retain_until_micros) else {
            return Ok(false);
        };
        let witness = self.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?;
        // The terminal retention is a lease the ended parent's forks hold: only the keeper-witnessed lower bound lapses it.
        if rtdb_domain::lapse::lapsed(Timestamp(until), Some(witness.safe_lower())) {
            return Ok(false);
        }
        if !rtdb_domain::lapse::before(Timestamp(until), witness.safe_upper()) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_RETENTION_OVERLAP, "Keeper time overlaps the parent's terminal retention deadline; retry the fork"));
        }
        let floor = RestorableFloor::from_head(head).map_err(log_error)?;
        if cut < Version(floor.position) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The fork cut is below the sealed parent's restorable floor"));
        }
        Ok(true)
    }

    /// The exact seal of the batch holding `db`'s record `at`: from the keepers first, then from the parked
    /// seal kept for `db`'s committed checkpoint, then from archived fork seals.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn cut_seal_for(&self, db: Db, at: Lsn) -> Result<Option<WriterSeal>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None); };
        self.cut_seal_at_observation(db, &self.log(db), &observed, at).await
    }

    /// The exact seal that the receipt of a terminal End carries, with the frame that states the version of the cut. A split
    /// parent can have parked past its cut. A cut without them is refused here, before the End, because no receipt could prove
    /// it. An empty database has no batch and no seal.
    ///
    /// No frame of this database holds a cut that it inherited. Its first writer signed a birth record above that cut, so a seal
    /// at the head that stands can be answered.
    pub(crate) async fn terminal_cut_seal(&self, db: Db, evidence: &TerminalSealEvidenceRecord) -> Result<Option<KeptSeal>> {
        let cut = evidence.cut_version;
        if cut == Version(0) { return Ok(None); }
        let observed = self.observe(db).await?.ok_or_else(evidence_mismatch)?;
        let log = self.log(db);
        let inherited = match observed.fork_birth(&log.db).map_err(log_error)? {
            Some(birth) => birth.forked(log.facts())?.and_then(|fork| fork.point()).map(|point| point.cut.basis.version()),
            None => None,
        };
        if let Some(through) = inherited.filter(|through| cut <= *through) {
            return Err(rtdb_writer::cut_evidence::inherited_cut(cut.0, through));
        }
        let at = observed.head.value.recorded();
        let frame = self.cut_frame_at_observation(db, &log, &observed, at).await?.ok_or_else(|| Anomaly::from_code(
            rtdb_writer::errors::SEAL_UNAVAILABLE, "The exact seal and frame of the final cut are unavailable; retry the seal",
        ))?;
        if frame.checked_home_version(DatabaseId::from(db.0), at, log.facts())? != cut {
            return Err(head_moved(db, "the terminal seal's final cut changed"));
        }
        KeptSeal::of(&frame).map(Some)
    }

    pub(super) async fn cut_seal_at_observation(
        &self, db: Db, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, at: Lsn,
    ) -> Result<Option<WriterSeal>> {
        if let Some((genesis, seal)) = log.seal_holding_from(observed, at).await.map_err(log_error)?.into_option_or_loss()? {
            return Ok(Some(WriterSeal { genesis, seal: Some(seal) }));
        }
        if let Some(seal) = self.parked_seal_at(db, &observed.head.value, at).await? {
            return Ok(Some(seal));
        }
        self.kept_fork_seal(db, at).await
    }

    pub(super) async fn cut_time_at(
        &self, db: Db, observed: &rtdb_log::scoped_head::HeadObservation, version: Version,
    ) -> Result<Option<i64>> {
        if fork_w29_step::cut_is_empty(version.0) { return Ok(None); }
        let log = self.log(db);
        let reader = self.open_fork_reader(&log, observed).await?;
        Ok(reader.restore_cap_time(version).await?.map(|time| time.0))
    }

    async fn kept_fork_seal(&self, db: Db, at: Lsn) -> Result<Option<WriterSeal>> {
        Ok(self.archived_cut(db, at).await?.map(|frame| frame.witness))
    }

    async fn archived_cut(&self, db: Db, at: Lsn) -> Result<Option<SealedFrame>> {
        let storage = self.databases.opener();
        rtdb_fold_persisted::history::evidence::archived_frame(
            storage.buffers().object_store().as_ref(), storage.domain_name(), db.0, at, self.log(db).verifier.now().replication(),
        ).await
    }

    /// The frame at `db`'s record `at` under the exact seal of its batch, from the keepers or from the archive. The archive holds
    /// each frame before its segment is dropped.
    pub(super) async fn cut_frame_at_observation(
        &self, db: Db, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, at: Lsn,
    ) -> Result<Option<SealedFrame>> {
        match rtdb_fold_persisted::history::evidence::live_frame(log, observed, at).await? {
            Some(frame) => Ok(Some(frame)),
            None => self.archived_cut(db, at).await,
        }
    }

    /// The exact seal of the batch holding `at` that `head`, parked or ended, still carries.
    pub(crate) async fn parked_seal_at(&self, db: Db, head: &Head, at: Lsn) -> Result<Option<WriterSeal>> {
        let Some(checkpoint) = head.checkpoint() else { return Ok(None) };
        let CheckpointEvidence::Committed { batch_seal, .. } = &checkpoint.evidence else { return Ok(None) };
        if let Some(ParkedSeal::Exact { sealed, .. }) = self.records.parked_seal(&self.cell, db).await? {
            let kept = WriterSeal::decode(&sealed)
                .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::PARKED_SEAL, "A kept parked seal does not decode"))?;
            if kept.opens_checkpoint(checkpoint, at) {
                return Ok(Some(kept));
            }
        }
        if !batch_seal.holds(at) {
            return Ok(None);
        }
        let Some(segment) = self.log(db).checkpoint_genesis(checkpoint, at).await.map_err(log_error)?.into_option_or_loss()? else {
            return Ok(None);
        };
        let witness = WriterSeal { genesis: segment.genesis, seal: Some(*batch_seal) };
        if !witness.opens_checkpoint(checkpoint, at) { return Err(evidence_mismatch()); }
        Ok(Some(witness))
    }

    async fn open_fork_runtime(
        &self, log: &rtdb_log::DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation,
    ) -> Result<RuntimeBundle> {
        let reader = self.open_fork_reader(log, observed).await?;
        self.databases.opener().runtime(Arc::new(reader)).await
    }

    pub(super) async fn open_fork_reader(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation,
    ) -> Result<WriterHandle> {
        let storage = self.databases.opener();
        let (is_end, end_has_root) = match &observed.head.value {
            Head::Ended { cut, .. } => (true, Checkpoint::names_root(&cut.opaque_root_digest)),
            Head::Open { .. } | Head::Sealed { .. } => (false, false),
        };
        match fork_step::fork_reader_mode(is_end, end_has_root) {
            fork_step::ForkReaderMode::SealedEnd => storage.sealed_reader_at_head(log.clone(), observed.head.clone()).await,
            fork_step::ForkReaderMode::EndedMember => storage.ended_member_reader(log.clone(), observed.head.clone()).await,
            fork_step::ForkReaderMode::ActiveOrCold => storage.reader_at_head(
                log.clone(), observed.head.clone(), storage.buffers().object_store().as_ref(),
            ).await,
        }
    }
}

impl Seats {
    /// Pins the parent checkpoint and publishes the child root without copying row data.
    pub(super) async fn fork_root(
        &self, parent: Db, child: Db, cut_position: u64, window: Option<Duration>,
        custody_edep: Option<u64>, terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<RootImage> {
        let observed = self.observe(parent).await?.ok_or_else(no_head)?;
        let log = self.log(parent);
        let moving = self.require_fork_parent(&log, &observed, Version(cut_position)).await?;
        // The edge is open, so a list of the parent's forks that does not name this one saw an ended parent before this read
        // (`RTDB.Cell.ForkList`). Only a sealed cut that is still retained is forked after the end.
        let ended = !moving && matches!(&observed.head.value, Head::Ended { .. });
        if ended && !self.retained_terminal_cut(&log, parent, &observed.head, Version(cut_position)).await? {
            return Err(Anomaly::gone(format!("{parent} has ended")));
        }
        let fixed_parent = fork_step::fork_parent_uses_fixed_head(moving, ended).then_some(&observed);
        let cold = self.ordinary_fork_image(parent, child, ForkFrom::Position(cut_position), window, fixed_parent, terms).await
            .inspect_err(|refused| self.report_refused_fork(parent, refused))?;
        self.publish_birth_root(parent, child, cold.with_birth_custody_edep(custody_edep)?).await
    }

    /// The signed birth `child`'s head carries, once it has one.
    pub async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        let Some(observed) = self.observe(child).await? else { return Ok(None) };
        self.log(child).fork_birth_evidence(&observed.head.value).await?.map(|birth| birth.encode()).transpose()
    }

    /// The keepers' X-7 witnessed true-time interval (`earliest_end_us`, `latest_begin_us`) paired
    /// with exact `policy_floor` and fleet `effective_bounds`, checked against this cell under
    /// cluster consistency and the pool's clock bounds: fork expiry and cell-level idle
    /// reclamation rely on it without needing any held database.
    pub async fn fork_time(&self, minimum: rtdb_cell_registers::timing::ValidatedClockBounds) -> Result<rtdb_cell_registers::timing::ForkTimeWitness> {
        fork_time(&self.own, minimum).await
    }
}

/// Whether the parent's own seal of the batch holding `at` is the one that the order carries, and both verify.
fn require_sealed_cut(exact: &WriterSeal, asked: &WriterSeal, at: Lsn) -> Result<()> {
    let genesis = &exact.genesis;
    if genesis != &asked.genesis
        || !matches!((exact.seal, asked.seal), (Some(exact), Some(asked))
            if exact.holds(at) && exact.reseals(&asked) && VerifiedSeal::verify(genesis, &asked).is_ok()
                && (exact == asked || VerifiedSeal::verify(genesis, &exact).is_ok()))
    {
        return Err(evidence_mismatch());
    }
    Ok(())
}

/// When a timer fires that takes back what an attempt left `bound` after the keepers' `hi_micros`. A wall clock that runs ahead
/// is held to the keepers' upper end, so it cannot put the timer off for as long as it is wrong. The timer that fires early
/// finds that its deadline has not passed for the keepers' lower end, and waits again.
pub(super) fn cleanup_at(wall_ms: i64, hi_micros: i64, bound: Duration) -> rtdb_store::register::Millis {
    fork_step::cleanup_deadline_ms(wall_ms, hi_micros.div_euclid(1_000), rtdb_cell_registers::timing::millis(bound))
}

/// The time of `pool`'s keepers, which every pool-level timer of a birth is armed and fired by.
pub async fn fork_time(
    pool: &rtdb_log::PoolLog, minimum: rtdb_cell_registers::timing::ValidatedClockBounds,
) -> Result<rtdb_cell_registers::timing::ForkTimeWitness> {
    let witnessed = rtdb_log::KeeperTime::new(&pool.database(uuid::Uuid::nil()))
        .witness_scope_for_policy(minimum.into_inner())
        .await
        .map_err(|error| {
            Anomaly::from_code(
                rtdb_cell_registers::errors::WITNESS_UNCHECKED,
                format!("The keepers' time witness for fork expiry does not check ({error}); retry"),
            )
        })?;
    rtdb_cell_registers::timing::ForkTimeWitness::from_witnessed(witnessed)
}
