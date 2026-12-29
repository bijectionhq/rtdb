//! Whole-database snapshots pinned by the parent checkpoint.

use std::sync::Arc;
use std::time::Duration;

use rtdb_domain::lapse;
use rtdb_fold_persisted::durable_roots::{ColdImage as RootImage, retained::RegisteredForkBirth};
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_storage_encoding::{coord::Version, restore_interval::UndoneSpan};
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::runtime::ForkImageRequest;

use super::*;
use crate::maintenance::due_queue::{DueKind, DueMarker};
use rtdb_cell_registers::records::EndingOrder;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retention_step;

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

impl Seats {
    /// Whether `observed` may still be forked at `version`. A suspended parent is refused, except to the restore that this
    /// suspension admitted: it keeps the head it is about to undo. A cut that a restore took back is refused, and an ended parent
    /// is forked only at a sealed cut that it still retains.
    ///
    /// Each fork asks this once its edge is open. An erase pass reads the edges before it takes unit postings, so a fork whose
    /// edge it does not see finds every restore from before that erase here (`posting_wait.rs` in `rtdb-erasure`). In the same
    /// way a list of the parent's forks that does not name this one saw an ended parent before this read
    /// (`RTDB.Cell.ForkList`).
    async fn require_fork_parent(&self, observed: &Observed, version: Version) -> Result<()> {
        let db = observed.db;
        if let Some(restore) = observed.record.value.last_restore().committed {
            let line = self.line_at(observed).await?.ok_or_else(no_head)?;
            let marker = line.version(Lsn(restore.frame))?.0;
            if (UndoneSpan { cap: restore.target.position, marker }).contains(version.0) {
                return Err(Anomaly::cut_undone(db.0.into_bytes(), marker, restore.target.position, restore.target.time_micros));
            }
        }
        if observed.standing.is_ended() {
            if self.retains_cut(observed, version).await? { return Ok(()); }
            return Err(Anomaly::gone(format!("{db} has ended")));
        }
        observed.standing.require_unquarantined(db)?;
        use rtdb_cell_bridge::standing_admission::StandingAdmission as _;
        observed.standing.writer_admission().require_unsuspended(&self.own.scope.db(db.0))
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
            self.databases.collection().close_fork_edge(&opener.domain_floor(), &self.own.log, edge.parent.0, edge.child.0).await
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

    /// The image of `child` at the cut `from`. The writer that this node holds makes it, and else a reader of the log.
    async fn fork_image(
        &self, observed: &Observed, child: Db, from: ForkFrom, window: Option<Duration>, terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<RootImage> {
        if let Some(serving) = self.held(observed.db).filter(|seat| self.names_tenure(observed, seat).is_some()) {
            return serving.runtime().await?.lifecycle.fork_image(ForkImageRequest::Ordinary { child: child.0, from, window, terms }).await;
        }
        let reader = self.reader_of(observed).await?;
        let runtime = self.databases.opener().runtime(Arc::new(reader)).await?;
        let witnessed = self.own.log.time_window().await?;
        runtime.lifecycle.fork_image(ForkImageRequest::Cold {
            child: child.0, from, window,
            birth_time: witnessed.upper(), witnessed_floor: Some(witnessed.lower().timestamp()), terms,
        }).await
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

    /// Whether the ended parent still retains the selected cut for forks.
    async fn retains_cut(&self, parent: &Observed, cut: Version) -> Result<bool> {
        let Some(EndingOrder::Successor(evidence)) = parent.record.value.end_order() else { return Ok(false) };
        let Some(until) = evidence.retain_until_micros else { return Ok(false) };
        let witness = self.fork_time(rtdb_cell_registers::timing::ValidatedClockBounds::DEFAULT).await?;
        // The terminal retention is a lease the ended parent's forks hold: only the keeper-witnessed lower bound lapses it.
        use retention_step::Retention;
        match retention_step::retention(
            lapse::lapsed(Timestamp(until), Some(witness.safe_lower())),
            lapse::before(Timestamp(until), witness.safe_upper()),
            cut.0, parent.record.value.retained().floor.position,
        ) {
            Retention::Expired => Ok(false),
            Retention::Overlap => Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_RETENTION_OVERLAP,
                "Keeper time overlaps the parent's terminal retention deadline; retry the fork")),
            Retention::Retired => Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED,
                "The fork cut is below the sealed parent's restorable floor")),
            Retention::Retained => Ok(true),
        }
    }

    /// A reader of the database as `observed` has it.
    pub(super) async fn reader_of(&self, observed: &Observed) -> Result<WriterHandle> {
        let (opener, db) = (self.databases.opener(), observed.db.0);
        if let LogPlace::Returning = &observed.log { return Err(crate::observed::coming_back(observed.db)); }
        if observed.left() {
            return Err(self.records.departure(&self.cell, &self.pool, observed.db, observed.life()).await?.refusal());
        }
        let ended = observed.standing.is_ended();
        let rooted = ended && self.own.log.durable_root(DatabaseId::from(db)).await.map_err(rtdb_log::StorageRefusal::anomaly)?.is_some();
        match fork_step::fork_reader_mode(ended, rooted) {
            fork_step::ForkReaderMode::SealedEnd => opener.sealed_reader(db).await,
            fork_step::ForkReaderMode::EndedMember => opener.ended_member_reader(db).await,
            fork_step::ForkReaderMode::ActiveOrCold if observed.is_parked() => opener.recorded_reader(db).await,
            fork_step::ForkReaderMode::ActiveOrCold => opener.latest_reader(db).await,
        }
    }
}

impl Seats {
    /// Pins the parent checkpoint and publishes the child root without copying row data.
    pub(super) async fn fork_root(
        &self, parent: Db, child: Db, cut_position: u64, window: Option<Duration>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<RootImage> {
        let observed = self.observe(parent).await?.ok_or_else(no_head)?;
        self.require_fork_parent(&observed, Version(cut_position)).await?;
        let cold = self.fork_image(&observed, child, ForkFrom::Position(cut_position), window, terms).await
            .inspect_err(|refused| self.report_refused_fork(parent, refused))?;
        self.publish_birth_root(parent, child, cold).await
    }

    /// The signed birth of `child`, once a writer of it has signed one.
    pub async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> { self.birth_evidence(child).await }

    /// The keepers' X-7 witnessed true-time interval (`earliest_end_us`, `latest_begin_us`) paired
    /// with exact `policy_floor` and fleet `effective_bounds`, checked against this cell under
    /// cluster consistency and the pool's clock bounds: fork expiry and cell-level idle
    /// reclamation rely on it without needing any held database.
    pub async fn fork_time(&self, minimum: rtdb_cell_registers::timing::ValidatedClockBounds) -> Result<rtdb_cell_registers::timing::ForkTimeWitness> {
        fork_time(&self.own, minimum).await
    }
}

/// When a timer fires that takes back what an attempt left `bound` after the keepers' `hi_micros`. A wall clock that runs ahead
/// is held to the keepers' upper end, so it cannot put the timer off for as long as it is wrong. The timer that fires early
/// finds that its deadline has not passed for the keepers' lower end, and waits again.
pub(super) fn cleanup_at(wall_ms: i64, hi_micros: i64, bound: Duration) -> rtdb_store::register::Millis {
    fork_step::cleanup_deadline_ms(wall_ms, hi_micros.div_euclid(1_000), rtdb_cell_registers::timing::millis(bound))
}

/// The time of `pool`'s keepers, which every pool-level timer of a birth is armed and fired by.
pub async fn fork_time(
    pool: &rtdb_cell_registers::pool_logs::ScopedLog, minimum: rtdb_cell_registers::timing::ValidatedClockBounds,
) -> Result<rtdb_cell_registers::timing::ForkTimeWitness> {
    let witnessed = pool.log.time_window()
        .await
        .map_err(|error| {
            Anomaly::from_code(
                rtdb_cell_registers::errors::WITNESS_UNCHECKED,
                format!("The keepers' time witness for fork expiry does not check ({error}); retry"),
            )
        })?;
    rtdb_cell_registers::timing::ForkTimeWitness::from_window(witnessed, minimum)
}
