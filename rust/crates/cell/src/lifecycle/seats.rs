//! The writer-bound half of the node's [`HeadAuthority`](super::acts::HeadAuthority) (Pass C §3.2, §3.4,
//! T11a, Amendment 8).
//!
//! [`Seats`] owns every act on a database that needs this node's writer: opening the log under the [`SeatGrant`] that the
//! recorded [`Standing`] admits and recording the writer, parking the writer that is held, restoring a parked log, taking over a
//! moved log, declaring a log lost, births, pass E's `derive` over committed state and the history-window record. Its sibling
//! [`PoolHeads`](super::pool_heads::PoolHeads) owns the acts that need no writer. [`NodeHeads`](super::node_heads::NodeHeads)
//! composes the two.
//!
//! The seated writer lives only in the database's [`Tenancy`](crate::residency::Tenancy): a seat swaps it to
//! `Held{writer}`, and a park or a release swaps it to `Released`. Every call here runs under the database's turn, which
//! [`LifecycleActs`](super::acts::LifecycleActs) holds.
//!
//! What a writer admits is the grant built here from the `Standing` that its seat was recorded over. A quarantined or ended
//! database has no writer, and a suspended one holds only a transient erase-only seat (Amendment 8).

use std::sync::Arc;
use std::time::Duration;

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_membership::membership::{HotWriter, Membership, NamedWriter};
use rtdb_cell_registers::standing::errors::STANDING_STATE;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::durable_roots::{ColdImage as RootImage, ColdRoot, RootRef};
use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_log::{CommittedPacket, MutationError, no_head};
use rtdb_storage_encoding::coord::{Lsn, SuspensionFence, TerminalCut, Version, WriterEpoch};
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_store::register::CasOutcome;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::{SeatGrant, WriterHandle};


mod asked_dues;
mod bear_run;
mod birth;
mod evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod grant_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod instant_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leave_run;
mod loss;
mod movement;
mod park_run;
mod parking;
pub mod refused_open;
mod restore;
mod retire_run;
mod seat_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod seats_step;
mod wake;
pub use parking::{CertifyPark, ParkImage};
use super::seat_types::Handed;
use super::acts::{RestoreFrontier, SealOutcome, WriterSeat};
use super::own_write;
pub(super) use wake::take_log;
use rtdb_cell_records::restore_points::{ReadableFloor, RestorableRange, RestorePoints};
use crate::seat::{Seat, SeatKind};
use self::grant_step::{Granted, Stood, judge_grant};
use crate::databases::WriterDatabases;
use crate::residency::occupancy;
use crate::decide::{self, Place};
use crate::observed::{LogPlace, Observed};
use crate::tenure::{self, Decision, Named, Permit, SealOver, SealedTenure, Serving};
use rtdb_fold_persisted::obligations::{Disposition, DueReporter, EndDisposition};
use rtdb_history::attachment::due::{DuePurpose, DueSet, ReportPosition};
use crate::dues::due_queue::{DueKind, DueMarker};
use rtdb_store::register::ScopeRef;
use rtdb_cell_registers::records::{
    AdmittedRestore, ControlRecords, MoveAuthority, MoveGuard, MovePhase, ParkedSeal, RestoreReceipt, RestoredCut, ServingScope, later_commit,
};
use crate::dues::due_store::DueStore;
use crate::residency::{Opened, Residency, Seated, Tenancy, TenancyState};
use rtdb_cell_registers::standing::{
    ExpectedHead, KeptSeal, ParkedCut, Service, Standing, StandingEvent, StandingRefusal, SuspensionCut, SuspensionId,
};

/// A writer on its way out. The fault that it withdrew over moves to its tenancy however the way ends, also where the caller that
/// gave the writer up is dropped at one of the waits: the seat goes with that caller, and the fault would go with it.
struct GivenUp<'a> {
    tenancy: &'a Tenancy,
    seat: &'a Seat,
    epoch: u64,
}

impl Drop for GivenUp<'_> {
    fn drop(&mut self) {
        if let Some(incident) = incident_of(self.tenancy.db(), self.epoch, self.seat) { self.tenancy.owe_incident(incident); }
    }
}

/// The incident of a writer that withdrew over a fault in its log. A writer that withdrew for another reason has none.
pub(super) fn incident_of(db: Db, epoch: u64, seat: &Seat) -> Option<rtdb_cell_registers::records::QuarantineEvidenceRecord> {
    seat.writer().status().failure.and_then(|failure| wake::fault_of(db, epoch, &failure))
}

/// How long after a birth attempt begins its fork edge and its unbound timer take back what it left.
///
/// They fire by keeper time. The attempt ends itself earlier by [`Monotonic::sleep`], which on Linux stands still while the
/// machine is suspended. So an attempt on a machine that was suspended can write after its timer fired, and nobody takes that
/// back.
///
/// [`Monotonic::sleep`]: bijection_effects::Monotonic::sleep
pub(super) const BIRTH_BOUND: Duration = Duration::from_secs(420);

/// How long a storage request that an attempt sent last may still land after the attempt gave up.
pub(super) const BIRTH_IN_FLIGHT: Duration = rtdb_store::register::REQUEST_IN_FLIGHT;

#[derive(Clone)]
enum ParkPurpose {
    Idle,
    Erase { writer_epoch: u64, standing: Standing },
    /// `writer_epoch` is that of the writer that is held. The identity may name an older one.
    Suspend { identity: SuspensionId, writer_epoch: u64, standing: Standing },
    /// The log holds a restore above the cut of the suspension, which ends it.
    Restored { writer_epoch: u64, standing: Standing },
}

/// The kind of seat that opens under `standing`: a suspended database admits only a transient erase-only seat.
pub fn seat_kind(standing: &Standing) -> SeatKind {
    match seats_step::seat_kind_for_standing(standing.is_suspended()) {
        seats_step::SeatKindTag::Erasure => SeatKind::Erasure,
        seats_step::SeatKindTag::Serving => SeatKind::Serving,
    }
}

fn standing_grant_inputs(standing: &Standing) -> (Stood, Option<(&SuspensionId, &SuspensionCut)>) {
    match standing {
        Standing::Ended(_) => (Stood::Ended, None),
        Standing::Live { quarantine: Some(_), .. } => (Stood::Quarantined, None),
        Standing::Live { service, quarantine: None, .. } => match service {
            Service::Serving { retired_through, .. } => (Stood::Serving(*retired_through), None),
            Service::Resuming { retired_through, .. } => (Stood::Resuming(*retired_through), None),
            Service::Suspending { identity, cut, retired_through } => (Stood::Suspending(*retired_through), Some((identity, cut))),
            Service::Suspended { identity, fence, retired_through, .. } => (Stood::Suspended(*retired_through), Some((identity, fence))),
        },
    }
}

/// The grant a seat of `kind` opens its writer under, from the recorded `Standing` (Pass C §3.4).
///
/// An ended or quarantined database has no writer. A suspended one holds no idle seat: it admits only a
/// transient erase-only seat. A database suspending or resuming retires every epoch through its
/// `retired_through`.
pub fn seat_grant(db: Db, standing: &Standing, kind: SeatKind, pool: &Pool, cell: &Cell) -> Result<SeatGrant> {
    let (stood, suspension) = standing_grant_inputs(standing);
    match judge_grant(stood, kind == SeatKind::Erasure) {
        Granted::Ended => Err(Anomaly::from_code(rtdb_cell_registers::errors::SEAT_REFUSED, "An ended database has no writer")),
        Granted::Quarantined => Err(rtdb_cell_registers::standing::quarantined(db)),
        // It holds no idle seat, and only a transient erase-only seat is admitted.
        Granted::Suspended => Err(suspension.map_or_else(
            || Anomaly::from_code(rtdb_writer::errors::SUSPENDED, "A suspended database holds no idle seat"),
            |(identity, fence)| identity.refusal(fence, pool, cell),
        )),
        Granted::Serving(retired_through) => Ok(SeatGrant::Serving { retired_through }),
        Granted::ErasureOnly(retired_through) => Ok(SeatGrant::ErasureOnly {
            retired_through,
            scope: suspension.map(|(identity, _)| suspension_scope(identity)),
            fence: suspension.map(|(_, fence)| suspension_fence(fence)),
        }),
    }
}

/// The scope a suspension names: the database and the writer epoch it suspended, which `rtdb/suspended` carries.
fn suspension_scope(identity: &rtdb_cell_registers::standing::SuspensionId) -> rtdb_store::register::ScopeRef {
    rtdb_store::register::ScopeRef { database_id: Db(identity.database_id), writer_epoch: identity.writer_epoch }
}

/// The fence a suspension parked at, which `rtdb/suspended` carries.
fn suspension_fence(cut: &SuspensionCut) -> SuspensionFence { cut.fence() }

/// The refusal every use of an erase-only seat but an erase answers: `rtdb/suspended` with the suspension's scope and
/// fence, never `NotHere`, so a caller retries for erasure. `None` for a serving seat, or an erase-only seat that names
/// no suspension.
pub fn erase_only_refusal(grant: SeatGrant, db: &rtdb_domain::placement::DbRef) -> Option<Anomaly> {
    let is_erasure = matches!(grant, SeatGrant::ErasureOnly { .. });
    let has_scope = matches!(grant, SeatGrant::ErasureOnly { scope: Some(_), .. });
    if !seats_step::erase_only_grant_has_scope(is_erasure, has_scope) {
        return None;
    }
    let SeatGrant::ErasureOnly { retired_through, scope: Some(scope), fence } = grant else { return None };
    rtdb_writer::WriterAdmission::Suspended { scope, fence, retired_through }.require_unsuspended(db).err()
}

fn head_moved(db: Db, detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db} moved on: {detail}"))
}

/// What the writer answered to an edit, which it says itself. A refusal behind an append is open by its type.
fn writer_wrote_nothing<T>(answer: &Result<T>) -> bool {
    let not_applied = answer.as_ref().is_err_and(|refused| refused.effect() == rtdb_value::error::OutcomeEffect::NotApplied);
    seats_step::writer_wrote_nothing_status(answer.is_err(), not_applied)
}

fn not_held(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD, format!("{db}: this node does not write it"))
}

fn ended(db: Db) -> Anomaly {
    Anomaly::from_code(STANDING_STATE, format!("{db} has ended"))
}

/// The construction parts of [`Seats`].
pub struct SeatsParts {
    pub cell: Cell,
    pub pool: Pool,
    /// This node's id, as its certificate names it: who armed a due item.
    pub node: NodeId,
    /// The key that this node advertises to its peers, by which a record names its writers.
    pub me: [u8; 32],
    pub own: rtdb_cell_registers::pool_logs::ScopedLog,
    pub databases: Arc<dyn WriterDatabases>,
    pub registers: DueStore,
    pub residency: Arc<Residency>,
}

/// Passive writer-bound authority of one pool node (Pass C §3.2: the acting node owns head authority).
pub struct Seats {
    cell: Cell,
    pool: Pool,
    node: NodeId,
    me: [u8; 32],
    own: rtdb_cell_registers::pool_logs::ScopedLog,
    databases: Arc<dyn WriterDatabases>,
    registers: DueStore,
    records: ControlRecords,
    residency: Arc<Residency>,
    refused_opens: refused_open::RefusedOpens,
    /// Certifies the recovery image of every log that this node parks, on a node of a Cell that ships them.
    park_recovery: std::sync::OnceLock<Arc<dyn CertifyPark>>,
}

/// A sample of progress relative to the installed writer's opening.
#[cfg(feature = "test-support")]
#[derive(Debug)]
pub struct WriterProgress {
    pub database: DatabaseId,
    /// Absent if the applied frontier still precedes this writer.
    pub applied_since_open: Option<u64>,
}

impl Seats {
    pub fn new(parts: SeatsParts) -> Self {
        let SeatsParts { cell, pool, node, me, own, databases, registers, residency } = parts;
        let records = registers.control_records();
        Self {
            cell, pool, node, me, own, databases, registers, records, residency, refused_opens: Default::default(),
            park_recovery: Default::default(),
        }
    }

    /// Certifies from here on what this node parks. The first certifier stays.
    pub fn install_park_recovery(&self, certify: Arc<dyn CertifyPark>) { drop(self.park_recovery.set(certify)); }

    pub fn me(&self) -> [u8; 32] { self.me }

    pub fn cell(&self) -> &Cell { &self.cell }

    pub fn pool(&self) -> &Pool { &self.pool }

    pub fn pool_log(&self) -> &rtdb_cell_registers::pool_logs::ScopedLog { &self.own }

    pub fn registers(&self) -> &DueStore { &self.registers }

    pub(crate) fn opener(&self) -> &rtdb_writer::DatabaseOpener { self.databases.opener() }

    pub(super) fn databases(&self) -> &Arc<dyn WriterDatabases> { &self.databases }

    pub(super) fn node(&self) -> &str { self.node.as_str() }

    pub(super) async fn report_due(&self, db: Db, position: ReportPosition, set: &DueSet) -> Result<()> {
        crate::dues::due_runner::CellDueReporter::new(self.registers.clone(), self.cell.clone(), self.pool.clone(), self.node.as_str())
            .report(db.0, position, set).await
    }

    /// What the cell records of `db` and where its log is, or `None` before its birth.
    pub async fn observe(&self, db: Db) -> Result<Option<Observed>> {
        Observed::read(&self.records, &self.cell, &self.own, db).await
    }

    /// The version of `db` and where it leaves an act of this node.
    pub async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        observed.record.value.require_not_moving()?;
        let place = match decide::place(&observed, &self.me) {
            Some(place) => place,
            None => {
                let departure = self.records.departure(&self.cell, &self.pool, db, observed.life()).await?;
                Place::Ended { moved: match departure {
                    rtdb_cell_registers::records::Departure::Moved(route) => Some(route.pool),
                    rtdb_cell_registers::records::Departure::Gone => None,
                } }
            }
        };
        Ok(Some((observed.version(), place)))
    }

    /// The writer this node holds for `db`, if it is seated here.
    pub fn held(&self, db: Db) -> Option<Arc<Seat>> {
        self.residency.get(db).and_then(|tenancy| tenancy.held()).map(|seated| seated.seat)
    }

    #[cfg(feature = "test-support")]
    async fn observed_seat(&self, scope: &ServingScope, seat: &Arc<Seat>) -> Result<Lsn> {
        let db = scope.r#ref.database_id;
        let epoch = scope.r#ref.writer_epoch;
        let observed = self.observe(db).await?.ok_or_else(|| not_held(db))?;
        if scope.cell != self.cell || scope.pool != self.pool
            || !self.held(db).is_some_and(|held| Arc::ptr_eq(&held, seat))
            || !self.names_tenure(&observed, seat).is_some_and(|serving| serving.holds(epoch))
        {
            return Err(not_held(db));
        }
        observed.writer().map(|writer| writer.opened_at()).ok_or_else(|| not_held(db))
    }

    /// Samples progress without reserving the next append.
    #[cfg(feature = "test-support")]
    pub async fn simulated_writer(&self, scope: &ServingScope) -> Result<WriterProgress> {
        let seat = self.writer_for(scope.r#ref.database_id)?;
        let opened_at = self.observed_seat(scope, &seat).await?;
        let through = seat.writer().watch_applied().position();
        Ok(WriterProgress {
            database: DatabaseId::from(scope.r#ref.database_id.0),
            applied_since_open: through.0.checked_sub(opened_at.0),
        })
    }

    /// The parts in which the attached writer's state differs from a replay of its own log.
    #[cfg(feature = "test-support")]
    pub async fn simulated_replay_differences(&self, scope: &ServingScope) -> Result<Vec<String>> {
        let seat = self.writer_for(scope.r#ref.database_id)?;
        self.observed_seat(scope, &seat).await?;
        let differences = seat.writer().replay_differences().await?;
        self.observed_seat(scope, &seat).await?;
        Ok(differences)
    }

    /// Opens a logical cut through the attached writer, refusing a seat change during the read.
    #[cfg(feature = "test-support")]
    pub async fn simulated_frame(&self, scope: &ServingScope, position: u64) -> Result<Option<rtdb_log::CommittedPacket>> {
        let seat = self.writer_for(scope.r#ref.database_id)?;
        self.observed_seat(scope, &seat).await?;
        let frame = seat.writer().adapter_cut_evidence(position).await?;
        self.observed_seat(scope, &seat).await?;
        Ok(frame)
    }

    /// Ends this node's writing of `db`: the tenancy is `Released`, the serving region ends (the node stops
    /// answering for it), then the writer shuts down. Called after an act that took the log away, and after a failed one: the
    /// next wake opens the log again.
    pub async fn release(&self, db: Db) {
        let Some(tenancy) = self.residency.get(db) else { return };
        let prior = tenancy.swap_state(TenancyState::Released);

        if let TenancyState::Held(Seated { seat, tenure, .. }) = prior {
            let _leaving = GivenUp { tenancy: &tenancy, seat: &seat, epoch: tenure.epoch() };
            self.residency.stop_serving(db).await;
            self.close(&tenancy, &seat, tenure.epoch()).await;
        }
    }

    /// Ends a writer of `tenancy`'s database that opened at `epoch`, and drops what it held in memory. The fault that it withdrew
    /// over moves to the tenancy first, where the next act under the turn records it.
    pub(super) async fn close(&self, tenancy: &Tenancy, seat: &Seat, epoch: u64) {
        let db = tenancy.db();
        let _leaving = GivenUp { tenancy, seat, epoch };
        if let Err(error) = seat.end().await {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name, "The writer did not shut down cleanly");
        }
    }

    /// The keeper-witnessed system time of `db`'s cut at `version`, from its writer here or its newest root.
    pub async fn cut_time(&self, db: Db, version: Version) -> Result<Option<i64>> {
        if !seats_step::cut_time_version_nonzero(version.0) { return Ok(None) }
        if let Some(serving) = self.held(db) {
            return Ok(serving.writer().restore_cap_time(version).await?.map(|time| time.0));
        }
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        reader.load_newest_root().await?;
        Ok(reader.restore_cap_time(version).await?.map(|time| time.0))
    }

    /// How far the versions of the database lie above its log positions ([`crate::observed_line`]), also where only
    /// its birth root says so.
    pub(super) async fn line_at(
        &self, observed: &Observed,
    ) -> Result<Option<rtdb_frame_evidence::frame_header::FrameCoordinates>> {
        let buffers = self.databases.opener().buffers();
        crate::observed_line::observed_line(&self.own, observed, Some(buffers.object_store().as_ref())).await
    }

    /// Pass E's pure `derive` over `db`'s committed state: the seated writer's folded head when it is held here,
    /// else the newest root a reader loads. A database that moved out owes nothing in the pool it left.
    /// Every database is born with a root, so one without any root is damaged and is refused: an empty answer would drop
    /// its due work.
    pub async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet> {
        let tag = match disposition {
            Disposition::Ended(EndDisposition::Moved) => seats_step::DeriveDispositionTag::Moved,
            Disposition::Ended(EndDisposition::Dropped) => seats_step::DeriveDispositionTag::Dropped,
            Disposition::Serving | Disposition::Parked => seats_step::DeriveDispositionTag::ServingOrParked,
        };
        match seats_step::derive_disposition_action(tag) {
            seats_step::DeriveAction::Empty => return Ok(DueSet::empty()),
            // Lifecycle announces disposal in the cover report before End is selected. The
            // disposal executor checks the selected End and any retention hold before collecting.
            seats_step::DeriveAction::DisposeAtZero => {
                return Ok(DueSet::from_iter([DuePurpose::Dispose { at_micros: 0 }]));
            }
            seats_step::DeriveAction::ReadState => {}
        }
        if let Some(serving) = self.held(db) {
            return Ok(serving.writer().due_report(disposition).await?.1);
        }
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        reader.load_newest_root().await?;
        Ok(reader.due_report(disposition).await?.1)
    }

    /// The writer this node serves `db` with, for an act on it under the turn.
    pub(super) fn writer_for(&self, db: Db) -> Result<Arc<Seat>> {
        self.held(db).ok_or_else(|| not_held(db))
    }

    /// Appends pass B's `Record::HistoryWindow` on the writer this node holds, answering its position.
    pub async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64> {
        let serving = self.writer_for(db)?;
        own_write(serving.writer().set_history_window(window), writer_wrote_nothing).await?;
        let applied = serving.writer().applied_frontier().await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(applied.cut.basis.position())
    }

    /// Evidence that `observed` names the writer of `serving`, which still occupies its seat. Another node, another pool, and
    /// another tenure of this node are not named.
    pub(crate) fn names_tenure(&self, observed: &Observed, serving: &Seat) -> Option<Serving> {
        let named = Named::read(&self.me, observed.writer().map(|writer| (writer.key, writer.epoch())));
        Serving::read(occupancy(serving).epoch(), named)
    }

    /// [`Self::names_tenure`] of a writer that may answer for the database: nobody quarantined it.
    pub(crate) fn serves(&self, observed: &Observed, serving: &Seat) -> Option<Serving> {
        let found = self.names_tenure(observed, serving);
        if seats_step::serves_admitted(found.is_some(), observed.standing.is_quarantined()) { found } else { None }
    }

    /// The permit to replace the writer of `db` that the record at `version` names, if one exact read of that writer's own
    /// advertisement proves it gone. A live, unreadable or unverifiable writer is not gone.
    pub(super) async fn writer_gone(
        &self, db: Db, version: u64, writer: [u8; 32], wall: &dyn bijection_effects::WallClock,
    ) -> Result<Option<Permit>> {
        let id = DatabaseId::from(db.0);
        let Some(record) = self.records.read_standing(&self.cell, db).await? else { return Ok(None) };
        let Some(state) = self.own.log.state(id).await.map_err(rtdb_log::StorageRefusal::anomaly)? else { return Ok(None) };
        let Some(subject) = HotWriter::bound(&self.own.scope.db(db.0), &record.value, &state) else { return Ok(None) };
        let deadline = DispatchBudget::standard(&self.databases.opener().settings().monotonic);
        let NamedWriter::Absent(absence) =
            Membership::exact_writer_standing(&self.records, &self.cell, self.pool(), subject, wall, &deadline).await
        else {
            return Ok(None);
        };
        if !absence.names(version, writer) { return Ok(None); }
        absence.trace_nomination();
        Ok(Some(Permit::from(&absence)))
    }

    /// Takes the log of `db`, which no writer can open, over the record at `version`, and answers the version and the epoch that
    /// the record has then. The capability is dropped, so nothing is ever committed at that epoch.
    pub(super) async fn seal_unopened(&self, db: Db, version: u64, permit: Permit, standing: &Standing) -> Result<(u64, u64)> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        observed.record.value.require_not_moving()?;
        observed.standing.require_unquarantined(db)?;
        observed.standing.require_not_resuming()?;
        if !seats_step::unopened_matches(observed.version(), version, observed.standing == *standing) {
            return Err(head_moved(db, "the record its Drop was judged at changed"));
        }
        self.seal_over(&observed, permit)?;
        let writer = self.take(&observed).await?;
        let found = self.own.log.tip(DatabaseId::from(db.0)).await.map_err(rtdb_log::StorageRefusal::anomaly)?;
        let epoch = writer.generation().epoch();
        let seat = rtdb_cell_registers::records::SeatedWriter::new(self.node.clone(), self.me, epoch, found);
        let opening = rtdb_cell_registers::records::Opening { seat, birth: None };
        let recorded = self.record_seat(db, &observed.record, wake::SeatWrite::Serve, &opening).await?;
        Ok((recorded, epoch.0))
    }

    /// Releases any writer this node still holds for `db` once the database left its tenure or was quarantined, under the
    /// caller's turn. Another node can quarantine a database that this writer serves: an incident of the writer it replaced.
    /// Read errors propagate (I05-07, I05-08).
    pub async fn hygiene(&self, db: Db) -> Result<()> {
        let Some(held) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else { return Ok(()) };
        if seats_step::hygiene_releases_seat(occupancy(&held.seat).releases(held.writer_epoch()), true, true, false) {
            self.release(db).await;
            return Ok(());
        }
        let observed = self.observe(db).await?;
        let (head_observed, names_tenure, is_quarantined) = match &observed {
            Some(observed) => (true, self.names_tenure(observed, &held.seat).is_some(), observed.standing.is_quarantined()),
            None => (false, false, false),
        };
        if seats_step::hygiene_releases_seat(false, head_observed, names_tenure, is_quarantined) {
            self.release(db).await;
        }
        Ok(())
    }
}

/// The basis of an act decided over `standing` at writer epoch `epoch`. The digest is of the one encoding that a record holds.
fn standing_decision(epoch: u64, standing: &Standing) -> Result<Decision> {
    Ok(Decision { epoch, standing: rtdb_log::root_digest(&standing.encode()?) })
}

/// What `observed` records now, as a controlled act compares it with what it was decided on.
fn decision_now(observed: &Observed) -> Result<Decision> { standing_decision(observed.writer_epoch(), &observed.standing) }

/// The lowest writer epoch a seat over `standing` may land at: one past every retired epoch.
pub fn standing_floor(standing: &Standing) -> u64 {
    match standing {
        Standing::Live { service, .. } => seats_step::standing_floor_epoch(false, service.retired_through()),
        Standing::Ended(_) => seats_step::standing_floor_epoch(true, 0),
    }
}

mod fork;
pub(crate) use birth::{arm_late_birth, birth_deadline};
pub(super) use fork::fork_time;
mod quarantine;
mod terminal;
pub(super) use terminal::{can_pass, counters_pending, counters_unread};

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_registers::standing::{Quarantine, TerminalDecision};

    fn granted(standing: &Standing, kind: SeatKind) -> Result<SeatGrant> {
        seat_grant(Db(uuid::Uuid::from_u128(1)), standing, kind, &Pool::new("pool"), &Cell::new("cell"))
    }

    fn suspended() -> Standing {
        let identity = SuspensionId { database_id: uuid::Uuid::from_u128(1), writer_epoch: 4, retry_key: b"k".to_vec(), began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
        let cut = SuspensionCut { head_position: 9, cut_version: Version(109), head_version: 5, time_micros: None, frame_digest: None };
        Standing::default()
            .step(StandingEvent::BeginSuspend { identity: identity.clone(), cut })
            .and_then(|suspending| suspending.step(StandingEvent::CompleteSuspend { identity, cut, fence_sealed: None }))
            .unwrap()
    }

    #[test]
    fn a_serving_standing_grants_a_serving_seat_above_its_retired_epochs() {
        let standing = Standing::Live { service: Service::Serving { retired_through: 6, resumed: None }, quarantine: None, retired_move: None, unbound: false };
        assert_eq!(granted(&standing, SeatKind::Serving).unwrap(), SeatGrant::Serving { retired_through: 6 });
        assert_eq!(standing_floor(&standing), 7);
    }

    #[test]
    fn a_suspended_standing_holds_no_idle_seat_and_admits_only_a_transient_erase_seat() {
        let standing = suspended();
        assert_eq!(seat_kind(&standing), SeatKind::Erasure);
        assert_eq!(seat_kind(&Standing::default()), SeatKind::Serving);
        let refused = granted(&standing, SeatKind::Serving).unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
        let scope = refused.held_scope().unwrap();
        assert_eq!((scope.writer_epoch, scope.pool.as_str(), refused.suspension_fence()), (4, "pool", Some((109, None))));
        assert!(matches!(granted(&standing, SeatKind::Erasure).unwrap(), SeatGrant::ErasureOnly { .. }));
    }

    #[test]
    fn a_suspended_erase_seat_carries_the_suspension_scope_and_fence_its_refusal_answers() {
        let grant = granted(&suspended(), SeatKind::Erasure).unwrap();
        assert_eq!(grant, SeatGrant::ErasureOnly {
            retired_through: 0,
            scope: Some(rtdb_store::register::ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 4 }),
            fence: Some(SuspensionFence { at: rtdb_storage_encoding::coord::Lsn(9), version: Version(109), time_micros: None }),
        });
        let db = rtdb_domain::placement::Scope {
            cell: "cell".to_owned().try_into().unwrap(),
            pool: rtdb_domain::placement::PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        }.db(uuid::Uuid::from_u128(1));
        let refused = erase_only_refusal(grant, &db).expect("a suspended erase seat refuses every other use");
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED, "a suspended database held for erase answers suspended, never NotHere");
        assert!(erase_only_refusal(SeatGrant::Serving { retired_through: 0 }, &db).is_none());
        assert!(erase_only_refusal(granted(&Standing::default(), SeatKind::Erasure).unwrap(), &db).is_none());
    }

    #[test]
    fn a_quarantined_or_ended_standing_has_no_writer() {
        let quarantined = Standing::Live {
            service: Service::default(),
            quarantine: Some(Quarantine { evidence_digest: [1; 32], verified_through: None }),
            retired_move: None, unbound: false,
        };
        let serving = granted(&quarantined, SeatKind::Serving).unwrap_err();
        assert_eq!(serving.code.name, rtdb_value::error::WRITER_QUARANTINED);
        assert!(serving.message.unwrap().contains(&Db(uuid::Uuid::from_u128(1)).to_string()));
        let db = Db(uuid::Uuid::from_u128(2));
        let erase = seat_grant(db, &quarantined, SeatKind::Erasure, &Pool::new("pool"), &Cell::new("cell")).unwrap_err();
        assert_eq!(erase.code.name, rtdb_value::error::WRITER_QUARANTINED);
        assert!(erase.message.unwrap().contains(&db.to_string()));
        let ended = Standing::Ended(TerminalDecision::Dropped { end_position: 3 });
        assert_eq!(granted(&ended, SeatKind::Serving).unwrap_err().code, rtdb_cell_registers::errors::SEAT_REFUSED);
        assert_eq!(standing_floor(&ended), u64::MAX);
    }

    #[test]
    fn a_resuming_standing_seats_a_serving_writer_that_retires_the_suspended_epochs() {
        let identity = SuspensionId { database_id: uuid::Uuid::from_u128(1), writer_epoch: 4, retry_key: vec![6; 16], began_by: rtdb_cell_registers::standing::SuspensionParty::caller("owner") };
        let cut = SuspensionCut { head_version: 6, head_position: 0, cut_version: rtdb_storage_encoding::coord::Version(0), time_micros: None, frame_digest: None };
        let standing = Standing::Live {
            service: Service::Resuming {
                identity,
                retired_through: 4,
                selected: Box::new(rtdb_cell_registers::standing::ResumeSelection {
                    order: rtdb_cell_registers::standing::ResumeOrder {
                        key: rtdb_cell_registers::standing::ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() },
                        fingerprint: [2; 32], retry_key: vec![3; 16],
                    },
                    pool: Pool::new("pool"), fence: cut, cut, successor_from: 8, verified_through: 0,
                    fence_sealed: None, sealed: None, due: DueSet::empty(),
                }),
            },
            quarantine: None,
            retired_move: None, unbound: false,
        };
        assert_eq!(granted(&standing, SeatKind::Serving).unwrap(), SeatGrant::Serving { retired_through: 4 });
        assert_eq!(standing_floor(&standing), 5);
    }

}

#[cfg(feature = "test-support")]
mod physical;
