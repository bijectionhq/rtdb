//! The writer-bound half of the node's [`HeadAuthority`](super::acts::HeadAuthority) (Pass C §3.2, §3.4,
//! T11a, Amendment 8).
//!
//! [`Seats`] owns every act on a database's head that needs this node's writer: sealing `Open{me}` and opening
//! the writer under the [`SeatGrant`] built from the sealed [`Standing`], parking a held `Open` head, the writer's
//! roll, restoring a parked head, adopting a moved head, declaring a held head lost, births, pass E's `derive`
//! over committed state and the history-window record. Its sibling [`PoolHeads`](super::pool_heads::PoolHeads)
//! owns the head register; [`NodeHeads`](super::node_heads::NodeHeads) composes the two.
//!
//! The seated writer lives only in the database's [`Tenancy`](crate::residency::Tenancy): a seat swaps it to
//! `Held{writer}`, a park, a release or a lost roll swaps it to `Released`. Every call here runs under the
//! database's turn, which [`LifecycleActs`](super::acts::LifecycleActs) holds.
//!
//! The writer reads no control register: what it admits is the grant built here from the `Standing` the seat
//! committed. A quarantined or ended database has no writer, and a suspended one holds only a transient
//! erase-only seat (Amendment 8).

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use {logkeeper_contract::{Checkpoint, CheckpointEvidence, HeadVersion, KeyDigest, Lsn}, logkeeper_proto::{Head, Next, Predecessor, Cause, SegmentRef, Sealed, Versioned, WriteFailure, Writer as LogWriter}, logkeeper_law::Settlement as SealSettlement};
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_membership::membership::{HotWriter, Membership, NamedWriter};
use rtdb_cell_registers::standing::errors::STANDING_STATE;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::durable_roots::{ColdImage as RootImage, ColdRoot};
use rtdb_writer::recovery::{ResealRefused, Way, Won};
use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_log::fence_backed::FenceBacked;
use rtdb_log::scoped_head::{HeadObservation, Named};
use rtdb_log::writer_seal::WriterSeal;
use rtdb_log::{DatabaseLog, EvidenceDigest, RootBasis, log_address, log_error, no_head, write_error};
use rtdb_storage_encoding::coord::{SuspensionFence, TerminalCut, Version, WriterEpoch};
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_store::register::CasOutcome;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, HEAD_MOVED, NOT_HELD, Result};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::{JudgedStanding, Role, Roll, SeatGrant, runtime::ReadPipeline};
use sha2::{Digest, Sha256};


mod adopt_run;
mod asked_dues;
mod bear_run;
mod birth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod grant_step;
mod hot_run;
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
mod roll_run;
mod seat_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seats_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seats_w41_step;
#[cfg(test)]
mod look_tests;
mod wake;
pub use wake::KeptLook;
use super::acts::{Handed, RestoreFrontier, SealOutcome, WriterSeat};
use super::{move_fence::MoveFence, own_write};
use super::succession::{Landing, MoveStep};
use rtdb_cell_records::restore_points::{ReadableFloor, RestorableRange, RestorePoints};
use crate::seat::{Seat, SeatKind};
use self::grant_step::{Granted, Stood, judge_grant};
use crate::databases::WriterDatabases;
use crate::residency::occupancy;
use crate::decide::{self, Continued, Loss, Place, Reseal};
use super::tenure::{self, Basis, Decision, Permit, SealOver, SealedTenure, Serving};
use rtdb_fold_persisted::obligations::{Disposition, DueReporter, EndDisposition};
use rtdb_history::attachment::due::{DuePurpose, DueSet, ReportPosition};
use crate::maintenance::due_queue::{DueKind, DueMarker};
use crate::fresh::FreshProbes;
use rtdb_store::register::ScopeRef;
use rtdb_cell_registers::records::{
    AdmittedRestore, ControlRecords, MoveAuthority, MoveGuard, MovePhase, ParkedSeal, RestoreReceipt, RestoredCut, ServingScope, later_commit,
};
use crate::maintenance::due_store::DueStore;
use crate::residency::{Opened, Residency, Seated, Tenancy, TenancyState};
use rtdb_cell_registers::standing::{
    ExpectedHead, KeptSeal, ParkedCut, Service, Standing, StandingEvent, StandingRefusal, SuspensionCut, SuspensionId,
};

/// A writer on its way out. The equivocation it reported moves to its tenancy however the way ends, also where the caller
/// that gave the writer up is dropped at one of the waits: the seat goes with that caller, and the report would go with it.
struct GivenUp<'a> {
    tenancy: &'a Tenancy,
    seat: &'a Seat,
}

impl Drop for GivenUp<'_> {
    fn drop(&mut self) {
        if let Some(report) = self.seat.writer().take_equivocation_now() { self.tenancy.owe_incident(report); }
    }
}

/// How many times a seal whose outcome is unknown is sent again from a head that did not move.
const SEAL_ATTEMPTS: u32 = 3;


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

struct MoveMembership {
    read: Arc<dyn ReadPipeline>,
    inherited_version: Option<Version>,
}

#[derive(Clone)]
enum ParkPurpose {
    Idle,
    Erase { writer_epoch: u64, standing: Standing },
    /// `writer_epoch` is the head's own. The identity may name an older one.
    Suspend { identity: SuspensionId, writer_epoch: u64, standing: Standing },
    Move { destination: Pool, authority: MoveAuthority, writer_epoch: u64, standing: Standing },
}

/// The kind of seat a seal under `standing` opens: a suspended database admits only a transient erase-only seat.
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

/// The grant a seat of `kind` opens its writer under, from the `Standing` the seat commits (Pass C §3.4).
///
/// An ended or quarantined database has no writer. A suspended one holds no idle seat: it admits only a
/// transient erase-only seat. A database suspending or resuming retires every epoch through its
/// `retired_through`.
pub fn seat_grant(standing: &Standing, kind: SeatKind, pool: &Pool, cell: &Cell) -> Result<SeatGrant> {
    let (stood, suspension) = standing_grant_inputs(standing);
    match judge_grant(stood, kind == SeatKind::Erasure) {
        Granted::Ended => Err(Anomaly::from_code(rtdb_cell_registers::errors::SEAT_REFUSED, "An ended database has no writer")),
        Granted::Quarantined => Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, "A quarantined database has no writer until its quarantine is cleared")),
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

/// What a writer's roll did (SPEC r4 §3.3; storage's `SeatStatus::needs_reseal`).
pub enum Rolled {
    /// Nothing was due, or nothing is held here.
    Kept,
    /// The writer rolled in place, keeping its seat and every append in flight.
    InPlace,
    /// The writer was torn down and a fresh writer of the same tenure seated above its fenced segment. Carries what
    /// [`Reopening`] returned: it is held until the fresh writer serves, so a session waits through the whole gap.
    Reseated(Box<dyn Send>),
    /// The writer is gone and no writer is held: the head stays `Open{me}` for the next wake to seal onward.
    Released,
}

fn head_moved(db: Db, detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved: {detail}"))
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

/// The anomaly a definite refusal of a `Open` seal answers. A moved or ended head is read again by the act. A writer
/// the keepers still hear (S1) answers [`WRITER_NOT_SILENT`](rtdb_cell_registers::errors::WRITER_NOT_SILENT), with
/// Logkeeper's wait before a fence can land as its `retry_after`: the wake decides from where the head is whether that
/// writer is another node's or a process of this node's own ([`crate::decide::wake_refused`]).
pub fn seat_refused(db: Db, refusal: Cause) -> Anomaly {
    seat_refused_with_rate(db, refusal, rtdb_domain::lapse::DEFAULT_MAX_RATE_PPM)
}

fn log_refusal_tag(refusal: &Cause) -> seats_step::LogRefusalTag {
    match refusal {
        Cause::HeadMoved { .. } => seats_step::LogRefusalTag::HeadMoved,
        Cause::Ended { .. } => seats_step::LogRefusalTag::Ended,
        Cause::NotSilent { .. } => seats_step::LogRefusalTag::NotSilent,
        Cause::NotWriter | Cause::Fenced => seats_step::LogRefusalTag::NotWriterOrFenced,
        _ => seats_step::LogRefusalTag::Other,
    }
}

/// Rate-parameterized counterpart of [`seat_refused`], sizing the `NotSilent`
/// `retry_after` wait with the pool's actual `ClockBounds::max_rate_ppm` (never
/// shorter than Logkeeper's baseline [`logkeeper_proto::fence_retry_after`]).
pub fn seat_refused_with_rate(db: Db, refusal: Cause, max_rate_ppm: u32) -> Anomaly {
    match (seats_step::seat_refusal_class(log_refusal_tag(&refusal)), refusal) {
        (seats_step::SeatRefusalClass::HeadMoved, Cause::HeadMoved { current }) => {
            head_moved(db, format!("found version {}", current.version.0))
        }
        (seats_step::SeatRefusalClass::EndedHeadMoved, Cause::Ended { .. }) => head_moved(db, "it ended"),
        (seats_step::SeatRefusalClass::NotSilent, Cause::NotSilent { remaining_ms }) => {
            Anomaly::from_code(rtdb_cell_registers::errors::WRITER_NOT_SILENT,
                format!("{db}: the keepers heard its segment's writer within q; a fence lands in {remaining_ms} ms at the earliest"))
                .with_retry_after(logkeeper_proto::fence_retry_after_with_rate(remaining_ms, max_rate_ppm))
        }
        (seats_step::SeatRefusalClass::NotHeld, _) => not_held(db),
        (_, refusal) => log_error(refusal),
    }
}

/// What a fenced roll holds while it tears the writer down and seats a fresh one: the agent's reopen of the
/// database's serving attachment, so a session reads on across the roll. A roll in place reopens nothing.
pub type Reopening = Box<dyn FnOnce() -> Box<dyn Send> + Send>;

/// A roll that reopens nothing: one inside a park, whose writer ends anyway.
pub fn no_reopening() -> Reopening { Box::new(|| Box::new(())) }

/// The construction parts of [`Seats`].
pub struct SeatsParts {
    pub cell: Cell,
    pub pool: Pool,
    /// This node's id, as its certificate names it: who armed a due item.
    pub node: NodeId,
    /// This node's writer key digest: what a `Open` head names it by.
    pub me: KeyDigest,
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
    me: KeyDigest,
    own: rtdb_cell_registers::pool_logs::ScopedLog,
    databases: Arc<dyn WriterDatabases>,
    registers: DueStore,
    records: ControlRecords,
    residency: Arc<Residency>,
    fresh: FreshProbes,
    park_recovery: std::sync::OnceLock<Arc<dyn rtdb_writer::CertifyPark>>,
    refused_opens: refused_open::RefusedOpens,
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
        let fresh = FreshProbes::new(own.clone());
        let records = registers.control_records();
        Self {
            cell, pool, node, me, own, databases, registers, records, residency, fresh, park_recovery: Default::default(),
            refused_opens: Default::default(),
        }
    }

    /// Installs the commissioned recovery capture before the host starts serving.
    pub fn install_park_recovery(&self, certify: Arc<dyn rtdb_writer::CertifyPark>) {
        assert!(self.park_recovery.set(certify).is_ok(), "park recovery is installed once");
    }

    pub fn me(&self) -> KeyDigest { self.me }

    pub fn cell(&self) -> &Cell { &self.cell }

    pub fn pool(&self) -> &Pool { &self.pool }

    pub fn pool_log(&self) -> &rtdb_cell_registers::pool_logs::ScopedLog { &self.own }

    pub fn registers(&self) -> &DueStore { &self.registers }

    pub(crate) fn opener(&self) -> &rtdb_writer::DatabaseOpener { self.databases.opener() }

    /// The replacement storage plane over this pool's storage domain and log, which a host wires as
    /// [`crate::lifecycle::region_recovery::history::ImportedHistory`]'s root (RG-833).
    pub fn replacement_root(&self) -> Arc<dyn crate::lifecycle::region_recovery::history::ReplacementRoot> {
        Arc::new(crate::lifecycle::region_recovery::root::ImportedRoots::new(
            self.cell.clone(), Arc::clone(&self.databases), self.own.clone(), self.registers.clone(), self.node.as_str().to_owned(),
        ))
    }

    pub(super) async fn report_due(&self, db: Db, position: ReportPosition, set: &DueSet) -> Result<()> {
        crate::maintenance::due_runner::CellDueReporter::new(self.registers.clone(), self.cell.clone(), self.pool.clone(), self.node.as_str())
            .report(db.0, position, set).await
    }

    fn log(&self, db: Db) -> DatabaseLog { self.own.database(db.0) }

    /// `db`'s checked head and writer epoch, or `None` before its birth.
    pub async fn observe(&self, db: Db) -> Result<Option<HeadObservation>> {
        let log = self.log(db);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Cause::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        rtdb_log::checked_head(&log, &observed.head.value)?;
        Ok(Some(observed))
    }

    /// `db`'s head version and where it leaves an act of this node.
    pub async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None); };
        let log = self.log(db);
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        let place = if seats_step::locate_head_in_pool(log.holds_pool(&observed.head)) {
            decide::place(&observed.head, self.me, &self.pool)?
        } else {
            let departure = self.records.departure(&self.cell, &self.pool, db, || crate::head_evidence::route_holder(&observed.head)).await?;
            Place::Ended { moved: match departure {
                rtdb_cell_registers::records::Departure::Moved(route) => Some(route.pool),
                rtdb_cell_registers::records::Departure::Gone => None,
            } }
        };
        Ok(Some((observed.head.version.0, place)))
    }

    /// The writer this node holds for `db`, if it is seated here.
    pub fn held(&self, db: Db) -> Option<Arc<Seat>> {
        self.residency.get(db).and_then(|tenancy| tenancy.held()).map(|seated| seated.seat)
    }

    #[cfg(feature = "test-support")]
    async fn observed_seat(&self, scope: &ServingScope, seat: &Arc<Seat>) -> Result<SegmentRef> {
        let db = scope.r#ref.database_id;
        let epoch = scope.r#ref.writer_epoch;
        let observed = self.observe(db).await?.ok_or_else(|| not_held(db))?;
        if scope.cell != self.cell || scope.pool != self.pool
            || !self.held(db).is_some_and(|held| Arc::ptr_eq(&held, seat))
            || Serving::read(occupancy(seat).epoch(), self.names_active(&observed, seat, epoch)).is_none()
        {
            return Err(not_held(db));
        }
        observed.head.value.segment().ok_or_else(|| not_held(db))
    }

    /// Samples progress without reserving the next append.
    #[cfg(feature = "test-support")]
    pub async fn simulated_writer(&self, scope: &ServingScope) -> Result<WriterProgress> {
        let seat = self.writer_for(scope.r#ref.database_id)?;
        let segment = self.observed_seat(scope, &seat).await?;
        let through = seat.writer().watch_applied().position();
        Ok(WriterProgress {
            database: DatabaseId::from_log_number(segment.genesis.log_ref.log.0),
            applied_since_open: through.0.checked_sub(segment.genesis.predecessor_end().0),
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
    pub async fn simulated_frame(&self, scope: &ServingScope, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        let seat = self.writer_for(scope.r#ref.database_id)?;
        self.observed_seat(scope, &seat).await?;
        let frame = seat.writer().adapter_cut_evidence(position).await?;
        self.observed_seat(scope, &seat).await?;
        Ok(frame)
    }

    /// Ends this node's writing of `db`: the tenancy is `Released`, the serving region ends (the node stops
    /// answering for it), then the writer shuts down. Called after any seal that moved the head away, and after a
    /// failed one (the head stays `Open{me}` and the next wake seals it onward).
    pub async fn release(&self, db: Db) {
        let Some(tenancy) = self.residency.get(db) else { return };
        let prior = tenancy.swap_state(TenancyState::Released);

        if let TenancyState::Held(Seated { seat, .. }) = prior {
            let _leaving = GivenUp { tenancy: &tenancy, seat: &seat };
            self.residency.stop_serving(db).await;
            self.close(&tenancy, &seat).await;
        }
    }

    /// Ends a writer of `tenancy`'s database and drops what it held in memory. The equivocation it withdrew over, if nobody took it, moves to the
    /// tenancy first, where the next act under the turn records it: a closed writer reports nothing.
    pub(super) async fn close(&self, tenancy: &Tenancy, seat: &Seat) {
        let db = tenancy.db();
        let _leaving = GivenUp { tenancy, seat };
        match seat.writer().take_equivocation().await {
            Ok(Some(report)) => tenancy.owe_incident(report),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name, "A closing writer could not say whether it equivocated");
            }
        }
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

    /// How far the versions of the database lie above its log positions ([`crate::head_access::observed_line`]), also where only
    /// its birth root says so.
    pub(super) async fn line_at(
        &self, log: &DatabaseLog, observed: &HeadObservation,
    ) -> Result<Option<rtdb_frame_evidence::frame_header::FrameCoordinates>> {
        let buffers = self.databases.opener().buffers();
        crate::head_access::observed_line(log, observed, Some(buffers.object_store().as_ref())).await
    }

    /// What survives `db`: its newest checkpoint, else its birth basis (Logkeeper's ruling 5).
    async fn durable(&self, db: Db) -> Result<Option<RootImage>> {
        let buffers = self.databases.opener().buffers();
        rtdb_fold_persisted::durable_roots::durable_point(buffers.object_store().as_ref(), db.0).await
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

    /// Evidence that `observed` is the head of this node's held seat tenure at `writer_epoch` (accepting any segment owned
    /// by `serving`'s in-place rolls, never another node, another pool, a predecessor writer's tail, or a new tenure
    /// on this same node — even without scoped head registers).
    pub(crate) fn names_tenure(&self, observed: &HeadObservation, serving: &Seat, writer_epoch: u64) -> Option<Named> {
        if !decide::place(&observed.head, self.me, &self.pool).is_ok_and(|place| place == Place::Here) {
            return None;
        }
        serving.writer().owns_observed_head(observed, writer_epoch)
    }

    /// Evidence that the writer of `serving`, held at `writer_epoch`, may answer for the head `observed`: it still occupies
    /// its seat, the head names its tenure, and nobody quarantined that head.
    pub(crate) async fn serves(
        &self, db: Db, observed: &HeadObservation, serving: &Seat, writer_epoch: u64,
    ) -> Result<Option<Serving>> {
        let found = Serving::read(occupancy(serving).epoch(), self.names_tenure(observed, serving, writer_epoch));
        let quarantined = if found.is_some() {
            crate::head_evidence::live_standing(&self.log(db), &observed.head).await?.is_quarantined()
        } else {
            false
        };
        if !seats_step::serves_admitted(found.is_some(), quarantined) {
            return Ok(None);
        }
        Ok(found)
    }

    /// What `observed` records now, as a controlled act on `db` compares it with what it was decided on.
    async fn standing_now(&self, db: Db, observed: &HeadObservation) -> Result<Decision> {
        standing_decision(observed.writer_epoch.0, &crate::head_evidence::live_standing(&self.log(db), &observed.head).await?)
    }

    /// Whether `db`'s head is `Open` and quarantined. A head that already left its segment is the roll's to find lost.
    async fn quarantined_hot(&self, db: Db) -> Result<bool> {
        let Some(observed) = self.observe(db).await? else { return Ok(false) };
        let is_hot = matches!(&observed.head.value, Head::Open { .. });
        let is_quarantined = if is_hot {
            crate::head_evidence::live_standing(&self.log(db), &observed.head).await?.is_quarantined()
        } else {
            false
        };
        Ok(seats_step::quarantined_hot_head(is_hot, is_quarantined))
    }

    /// Evidence that `observed` names `serving`'s exact active segment and tenure at `writer_epoch`.
    pub(crate) fn names_active(&self, observed: &HeadObservation, serving: &Seat, writer_epoch: u64) -> Option<Named> {
        if !decide::place(&observed.head, self.me, &self.pool).is_ok_and(|place| place == Place::Here) {
            return None;
        }
        serving.writer().matches_observed_head(observed, writer_epoch)
    }

    /// The permit to seal over the `Open` head of `db` at `version` that names `writer`, if one exact read of that writer's own
    /// advertisement proves it gone. A live, unreadable or unverifiable writer is not gone.
    pub(super) async fn writer_gone(
        &self, db: Db, version: u64, writer: KeyDigest, wall: &dyn bijection_effects::WallClock,
    ) -> Result<Option<Permit>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        let Some(subject) = HotWriter::bound(&self.log(db), &observed.head) else { return Ok(None) };
        let deadline = DispatchBudget::standard(self.own.monotonic());
        let NamedWriter::Absent(absence) =
            Membership::exact_writer_standing(&self.records, &self.cell, self.pool(), subject, wall, &deadline).await
        else {
            return Ok(None);
        };
        if !absence.names(version, writer) { return Ok(None); }
        absence.trace_nomination();
        Ok(Some(Permit::from(&absence)))
    }

    /// The look before a seal over `head` that opens nobody.
    async fn look_unopened(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Way> {
        let buffers = self.databases.opener().buffers();
        Way::unopened(log, buffers.object_store().as_ref(), head).await
    }

    /// Installs an empty segment over the `Open` head of `db` at `version`, which no writer can open, and answers its epoch.
    /// The capability is dropped, so nothing is ever committed under that epoch. The seal compares the head judged here.
    pub(super) async fn seal_unopened(&self, db: Db, version: u64, permit: Permit, standing: &Standing) -> Result<u64> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let log = self.log(db);
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        let found = crate::head_evidence::live_standing(&log, &observed.head).await?;
        found.require_unquarantined(db)?;
        found.require_not_resuming()?;
        if observed.head.version.0 != version || found != *standing {
            return Err(head_moved(db, "the head its Drop was judged at changed"));
        }
        let over = self.seal_over(db, &observed.head, permit)?;
        let way = self.look_unopened(&log, &observed.head).await?;
        let sealed = self.seal_hot(db, over, &observed.head, &way, None).await?.map_err(|refusal| seat_refused(db, refusal))?;
        Ok(sealed.into_head().version.0)
    }

    /// Releases any writer this node still holds for `db` once the head left its tenure or was quarantined, under the
    /// caller's turn. Another node can quarantine a head this writer serves: an incident of the writer it replaced.
    /// Read errors propagate (I05-07, I05-08).
    pub async fn hygiene(&self, db: Db) -> Result<()> {
        let Some(held) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else { return Ok(()) };
        if seats_step::hygiene_releases_seat(occupancy(&held.seat).releases(held.writer_epoch()), true, true, false) {
            self.release(db).await;
            return Ok(());
        }
        let observed = self.observe(db).await?;
        let (head_observed, names_tenure, is_quarantined) = match observed {
            Some(observed) => {
                let named = self.names_tenure(&observed, &held.seat, held.writer_epoch()).is_some();
                let quarantined = if named {
                    crate::head_evidence::live_standing(&self.log(db), &observed.head).await?.is_quarantined()
                } else {
                    false
                };
                (true, named, quarantined)
            }
            None => (false, false, false),
        };
        if seats_step::hygiene_releases_seat(false, head_observed, names_tenure, is_quarantined) {
            self.release(db).await;
        }
        Ok(())
    }
}

/// The basis of an act decided over `standing` at writer epoch `epoch`. The digest is of the one encoding a head carries.
fn standing_decision(epoch: u64, standing: &Standing) -> Result<Decision> {
    Ok(Decision { epoch, basis: Basis::Standing(rtdb_log::root_digest(&standing.encode()?)) })
}

/// The lowest writer epoch a seat over `standing` may land at: one past every retired epoch.
pub fn standing_floor(standing: &Standing) -> u64 {
    match standing {
        Standing::Live { service, .. } => seats_step::standing_floor_epoch(false, service.retired_through()),
        Standing::Ended(_) => seats_step::standing_floor_epoch(true, 0),
    }
}

/// The declared loss that a database was born from, with the basis of its birth root, while it is `parked` on that root.
fn continued_loss(parked: Option<&RootImage>) -> Result<Option<rtdb_log::seat::Continued<'_>>> {
    use rtdb_fold_persisted::durable_roots::ForkCut;
    use seats_w41_step::Birth;

    let Some(image) = parked else { return Ok(None) };
    let birth = match image.decode()? {
        ColdRoot::Empty { lost, .. } => Birth::Empty(lost),
        ColdRoot::Fork(fork) => match fork.cut {
            ForkCut::DeclaredLoss { lost, .. } => Birth::LossFork(lost),
            ForkCut::Head | ForkCut::Exact { .. } => Birth::Fork,
        },
        ColdRoot::Imported(imported) => Birth::Imported(imported.lost),
        ColdRoot::Root(_) => Birth::Grown,
    };
    Ok(seats_w41_step::predecessor(birth).map(|lost| rtdb_log::seat::Continued { lost: DatabaseId::from(lost), basis: &image.basis }))
}

/// The writer's seal at the end its park of `segment` recovered, from the `Sealed` head's committed checkpoint, with the
/// segment's genesis, which the park then drops. `None` when the checkpoint's evidence is the keepers' fence
/// certificate, or the segment held no batch: an earlier park's seal of the same end stays kept.
pub(crate) fn sealed_at_park(segment: &SegmentRef, parked: &Head) -> Option<WriterSeal> {
    match &parked.checkpoint()?.evidence {
        CheckpointEvidence::Committed { genesis, batch_seal }
            if seats_step::sealed_at_park_admitted(true, genesis.id() == segment.id, batch_seal.previous_last.0, batch_seal.last.0) =>
        {
            Some(WriterSeal { genesis: segment.genesis.clone(), seal: Some(*batch_seal) })
        }
        CheckpointEvidence::Committed { .. } | CheckpointEvidence::Sealed { .. } => None,
    }
}

/// Keeps the fence-backed checkpoint before a park drops its segment or a terminal decision replaces the parked head.
pub(crate) async fn keep_parked_fence(
    registers: &DueStore, cell: &Cell, log: &DatabaseLog, head: &Versioned<Head>, writer_epoch: u64,
) -> Result<()> {
    let Head::Sealed { cut: logkeeper_proto::SealedCut { through, .. }, .. } = &head.value else { return Ok(()) };
    let Some(checkpoint) = head.value.checkpoint() else { return Ok(()) };
    let (is_sealed, genesis_base) = match &checkpoint.evidence {
        CheckpointEvidence::Sealed { genesis, .. } => (true, genesis.base.0),
        CheckpointEvidence::Committed { .. } => (false, 0),
    };
    if !seats_step::keep_parked_fence_applicable(true, true, through.0, is_sealed, genesis_base) {
        return Ok(());
    }
    log.check_head(&head.value).map_err(rtdb_log::basis_refused)?;
    let evidence = FenceBacked { writer_epoch, checkpoint: checkpoint.bytes() };
    keep_parked_seal(registers, cell, Db(log.database()), &ParkedSeal::FenceBacked(evidence)).await
}

pub(crate) async fn keep_parked_seal(registers: &DueStore, cell: &Cell, db: Db, kept: &ParkedSeal) -> Result<()> {
    match registers.control_records().keep_parked_seal(cell, db, kept).await? {
        CasOutcome::Applied(_) => Ok(()),
        CasOutcome::Conflict => Err(Anomaly::from_code(rtdb_cell_registers::errors::PARKED_SEAL_MOVED, format!("{db}'s parked seal moved; park again"))),
    }
}

mod fork;
pub(crate) use birth::arm_late_birth;
pub(super) use fork::fork_time;
mod quarantine;
mod terminal;
pub(super) use terminal::{can_pass, counters_pending, counters_unread};

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_proto::DurablePoint;
    use rtdb_cell_registers::standing::{Quarantine, TerminalDecision};

    fn granted(standing: &Standing, kind: SeatKind) -> Result<SeatGrant> {
        seat_grant(standing, kind, &Pool::new("pool"), &Cell::new("cell"))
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
        let db = rtdb_log::memory::named("cell", "pool").db(uuid::Uuid::from_u128(1));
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
        assert_eq!(granted(&quarantined, SeatKind::Serving).unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
        assert_eq!(granted(&quarantined, SeatKind::Erasure).unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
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
                    pool: Pool::new("pool"), fence: cut, cut, successor_epoch: 8, verified_through: 0,
                    fence_sealed: None, sealed: None, due: DueSet::empty(),
                }),
            },
            quarantine: None,
            retired_move: None, unbound: false,
        };
        assert_eq!(granted(&standing, SeatKind::Serving).unwrap(), SeatGrant::Serving { retired_through: 4 });
        assert_eq!(standing_floor(&standing), 5);
    }

    #[test]
    fn a_definite_seat_refusal_is_a_moved_head_or_a_live_writer() {
        let db = Db(uuid::Uuid::from_u128(9));
        let parked = Versioned {
            owner: logkeeper_testkit::test_group("pool"),
            version: HeadVersion(3),
            value: Head::Sealed {
                cut: logkeeper_proto::SealedCut { through: Lsn(2), chain: [0; 32], opaque_root_digest: [1; 32] },
                proof: DurablePoint::Empty,
            },
            annex: Bytes::new(),
        };
        assert_eq!(seat_refused(db, Cause::HeadMoved { current: Box::new(parked.clone()) }).code.name, HEAD_MOVED);
        assert_eq!(seat_refused(db, Cause::Ended { current: Box::new(parked) }).code.name, HEAD_MOVED);
        assert_eq!(seat_refused(db, Cause::NotWriter).code.name, NOT_HELD);
        assert_eq!(seat_refused(db, Cause::Fenced).code.name, NOT_HELD);
        let silent = seat_refused(db, Cause::NotSilent { remaining_ms: 900 });
        assert_eq!(silent.code, rtdb_cell_registers::errors::WRITER_NOT_SILENT, "NotSilent keeps its wait, never NotHere");
        assert!(!silent.is_not_here());
        assert_eq!(silent.retry_after(), Some(logkeeper_proto::fence_retry_after(900)));
    }
}

#[cfg(feature = "test-support")]
mod physical;
