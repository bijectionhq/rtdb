//! The writer-bound half of the node's [`HeadAuthority`](super::acts::HeadAuthority) (Pass C §3.2, §3.4,
//! T11a, Amendment 8).
//!
//! [`Seats`] owns every act on a database's head that needs this node's writer: sealing `Hot{me}` and opening
//! the writer under the [`SeatGrant`] built from the sealed [`Standing`], parking a held `Hot` head, the writer's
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
use logkeeper_contract::{
    CheckpointEvidence, DurablePoint, Head, HeadVersion, KeyDigest, Lsn, Next, Predecessor, Refusal, RootBasis,
    SegmentRef, Sealed, Versioned, WriteError, Writer as LogWriter,
};
use rtdb_standing::errors::STANDING_STATE;
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::durable_roots::{ColdImage as RootImage, ColdRoot, recovery::{ResealRefused, Won}};
use rtdb_history::fork_filter::ForkFilter;
use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_log::fence_backed::FenceBacked;
use rtdb_log::scoped_head::HeadObservation;
use rtdb_log::writer_seal::WriterSeal;
use rtdb_log::{DatabaseLog, PoolLog, log_address, log_error, write_error};
use rtdb_value::coord::{TerminalCut, Version, WriterEpoch};
use rtdb_store::fork_upload::staging::{WritingForkStaging, staging_pending};
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_store::register::CasOutcome;
use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, HEAD_MOVED, NOT_HELD, Result};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::{Roll, SeatGrant, runtime::ReadPipeline};
use sha2::{Digest, Sha256};

use rtdb_format::census::CensusRegister;

mod fence_recovery;
use super::acts::{SealOutcome, VerifiedDiscardBirth, WriterSeat};
use super::move_fence::{MoveFence, MoveStep};
use super::restore_points::{ReadableFloor, RestorableRange, RestorePoints};
use crate::seat::Seat;
use crate::databases::WriterDatabases;
use crate::decide::{self, AfterUnknown, Continued, Loss, Place, Reseal};
use crate::due::{Disposition, DueReporter, DueSet, EndDisposition, ReportPosition};
use crate::due_queue::{DueKind, DueMarker};
use crate::fresh::FreshProbes;
use crate::records::{
    ControlRecords, ForkDiscardTarget, MoveAuthority, MoveGuard, MovePhase, ParkedSeal, RestoreReceipt, RestoredCut, ScopeRef, ServingScope,
};
use crate::registers::Registers;
use crate::residency::{Opened, Residency, Seated, TenancyState};
use rtdb_standing::{Service, Standing, SuspensionCut, SuspensionId};

/// How many times a seal whose outcome is unknown is sent again from a head that did not move.
const SEAL_ATTEMPTS: usize = 3;

/// How long a fork's staging attempt may take before its due item collects what it left.
const STAGING_BOUND: Duration = Duration::from_secs(300);

struct MoveMembership {
    read: Arc<dyn ReadPipeline>,
    inherited_version: Option<Version>,
}

enum ParkPurpose {
    Idle,
    Erase { writer_epoch: u64, standing: Standing },
    Suspend { identity: SuspensionId, standing: Standing },
    Move { destination: Pool, authority: MoveAuthority, writer_epoch: u64, standing: Standing },
}

/// What a seat is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeatKind {
    /// An ordinary serving seat.
    Serving,
    /// A transient erase-only seat, for one ordered erase while suspended (Amendment 8).
    Erasure,
}

/// The kind of seat a seal under `standing` opens: a suspended database admits only a transient erase-only seat.
pub fn seat_kind(standing: &Standing) -> SeatKind {
    if standing.is_suspended() { SeatKind::Erasure } else { SeatKind::Serving }
}

/// The grant a seat of `kind` opens its writer under, from the `Standing` the seat commits (Pass C §3.4).
///
/// An ended or quarantined database has no writer. A suspended one holds no idle seat: it admits only a
/// transient erase-only seat. A database suspending or resuming retires every epoch through its
/// `retired_through`.
pub fn seat_grant(standing: &Standing, kind: SeatKind) -> Result<SeatGrant> {
    let Standing::Live { service, quarantine } = standing else {
        return Err(Anomaly::from_code(crate::errors::SEAT_REFUSED, "An ended database has no writer"));
    };
    if quarantine.is_some() {
        return Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, "A quarantined database has no writer until its quarantine is cleared"));
    }
    let retired_through = service.retired_through();
    match (service, kind) {
        (Service::Serving { .. } | Service::Resuming { .. }, SeatKind::Serving) => Ok(SeatGrant::Serving { retired_through }),
        (Service::Suspended { .. }, SeatKind::Serving) => Err(Anomaly::from_code(rtdb_writer::errors::SUSPENDED, "A suspended database holds no idle seat; only a transient erase-only seat is admitted")),
        (Service::Suspending { identity, cut, .. } | Service::Suspended { identity, fence: cut, .. }, _) => {
            Ok(SeatGrant::ErasureOnly { retired_through, scope: Some(suspension_scope(identity)), fence: Some(suspension_fence(cut)) })
        }
        (Service::Serving { .. } | Service::Resuming { .. }, SeatKind::Erasure) => {
            Ok(SeatGrant::ErasureOnly { retired_through, scope: None, fence: None })
        }
    }
}

/// The scope a suspension names: the database and the writer epoch it suspended, which `rtdb/suspended` carries.
fn suspension_scope(identity: &rtdb_standing::SuspensionId) -> crate::records::ScopeRef {
    crate::records::ScopeRef { database_id: Db(identity.database_id), writer_epoch: identity.writer_epoch }
}

/// The fence a suspension parked at, which `rtdb/suspended` carries.
fn suspension_fence(cut: &rtdb_standing::SuspensionCut) -> TerminalCut {
    TerminalCut { position: cut.head_position, time_micros: cut.time_micros }
}

/// The refusal every use of an erase-only seat but an erase answers: `rtdb/suspended` with the suspension's scope and
/// fence, never `NotHere`, so a caller retries for erasure. `None` for a serving seat, or an erase-only seat that names
/// no suspension.
pub fn erase_only_refusal(grant: SeatGrant, db: &logkeeper_contract::DbRef) -> Option<Anomaly> {
    let SeatGrant::ErasureOnly { retired_through, scope: Some(scope), fence } = grant else { return None };
    crate::records::WriterAdmission::Suspended { scope, fence, retired_through }.require_unsuspended(db).err()
}

/// What a writer's roll did (SPEC r4 §3.3; storage's `SeatStatus::needs_reseal`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rolled {
    /// Nothing was due, or nothing is held here.
    Kept,
    /// The writer rolled in place, keeping its seat and every append in flight.
    InPlace,
    /// The writer was torn down and a fresh writer seated above its fenced segment.
    Reseated,
    /// The writer is gone and no writer is held: the head stays `Hot{me}` for the next wake to seal onward.
    Released,
}

fn head_moved(db: Db, detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved: {detail}"))
}

fn not_held(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db}: this node does not write it"))
}

fn ended(db: Db) -> Anomaly {
    Anomaly::from_code(STANDING_STATE, format!("{db} has ended"))
}

/// The anomaly a definite refusal of a `Hot` seal answers. A moved or ended head is read again by the act; a
/// writer the keepers still hear (S1) is not held here.
pub fn seat_refused(db: Db, refusal: Refusal) -> Anomaly {
    match refusal {
        Refusal::HeadMoved { current } => head_moved(db, format!("found version {}", current.version.0)),
        Refusal::Ended { .. } => head_moved(db, "it ended"),
        Refusal::NotWriter | Refusal::NotSilent { .. } | Refusal::Fenced => not_held(db),
        refusal => log_error(refusal),
    }
}

/// The end of the serving region of a writer seated here (Pass C §3.2): the node stops answering for the database
/// (its view closes and its serving bookkeeping goes) before the writer shuts down. The agent's residency answers it.
#[async_trait::async_trait]
pub trait ServingEnds: Send + Sync {
    async fn end(&self, db: Db);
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
    /// This node's writer key digest: what a `Hot` head names it by.
    pub me: KeyDigest,
    pub own: PoolLog,
    pub databases: Arc<dyn WriterDatabases>,
    pub registers: Registers,
    pub residency: Arc<Residency>,
    pub ends: Arc<dyn ServingEnds>,
}

/// Passive writer-bound authority of one pool node (Pass C §3.2: the acting node owns head authority).
pub struct Seats {
    cell: Cell,
    pool: Pool,
    node: NodeId,
    me: KeyDigest,
    own: PoolLog,
    databases: Arc<dyn WriterDatabases>,
    registers: Registers,
    records: ControlRecords,
    residency: Arc<Residency>,
    ends: Arc<dyn ServingEnds>,
    fresh: FreshProbes,
}

impl Seats {
    pub fn new(parts: SeatsParts) -> Self {
        let SeatsParts { cell, pool, node, me, own, databases, registers, residency, ends } = parts;
        let fresh = FreshProbes::new(own.clone());
        let records = registers.control_records();
        Self { cell, pool, node, me, own, databases, registers, records, residency, ends, fresh }
    }

    pub fn me(&self) -> KeyDigest { self.me }
    pub fn cell(&self) -> &Cell { &self.cell }
    pub fn pool(&self) -> &Pool { &self.pool }
    pub fn pool_log(&self) -> &PoolLog { &self.own }
    pub fn registers(&self) -> &Registers { &self.registers }
    pub(crate) fn opener(&self) -> &rtdb_writer::DatabaseOpener { self.databases.opener() }

    pub(super) async fn report_due(&self, db: Db, position: ReportPosition, set: &DueSet) -> Result<()> {
        crate::due_runner::CellDueReporter::new(self.registers.clone(), self.pool.clone(), self.node.as_str())
            .report(db.0, position, set).await
    }

    fn log(&self, db: Db) -> DatabaseLog { self.own.database(db.0) }

    /// `db`'s checked head and writer epoch, or `None` before its birth.
    pub async fn observe(&self, db: Db) -> Result<Option<HeadObservation>> {
        let log = self.log(db);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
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
        let place = if observed.head.pool == log.db.pool {
            decide::place(&observed.head, self.me, &self.pool)
        } else {
            let departure = crate::head_evidence::checked_departure(&self.records, &self.cell, &self.pool, db, &observed.head).await?;
            Place::Ended { moved: match departure {
                crate::records::Departure::Moved(route) => Some(route.pool),
                crate::records::Departure::Gone => None,
            } }
        };
        Ok(Some((observed.head.version.0, place)))
    }

    /// The writer this node holds for `db`, if it is seated here.
    pub fn held(&self, db: Db) -> Option<Arc<Seat>> {
        self.residency.get(db).and_then(|tenancy| tenancy.held()).map(|seated| seated.seat)
    }

    /// Ends this node's writing of `db`: the tenancy is `Released`, the serving region ends (the node stops
    /// answering for it), then the writer shuts down. Called after any seal that moved the head away, and after a
    /// failed one (the head stays `Hot{me}` and the next wake seals it onward).
    pub async fn release(&self, db: Db) {
        let Some(tenancy) = self.residency.get(db) else { return };
        let prior = tenancy.swap_state(TenancyState::Released);
        self.residency.prune_if_released(db);
        if let TenancyState::Held(Seated { seat, .. }) = prior {
            self.ends.end(db).await;
            if let Err(error) = seat.shutdown().await {
                tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name, "The writer did not shut down cleanly");
            }
        }
    }

    // ---------------------------------------------------------------------------------------------
    // Seat

    /// Seals `db`'s head at `expected_version` to `Hot{me}` and opens its writer under the grant `next_standing`
    /// admits ([`seat_kind`], [`seat_grant`]), then commits `next_standing` in the annex of the head it sealed. A
    /// writer already held here answers the committed head: a wake keeps it. The seat refuses an epoch below
    /// `writer_epoch`, the successor of every retired epoch: such a writer would serve nothing.
    pub async fn seat(&self, db: Db, expected_version: u64, writer_epoch: u64, next_standing: &Standing) -> Result<SealOutcome> {
        let kind = seat_kind(next_standing);
        let grant = seat_grant(next_standing, kind)?;
        if let Some(held) = self.residency.get(db).and_then(|tenancy| tenancy.held()) {
            if !held.seat.writer().status().handed_off {
                let committed = self.committed(db).await?;
                if matches!(next_standing, Standing::Live { service: Service::Resuming { .. }, .. })
                    && (held.kind != kind || held.grant != grant
                        || matches!(&committed, SealOutcome::Sealed { version, writer_epoch: actual, .. }
                            if *version != expected_version || *actual < writer_epoch))
                {
                    return Err(log_error(Refusal::Busy));
                }
                return Ok(committed);
            }
            // Storage withdrew it on its own (an adapter handoff whose successor never sealed): seal onward.
            self.release(db).await;
        }
        let current = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        self.log(db).require_not_moving(&current.head).await.map_err(log_error)?;
        let current_standing = Standing::read_live(&self.log(db), &current.head).await?;
        let is_resume = matches!(next_standing, Standing::Live { service: Service::Resuming { .. }, .. });
        if is_resume {
            if current_standing != *next_standing { return Err(head_moved(db, "the selected Resume changed")); }
        } else {
            current_standing.require_not_resuming()?;
        }
        if current.head.version.0 != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", current.head.version.0)));
        }
        if let Place::Ended { .. } = decide::place(&current.head, self.me, &self.pool) {
            return Err(ended(db));
        }
        let log = self.log(db);
        // The log checks a `Cold` head's checkpoint against the root bytes it names before it seals `Hot` over
        // it, and the parking node, which alone cached them, may be gone.
        if let Head::Cold(..) = &current.head.value {
            self.databases.opener().parent_roots().remember(log.db.clone(), &current.head.value, self.own.verifier.as_ref());
        }
        let loss_predecessor = match &current.head.value {
            Head::Cold(image) => loss_predecessor(image)?,
            _ => None,
        };
        let sealed = if is_resume {
            use rtdb_log::database_scope::ResumeSeat;
            match log.resume_seat_at(&current).await.map_err(write_error)? {
                ResumeSeat::Installed { head, writer } => Sealed::Hot { head, writer },
                ResumeSeat::Replayed(head) if head.version.0 == writer_epoch => {
                    return Ok(SealOutcome::Sealed {
                        version: head.version.0, lsn: head.value.recorded().0, writer_epoch,
                    });
                }
                ResumeSeat::Replayed(_) => return Err(head_moved(db, "the recorded Resume epoch differs from its selection")),
            }
        } else {
            match self.seal_hot(db, current.head.version, loss_predecessor).await? {
                Ok(sealed) => sealed,
                Err(refusal) => return Err(seat_refused(db, refusal)),
            }
        };
        let Sealed::Hot { head: won, writer } = sealed else {
            return Err(Anomaly::from_code(crate::errors::SEAT, "A seat installed a head that is not Hot"));
        };
        let seat_version = won.version.0;
        if is_resume && seat_version != writer_epoch { return Err(head_moved(db, "the sealed Resume epoch differs from its selection")); }
        let (serving, opened) = self.open(db, log.clone(), won, writer, current.head.value, grant).await?;
        if let Some(report) = serving.writer().take_equivocation().await? {
            let _ = serving.shutdown().await;
            return Ok(SealOutcome::Equivocated(report));
        }
        let tenancy = self.residency.tenancy(db);
        tenancy.swap_state(TenancyState::Held(Seated { seat_version, grant, seat: Arc::clone(&serving), opened, kind }));
        let committed = match self.commit_seated_standing(db, next_standing).await {
            Ok(committed) => committed,
            Err(error) => {
                self.release(db).await;
                return Err(error);
            }
        };
        if let SealOutcome::Sealed { writer_epoch: seated, .. } = &committed
            && *seated < writer_epoch
        {
            self.release(db).await;
            return Err(Anomaly::from_code(crate::errors::SEAT_EPOCH, format!("{db}: the seat landed at writer epoch {seated}, below the retired floor's successor {writer_epoch}")));
        }
        Ok(committed)
    }

    /// The committed head of a database seated here, as a [`SealOutcome`].
    async fn committed(&self, db: Db) -> Result<SealOutcome> {
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        Ok(SealOutcome::Sealed {
            version: observed.head.version.0,
            lsn: observed.head.value.recorded().0,
            writer_epoch: observed.writer_epoch,
        })
    }

    /// Commits `next` in the annex of the `Hot` head this node just sealed, unless it already carries it: an
    /// annex-only CAS on a `Hot` head keeps the writer epoch (Pass C §3.1, pass L).
    async fn commit_seated_standing(&self, db: Db, next: &Standing) -> Result<SealOutcome> {
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if Standing::read_live(&self.log(db), &observed.head).await? == *next {
            return Ok(SealOutcome::Sealed {
                version: observed.head.version.0,
                lsn: observed.head.value.recorded().0,
                writer_epoch: observed.writer_epoch,
            });
        }
        let log = self.log(db);
        let head = log.compare_control_annex(observed.head.clone(), next.encode()?).await.map_err(write_error)?;
        Ok(SealOutcome::Sealed { version: head.version.0, lsn: head.value.recorded().0, writer_epoch: observed.writer_epoch })
    }

    /// The `Hot` seal of `db` from `expected`. A seal Logkeeper could not settle is never answered as a refusal
    /// (API-v1 §5.3): the head is read again; a head still at `expected` is sealed again, any other move answers
    /// `HeadMoved`, and the next wake seals onward from the observed version, fencing a segment this seal may
    /// have installed with no capability returned.
    async fn seal_hot(
        &self, db: Db, expected: HeadVersion, loss_predecessor: Option<DatabaseId>,
    ) -> Result<std::result::Result<Sealed, Refusal>> {
        let log = self.log(db);
        let next = Next::Hot { checkpoint: None, last_allowed: None };
        for _ in 0..SEAL_ATTEMPTS {
            match rtdb_log::seat::Seat::seal_hot(&log, expected, loss_predecessor).await? {
                Ok(sealed) => return Ok(Ok(sealed)),
                Err(WriteError::Definite(refusal)) => return Ok(Err(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let observed = log.observe_head().await.map_err(log_error)?;
                    rtdb_log::checked_head(&log, &observed.head.value)?;
                    let attempted = if observed.last_seal <= expected { observed.head.version } else { expected };
                    match decide::after_unknown_seal(&next, attempted, &observed.head) {
                        AfterUnknown::Retry => {
                            tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause,
                                "A hot seal's outcome was unknown and the head did not move; sealing again");
                        }
                        AfterUnknown::Landed => return Ok(Ok(Sealed::Settled(observed.head))),
                        AfterUnknown::Moved => return Ok(Err(Refusal::HeadMoved { current: Box::new(observed.head) })),
                    }
                }
            }
        }
        Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN,
            format!("{db}: the log could not settle a seal's outcome; retry")))
    }

    /// Opens a writer on the `Hot` head `won` this node's seal installed. A wake opens from the `Cold` head it
    /// sealed, with no tail; a failover or planned move opens from the newest root object, with the fenced
    /// segments above it. `writer` is the only capability that appends to the segment `won` names; any refusal
    /// here drops it, which zeroizes its keys.
    async fn open(
        &self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, previous: Head, grant: SeatGrant,
    ) -> Result<(Arc<Seat>, Opened)> {
        let Some(segment) = won.value.segment() else {
            return Err(Anomaly::from_code(crate::errors::OPEN, "A writer opens only on a Hot head"));
        };
        if segment.id != writer.segment().id {
            return Err(Anomaly::from_code(crate::errors::OPEN, "The seal's writer does not write the segment its head names"));
        }
        rtdb_log::checked_head(&log, &previous)?;
        // The woken segment continues the parked end and chain.
        if let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, .. }) = &previous
            && !match &segment.genesis.predecessor {
                Predecessor::Empty => through.0 == 0,
                Predecessor::Checkpoint(checkpoint) => checkpoint.through == *through && checkpoint.chain == *chain,
                Predecessor::Root { through: from, chain: continued, .. } => from == through && continued == chain,
                Predecessor::Segment { .. } => false,
            }
        {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The woken segment does not continue the parked head's end and chain"));
        }
        let won = match previous {
            cold @ Head::Cold(..) => Won {
                log, writer, version: won.version,
                root: RootImage::of_cold_head(&cold).ok_or_else(|| Anomaly::from_code(crate::errors::OPEN, "A Cold head names no root"))?,
                tail: Vec::new(),
            },
            Head::Hot { .. } => {
                let buffers = self.databases.opener().buffers();
                Won::failover(log, writer, buffers.object_store().as_ref(), won).await?
            }
            Head::End { .. } => return Err(Anomaly::from_code(crate::errors::OPEN, "An ended head has no writer to open")),
        };
        self.open_won(db, won, grant).await
    }

    /// Opens a fresh writer of `db` on `won` under `grant`, answering what it opened on. A roll, a failover or a
    /// move leaves fenced segments below the new one (`won`'s tail): a pending flush cut of another writer's carries
    /// its committed seal, so the new writer covers and drops them as it would its own.
    async fn open_won(&self, db: Db, won: Won, grant: SeatGrant) -> Result<(Arc<Seat>, Opened)> {
        let opened = Opened {
            segment: won.segment().id.0,
            feed_key: won.segment().genesis.feed_key.as_bytes().to_vec(),
            rolled: !won.tail.is_empty(),
        };
        let database = self.databases.writer_database(DatabaseId::from(db.0)).await?;
        database.read_fresh(self.fresh.of(db)).await?;
        database.open_writer_with_grant(won, grant).await?;
        let seat = Arc::new(Seat::new(database));
        Ok((seat, opened))
    }

    // ---------------------------------------------------------------------------------------------
    // Roll

    /// The writer's roll, checked on every writer tick and after an append error. A writer whose segment is
    /// unfenced, due by its lifetime or record count or degraded by a lost member rolls in place. A fenced roll
    /// never rolls in place: the writer is withdrawn once every append in flight returned, its capability
    /// reseals the segment onto fresh members (`Withdrawn::reseal`), and a fresh writer opens on the `Won` it
    /// returns under the same grant. A lost roll releases the writer and never tries again in place. `reopening` is
    /// called once the roll will tear the writer down, and what it returns is held until the fresh writer is seated.
    pub async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        let Some(tenancy) = self.residency.get(db) else { return Ok(Rolled::Kept) };
        let Some(Seated { grant, seat: serving, kind, .. }) = tenancy.held() else { return Ok(Rolled::Kept) };
        let status = serving.writer().status();
        match decide::reseal(status.needs_reseal, status.handed_off) {
            Reseal::Keep => return Ok(Rolled::Kept),
            Reseal::Drop => {
                self.release(db).await;
                return Ok(Rolled::Released);
            }
            Reseal::Reseal => {}
        }
        match serving.writer().roll().await? {
            Roll::InPlace(_) => return Ok(Rolled::InPlace),
            Roll::NotDue => return Ok(Rolled::Kept),
            Roll::Lost => {
                self.release(db).await;
                return Ok(Rolled::Released);
            }
            Roll::Fenced => {}
        }
        let _reopen = reopening();
        let withdrawn = serving.writer().withdraw().await;
        self.release(db).await;
        // No capability to reseal with (an adapter handoff took it, or an earlier withdrawal): the head stays
        // `Hot{me}` with no writer here, which the next wake seals onward.
        let Some(withdrawn) = withdrawn? else { return Ok(Rolled::Released) };
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        let won = match withdrawn.reseal(store.as_ref()).await {
            Ok(won) => won,
            Err(ResealRefused { anomaly, withdrawn: Some(kept) }) => {
                tracing::warn!(target: "rtdb_multi::cell", %db, code = %anomaly.code.name,
                    "A self-seal was refused before any fence; the writer reopens on its segment");
                let head = kept.log.head().await.map_err(log_error)?;
                Won::failover(kept.log, kept.writer, store.as_ref(), head).await?
            }
            Err(ResealRefused { anomaly, withdrawn: None }) => return Err(anomaly),
        };
        let seat_version = won.version.0;
        let (serving, opened) = self.open_won(db, won, grant).await?;
        self.residency.tenancy(db).swap_state(TenancyState::Held(Seated { seat_version, grant, seat: serving, opened, kind }));
        Ok(Rolled::Reseated)
    }

    // ---------------------------------------------------------------------------------------------
    // Planned move, the old writer's half

    /// The old writer's half of a planned move: the node stops answering for `db`, its writer stops, drains, fences
    /// its own segment (a writer may fence it at any time, S1) and withdraws, and is released. The head stays
    /// `Hot{me}` over a fenced segment: a seal installs only the sealer's own key, so the successor seals it to itself
    /// (a takeover). A writer storage withdrew already (an append failed) is fenced through the head, if it still names
    /// this node. Answers whether this node held a writer to fence.
    pub async fn fence_for_move(&self, db: Db) -> Result<bool> {
        let Some(serving) = self.held(db) else { return Ok(false) };
        self.ends.end(db).await;
        let fenced = match serving.fence_for_move().await {
            Ok(_) => Ok(()),
            Err(error) => match self.observe(db).await? {
                Some(observed) if matches!(&observed.head.value, Head::Hot { writer, .. } if *writer == self.me) => {
                    let segment = observed.head.value.segment()
                        .ok_or_else(|| Anomaly::from_code(crate::errors::MOVE_SEGMENT, "A Hot head names no segment"))?;
                    // Fencing is idempotent: an unknown outcome is this move's refusal, and its retry fences again.
                    self.own.maintenance.fence(&segment).await.map(drop).map_err(|fenced| {
                        tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code.name, "fence_for_move failed; fenced through the head");
                        write_error(fenced)
                    })
                }
                // The head moved away already: nothing of this node's is left to fence.
                _ => Ok(()),
            },
        };
        self.release(db).await;
        fenced.map(|()| true)
    }

    // ---------------------------------------------------------------------------------------------
    // Park

    /// Park of the `Hot{me}` head this node holds (`Hot{me} → Cold{R′}`): the writer rolls first when it must
    /// (Logkeeper refuses an expired segment's appends before the tick rolls it), then storage stops, flushes,
    /// fences and cuts a root exact at the recovered end and seals it. Once the `Cold` head is confirmed the
    /// parker keeps the exact seal of its cut and drops the segment the `Hot` head named. The writer is released
    /// whatever the outcome; a failed park leaves the head `Hot{me}` for the next wake to seal onward.
    pub async fn park(&self, db: Db) -> Result<Versioned<Head>> {
        self.park_for(db, ParkPurpose::Idle).await
    }

    pub(super) async fn park_suspended(&self, db: Db, expected_version: u64, identity: SuspensionId) -> Result<Versioned<Head>> {
        let log = self.log(db);
        let before = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if before.head.version.0 != expected_version || before.writer_epoch != identity.writer_epoch
            || before.head.pool != log.db.pool || identity.database_id != db.0
        {
            return Err(head_moved(db, "the writer to suspend has changed"));
        }
        if log.scoped_heads.is_none() { return Err(log_error(Refusal::InvalidBasis)); }
        let standing = Standing::read_live(&log, &before.head).await?;
        standing.require_unquarantined(db)?;
        if !matches!(&standing, Standing::Live { service: Service::Serving { .. }, .. }) {
            return Err(Anomaly::from_code(STANDING_STATE, "The selected writer is not serving"));
        }
        self.park_for(db, ParkPurpose::Suspend { identity, standing }).await
    }

    async fn park_for(&self, db: Db, purpose: ParkPurpose) -> Result<Versioned<Head>> {
        if self.held(db).is_none() { return Err(not_held(db)) }
        if let Rolled::Released = self.roll(db, no_reopening()).await? { return Err(not_held(db)) }
        let serving = self.held(db).ok_or_else(|| not_held(db))?;
        let before = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        let purpose = if matches!(&purpose, ParkPurpose::Idle)
            && self.residency.get(db).and_then(|tenancy| tenancy.held()).is_some_and(|held| held.transient_erase())
        {
            let standing = Standing::read_live(&self.log(db), &before.head).await?;
            ParkPurpose::Erase { writer_epoch: before.writer_epoch, standing }
        } else {
            purpose
        };
        let authority = match &purpose {
            ParkPurpose::Idle => None,
            ParkPurpose::Suspend { identity, standing } => Some((identity.writer_epoch, standing)),
            ParkPurpose::Erase { writer_epoch, standing } | ParkPurpose::Move { writer_epoch, standing, .. } => {
                Some((*writer_epoch, standing))
            }
        };
        if let Some((epoch, allowed)) = authority
            && (before.writer_epoch != epoch || Standing::read_live(&self.log(db), &before.head).await? != *allowed)
        {
            return Err(head_moved(db, "the writer changed before the controlled Park"));
        }
        let segment = decide::parked_segment(&before.head.value, self.me);
        let parked = match serving.park_cold().await {
            Ok(parked) => parked,
            Err(error) => match decide::park_refused(&error.kind) {
                decide::ParkRefused::Again if matches!(&purpose, ParkPurpose::Idle) => {
                    // The segment expired under the park: roll onto a fresh segment of this node and park once more.
                    if !matches!(self.roll(db, no_reopening()).await?, Rolled::Reseated | Rolled::InPlace) {
                        return Err(error);
                    }
                    let serving = self.held(db).ok_or_else(|| not_held(db))?;
                    return self.seal_park(db, &serving, serving.park_cold().await?, segment, ParkPurpose::Idle).await;
                }
                decide::ParkRefused::Again | decide::ParkRefused::SealOnward | decide::ParkRefused::Fail => {
                    self.release(db).await;
                    return Err(error);
                }
            },
        };
        self.seal_park(db, &serving, parked, segment, purpose).await
    }

    async fn seal_park(
        &self, db: Db, serving: &Seat, parked: rtdb_writer::ColdParked, segment: Option<SegmentRef>,
        purpose: ParkPurpose,
    ) -> Result<Versioned<Head>> {
        // The cover can predate an admitted write. Report from the fenced root before making it Cold.
        let reported = async {
            if parked.owes_maintenance {
                let marker = DueMarker::of_db(self.pool.clone(), 0, DueKind::Maintenance, db);
                self.registers.timers().arm(&marker, self.node.as_str()).await?;
            }
            let current = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
            let successor = current.head.version.0.checked_add(1).ok_or_else(|| log_error(Refusal::Exhausted))?;
            self.report_due(db, ReportPosition::cover(successor), &parked.due).await?;
            let recorded = if parked.root.through.0 == 0 { Default::default() } else { parked.recorded_cut() };
            let cut = SuspensionCut {
                head_position: parked.root.through.0, head_version: successor,
                time_micros: recorded.time_micros, frame_digest: recorded.frame_digest,
            };
            let log = self.log(db);
            match purpose {
                ParkPurpose::Idle => Ok(None),
                ParkPurpose::Erase { writer_epoch, mut standing } => {
                    if current.writer_epoch != writer_epoch || Standing::read_live(&log, &current.head).await? != standing {
                        return Err(head_moved(db, "the transient erase-only writer changed before Park"));
                    }
                    standing.close_erase_seat(cut, writer_epoch)?;
                    Ok(Some(rtdb_writer::ParkControl::Suspension { expected: current.head.version, standing: standing.encode()? }))
                }
                ParkPurpose::Suspend { identity, standing } => {
                    if current.writer_epoch != identity.writer_epoch || !matches!(&current.head.value, Head::Hot { .. })
                        || Standing::read_live(&log, &current.head).await? != standing
                    {
                        return Err(head_moved(db, "the writer changed while preparing suspension"));
                    }
                    let standing = standing.suspend_at(identity, cut)?;
                    Ok(Some(rtdb_writer::ParkControl::Suspension { expected: current.head.version, standing: standing.encode()? }))
                }
                ParkPurpose::Move { destination, authority, writer_epoch, standing } => {
                    if current.writer_epoch != writer_epoch || !matches!(&current.head.value, Head::Hot { .. })
                        || Standing::read_live(&log, &current.head).await? != standing
                    {
                        return Err(head_moved(db, "the writer changed while preparing Move"));
                    }
                    MoveGuard {
                        records: &self.records, cell: &self.cell, database: db, from: &self.pool,
                        to: &destination, authority: &authority, phase: MovePhase::Adopt,
                    }.check().await?;
                    let fence = MoveFence {
                        database: db, source: self.pool.clone(), destination, authority,
                        predecessor: current.head.version.0, cut, standing, original_digest: None,
                    };
                    Ok(Some(rtdb_writer::ParkControl::Move {
                        expected: current.head.version, id: fence.id()?, envelope: fence.encode()?,
                    }))
                }
            }
        }.await;
        let standing = match reported {
            Ok(standing) => standing,
            Err(error) => {
                self.release(db).await;
                return Err(error);
            }
        };
        // What the park reads of its settled head is never the park's to fail on.
        let settled = serving.writer().settled_head().await.unwrap_or_else(|error| {
            tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code.name, "A park settled with no frame or seal read");
            None
        });
        let due = parked.due.clone();
        let sealed = serving.writer().seal_parked_under(parked, standing).await;
        self.release(db).await;
        let head = sealed?;
        let through = head.value.recorded().0;
        self.report_due(db, ReportPosition::sealed(head.version.0, rtdb_value::coord::Lsn(through)), &due).await?;
        if let Some(segment) = &segment {
            let kept = settled.as_ref().and_then(|(position, _, sealed)| {
                sealed.as_ref().filter(|seal| {
                    *position == through && seal.genesis.id() == segment.id && seal.seal.is_some_and(|batch| batch.last.0 == through)
                })
            });
            match kept.cloned().or_else(|| sealed_at_park(segment, &head.value)) {
                Some(exact) => self.keep_parked_exact(db, head.version.0, &exact).await?,
                None => keep_parked_fence(&self.registers, &self.cell, &self.log(db), &head, head.version.0).await?,
            }
            self.drop_parked_segment(segment, &head).await?;
        }
        Ok(head)
    }

    async fn keep_parked_exact(&self, db: Db, writer_epoch: u64, seal: &WriterSeal) -> Result<()> {
        let sealed = seal.bytes().ok_or_else(|| Anomaly::from_code(crate::errors::PARKED_SEAL, "A parked seal carries no seal"))?;
        keep_parked_seal(&self.registers, &self.cell, db, &ParkedSeal::Exact { writer_epoch, sealed }).await
    }

    /// The parker is the dropper of the segment a park leaves behind (IDEAL §0.1): once the `Cold` head is
    /// confirmed, Logkeeper's `drop_segment` deletes the segment under the park's own checkpoint as coverage. The
    /// drop fails closed and its refusal is the park's: the head stays `Cold`, and the next writer drops it.
    async fn drop_parked_segment(&self, segment: &SegmentRef, parked: &Versioned<Head>) -> Result<()> {
        let Head::Cold(..) = &parked.value else { return Ok(()) };
        let coverage = parked.value.checkpoint()
            .ok_or_else(|| Anomaly::from_code(crate::errors::PARK_UNCHECKED, "A park from a Hot head carries no checkpoint"))?;
        let log = self.own.database(log_address::database(segment.db()));
        let reader = self.databases.reader_database(DatabaseId::from(log.database())).await?;
        reader.drop_parked_history(&log, segment, coverage).await
    }

    // ---------------------------------------------------------------------------------------------
    // Restore

    pub(super) async fn restore_frontier(&self, db: Db, expected: HeadVersion) -> Result<(Version, WriterEpoch)> {
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        rtdb_log::head_annex::HeadAnnex::decode(&observed.head.annex).ok_or_else(|| log_error(Refusal::Corrupted))?;
        if observed.head.version != expected {
            return Err(head_moved(db, "the restore's recorded head changed"));
        }
        let cold = self.checked_restore_root(db, &observed.head.value).await?;
        let opener = self.databases.opener();
        let log = self.log(db);
        let reader = if matches!(&observed.head.value, Head::Hot { .. }) {
            // The awake register fixes the writer's opening boundary. Its
            // committed tail may have appended past that position without CAS.
            let buffers = opener.buffers();
            opener.reader_at_head(log, observed.head, buffers.object_store().as_ref(), None).await?
        } else {
            opener.recorded_reader_at_head(log, observed.head).await?
        };
        let head = reader.applied_head().await?;
        let version = match cold {
            Some(ColdRoot::Fork(_)) => head.meta.inherited_birth_version().ok_or_else(|| {
                Anomaly::from_code(rtdb_writer::errors::RESTORE_EVIDENCE, "The fork birth has no inherited version")
            })?,
            _ => head.applied_version(),
        };
        Ok((version, WriterEpoch(observed.writer_epoch)))
    }

    async fn checked_restore_root(&self, db: Db, head: &Head) -> Result<Option<ColdRoot>> {
        use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;

        let Some(image) = RootImage::of_cold_head(head) else { return Ok(None); };
        let cold = image.decode()?;
        if let ColdRoot::Root(root) = &cold {
            let buffers = self.databases.opener().buffers();
            let registered = RegisteredRetainedRoot::require(
                buffers.object_store().as_ref(), db.0, Lsn(root.root_publish.through.0), root.root_publish.root,
            ).await?;
            return Ok(Some(ColdRoot::Root(registered.bind(&image)?)));
        }
        Ok(Some(cold))
    }

    /// Restores `db`, parked at `version`, to `target_position`: storage rewinds the cold cut and seals the
    /// restored head (`Cold{R} → Cold{R′}`), recording the scope change under `retry_digest` (carrying `kept`
    /// when a pre-restore fork was preserved), so a retry finds the restore and its cut proof.
    pub async fn restore(
        &self,
        db: Db,
        version: u64,
        target_position: Version,
        retry_digest: [u8; 32],
        kept: Option<Db>,
        custody_edep: Option<u64>,
    ) -> Result<SealOutcome> {
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if observed.head.version.0 != version {
            return Err(head_moved(db, format!("expected version {version}, found {}", observed.head.version.0)));
        }
        if !matches!(observed.head.value, Head::Cold(..)) {
            return Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db} is not parked; its writer parks it first")));
        }
        let time_micros = self.cut_time(db, target_position).await?;
        let to = TerminalCut { position: target_position.0, time_micros };
        let successor_epoch = version.checked_add(1)
            .ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_EPOCH, "The restore head version is exhausted"))?;
        let scope_change = RestoreScopeChange {
            database: db.0.into_bytes(),
            retry_digest,
            predecessor_epoch: observed.writer_epoch,
            successor_epoch,
            pool: self.pool.to_string(),
            cell: self.cell.to_string(),
            cut_time_micros: None,
            proof: None,
            kept_database: kept.map(|k| k.0.into_bytes()),
        };
        let log = self.log(db);
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        let (head, restored) = reader.restore_cold_cut(&log, to, HeadVersion(version), scope_change, custody_edep).await?;
        if restored.is_some() {
            self.reconcile_restored_row_deadlines(db).await?;
            self.arm_restored_row_expiry(db).await?;
        }
        let after = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        Ok(SealOutcome::Sealed { version: head.version.0, lsn: head.value.recorded().0, writer_epoch: after.writer_epoch })
    }

    /// Reads the recorded restore receipt (including its cut proof and marker seal) for `retry_digest`, if
    /// storage already recorded that restore for `db`.
    pub async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        if let Some(recorded) = reader.recorded_stamped_head(self.log(db), retry_digest).await? {
            let scope = ServingScope {
                r#ref: ScopeRef { database_id: db, writer_epoch: recorded.serving_epoch },
                pool: self.pool.clone(),
                cell: self.cell.clone(),
            };
            return Ok(Some((None, RestoreReceipt {
                predecessor: scope.clone(), successor: scope, restored: None,
                marker_home_lsn: Some(rtdb_value::coord::Lsn(recorded.at)),
            })));
        }
        let Some(recorded) = reader.recorded_restore(retry_digest).await? else {
            return Ok(None);
        };
        let local = self.log(db);
        if local.head().await.is_ok_and(|head| head.pool == local.db.pool && !matches!(head.value, Head::End { .. })) {
            self.reconcile_restored_row_deadlines(db).await?;
            self.arm_restored_row_expiry(db).await?;
        }
        let restore = recorded.restore;
        let scope = restore
            .scope_change
            .ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_SCOPE, "The recorded restore has no scope transition"))?;
        let scope_db = Db(uuid::Uuid::from_bytes(scope.database));
        let at = |writer_epoch| ServingScope {
            r#ref: ScopeRef { database_id: scope_db, writer_epoch },
            pool: Pool::new(&scope.pool),
            cell: Cell::new(&scope.cell),
        };
        let proof = scope
            .proof
            .ok_or_else(|| Anomaly::from_code(crate::errors::RESTORE_SCOPE, "The recorded restore has no cut evidence"))?;
        let receipt = RestoreReceipt {
            predecessor: at(scope.predecessor_epoch),
            successor: at(scope.successor_epoch),
            restored: Some(RestoredCut {
                mark: crate::lifecycle::restore_points::RestoreMark {
                    cap: Version(restore.position),
                    at: Version(restore.at),
                    cap_time_micros: scope.cut_time_micros,
                },
                source_through: rtdb_value::coord::Lsn(restore.through),
                source_root: restore.root,
                proof,
                marker: recorded.marker,
                sealed_restore: recorded.sealed_restore,
            }),
            // A cold restore is one log's (SHARD-v2 R60 S7: the fields of a restore of shards stay absent).
            marker_home_lsn: None,
        };
        let kept = scope.kept_database.map(|bytes| Db(uuid::Uuid::from_bytes(bytes)));
        Ok(Some((kept, receipt)))
    }

    async fn reconcile_restored_row_deadlines(&self, db: Db) -> Result<()> {
        let log = self.log(db);
        let Ok(head) = log.head().await else { return Ok(()) };
        if let Ok(rtdb_log::deadline::RowDeadlineHead::Open(roots)) = log.read_row_deadline_head(&head).await {
            crate::due_runner::row_deadlines::reconcile_restored(
                &self.registers,
                &self.pool,
                db,
                roots,
                self.node.as_str(),
            )
            .await?;
        }
        Ok(())
    }

    async fn arm_restored_row_expiry(&self, db: Db) -> Result<()> {
        let due = self.derive(db, Disposition::Parked).await?;
        self.arm_row_expiry(db, &due).await
    }

    async fn arm_row_expiry(&self, db: Db, set: &DueSet) -> Result<()> {
        if let Some(expiry) = crate::due::due_commit(set).into_iter().find(|due| due.kind == DueKind::RowExpiry) {
            let marker = DueMarker::of_db(self.pool.clone(), expiry.at, DueKind::RowExpiry, db);
            self.registers.timers().arm(&marker, self.node.as_str()).await?;
        }
        Ok(())
    }

    /// Checks the occupied child's signed birth or registered birth image against the discard request.
    pub async fn verify_discard_birth(&self, child: Db, target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        let conflict = || {
            Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation")
        };
        let log = self.log(child);
        let expected_key = rtdb_log::feed_key::at_birth(&target.feed_key, child.0);
        let feed_key = logkeeper_contract::FeedKey::new(expected_key).ok_or_else(conflict)?;
        let observed = self.observe(child).await?.ok_or_else(conflict)?;
        let birth = if log.scoped_heads.is_some() {
            observed.fork_birth(&log.db).map_err(log_error)?
        } else {
            log.fork_birth_evidence(&observed.head.value).await?
        };
        let requested = Version(target.cut.position);
        if let Some(birth) = birth {
            let point = birth.branch(log.facts())?.ok_or_else(conflict)?;
            if !birth.witness.genesis.db.same_database(&log.db)
                || birth.witness.genesis.feed_key != feed_key
                || point.cut.basis.database.0 != target.parent.0.into_bytes()
                || point.cut.basis.version() != requested
                || point.time_micros() != target.cut.time_micros
                || point.filter.is_some() != target.filter.is_some()
            {
                return Err(conflict());
            }
            return Ok(VerifiedDiscardBirth::Sealed(birth.encode()?));
        }
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let registered = rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth::current(
            buffers.object_store().as_ref(), child.0,
        ).await?.ok_or_else(conflict)?;
        let image = registered.image();
        let basis = match &observed.head.value {
            Head::Cold(cold) if cold.root == image.root => &cold.basis,
            Head::Hot { genesis, .. } if genesis.feed_key == feed_key => match &genesis.predecessor {
                Predecessor::Root { basis, digest, through, .. }
                    if *through == image.through && *digest == logkeeper_contract::root_digest(&image.root) => basis,
                _ => return Err(conflict()),
            },
            Head::End { root, end, basis, .. } if *end == image.through
                && root.as_ref().is_none_or(|root| root == &image.root) => basis,
            _ => return Err(conflict()),
        };
        let fork = registered.fork();
        use rtdb_fold_persisted::durable_roots::ForkCut;
        if basis != &image.basis || fork.parent != target.parent.0 || matches!(fork.cut, ForkCut::DeclaredLoss { .. }) {
            return Err(conflict());
        }
        let time_micros = match fork.cut {
            ForkCut::Exact { time, .. } => Some(time.0),
            _ => fork.as_of().map(|time| time.0),
        };
        let time_micros = fork.filtered_child(fork.parent, child.0).map(|filtered| filtered.time.0).or(time_micros);
        let staged = storage.record_keys().open_staged_fork_filter(child.0, fork).await?;
        if time_micros != target.cut.time_micros
            || fork.filtered.is_some() != target.filter.is_some()
            || staged.as_ref().map(|opening| &opening.filter) != target.filter.as_ref()
        {
            return Err(conflict());
        }
        let folded = self.fold_fork_birth(&registered).await?;
        if folded.inherited_birth_version() != Some(requested) {
            return Err(conflict());
        }
        Ok(VerifiedDiscardBirth::Unsealed { root_lsn: rtdb_value::coord::Lsn(image.through.0) })
    }

    pub(super) async fn resume_cut(
        &self, db: Db, expected_version: u64, fence: SuspensionCut,
    ) -> Result<super::acts::ResumeCut> {
        let log = self.log(db);
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        if observed.head.version.0 != expected_version || !matches!(&observed.head.value, Head::Cold(_)) {
            return Err(head_moved(db, "the parked suspension changed before Resume"));
        }
        let reopen = |at: Lsn| {
            let log = &log;
            let observed = &observed;
            async move {
            if at.0 == 0 { return Ok(None); }
            self.cut_seal_at_observation(db, &log, &observed, at).await?
                .and_then(|seal| seal.bytes()).map(Some).ok_or_else(|| {
                    Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED, "The Resume cut has no exact seal")
                })
            }
        };
        let at = observed.head.value.recorded();
        let sealed = reopen(at).await?;
        let fence_sealed = if at.0 == fence.head_position { sealed.clone() } else { reopen(Lsn(fence.head_position)).await? };
        Ok(super::acts::ResumeCut {
            cut: SuspensionCut {
                head_position: at.0, head_version: expected_version,
                time_micros: observed.cut.time_micros, frame_digest: observed.cut.frame_digest,
            },
            fence_sealed, sealed,
        })
    }

    /// The keeper-witnessed system time of `db`'s cut at `version`, from its writer here or its newest root.
    pub async fn cut_time(&self, db: Db, version: Version) -> Result<Option<i64>> {
        if version == Version(0) { return Ok(None) }
        if let Some(serving) = self.held(db) {
            return Ok(serving.writer().restore_cap_time(version).await?.map(|time| time.0));
        }
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        reader.load_newest_root().await?;
        Ok(reader.restore_cap_time(version).await?.map(|time| time.0))
    }

    // ---------------------------------------------------------------------------------------------
    // Pool move, destination side

    /// Pulls a parked source head after staging the destination's due and owner records.
    pub async fn adopt(
        &self, db: Db, expected_version: u64, from: &Pool, authority: &MoveAuthority, pools: Arc<dyn crate::PoolLogs>,
    ) -> Result<SealOutcome> {
        let from_log = pools.of(from).await?.database(db.0);
        let log = self.log(db);
        if !from_log.db.same_database(&log.db) || from_log.db.pool == log.db.pool {
            return Err(log_error(Refusal::InvalidBasis));
        }
        let old = from_log.observe_head().await.map_err(log_error)?;
        rtdb_log::checked_head(&from_log, &old.head.value)?;
        let records = self.registers.control_records();
        let guard = MoveGuard {
            records: &records, cell: &self.cell, database: db, from, to: &self.pool,
            authority, phase: MovePhase::Adopt,
        };
        guard.check().await?;
        let (fence, step) = MoveFence::open(&from_log, &old).await?
            .ok_or_else(|| head_moved(db, "the prepared Move is unavailable"))?;
        fence.require_order(from, &self.pool, authority)?;
        if fence.cut.head_version != expected_version {
            return Err(head_moved(db, "the move's source head changed"));
        }
        let adopted_version = expected_version.checked_add(1).ok_or_else(|| log_error(Refusal::Exhausted))?;
        if step == MoveStep::Adopted {
            return Ok(SealOutcome::Sealed {
                version: old.head.version.0,
                lsn: fence.cut.head_position,
                writer_epoch: old.writer_epoch,
            });
        }
        let rtdb_log::deadline::RowDeadlineHead::Open(roots) =
            rtdb_log::deadline::RowDeadlineHead::from_head(&old.head).map_err(log_error)?
        else {
            return Err(log_error(Refusal::InvalidBasis));
        };
        let MoveMembership { inherited_version, read } = self.move_membership(&from_log, &old.head).await?;
        if log.scoped_heads.is_some() {
            let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&old.head).map_err(log_error)?;
            let floor_frame = if floor.position > 0 {
                let storage = self.databases.opener();
                let history = crate::seal_history::SealHistory::new(
                    Arc::clone(storage.buffers().object_store()), storage.domain_name().to_owned(),
                );
                Some(crate::head_evidence::exact_floor_frame(
                    read.as_ref(), &from_log, &old, Some(&history), Version(floor.position),
                ).await?)
            } else {
                None
            };
            old.verify_move_evidence(&from_log.db, inherited_version, self.birth_origin(db).await?, floor_frame.as_ref())?;
        }
        let timers = self.registers.timers();
        timers.stage_database_move(&guard, db).await?;
        crate::due_runner::row_deadlines::stage_move(&self.registers, &guard, roots, self.node.as_str()).await?;
        self.registers.fired_dues().stage_database_move(&guard, db).await?;
        guard.check().await?;
        if let Err(error) = log.adopt_move_at(&old, fence.id()?).await
            && !matches!(&error, WriteError::Unknown(_) | WriteError::Definite(Refusal::HeadMoved { .. }))
        {
            return Err(write_error(error));
        }
        let adopted = log.observe_head().await.map_err(log_error)?;
        guard.check().await?;
        let selected = MoveFence::open(&log, &adopted).await?;
        if !matches!(selected, Some((ref opened, MoveStep::Adopted)) if opened.same_selection(&fence)
            && opened.selected_digest(&adopted.head)? == fence.selected_digest(&old.head)?)
            || adopted.last_seal.0 != adopted_version
        {
            return Err(head_moved(db, "this move's destination seal could not be opened"));
        }
        Ok(SealOutcome::Sealed {
            version: adopted.head.version.0, lsn: adopted.head.value.recorded().0, writer_epoch: adopted.writer_epoch,
        })
    }

    /// Opens the verified source checkpoint and its inherited version for adoption.
    async fn move_membership(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<MoveMembership> {
        let opener = self.databases.opener();
        let reader = match &head.value {
            Head::End { .. } => opener.sealed_reader_at_head(log.clone(), head.clone()).await?,
            Head::Cold(_) | Head::Hot { .. } => opener.recorded_reader_at_head(log.clone(), head.clone()).await?,
        };
        let read = opener.runtime(Arc::new(reader)).await?.read;
        let folded = read.applied_head().await?;
        crate::fences::require_move_cell(
            log.scope().cell.as_str(), self.own.scope.cell.as_str(), folded.meta.fence_floors(),
        )?;
        Ok(MoveMembership {
            read,
            inherited_version: folded.meta.inherited_birth_version(),
        })
    }

    /// §2.10-H.19 U7 (HC7): no fence instance outlives its issuer's End. An End of `db` is refused, retryable `hold-draining`, while
    /// its family's slot holds an instance `db` issued, as the first split is (H.15.8); its own `HoldFenceClose` due removes it.
    /// A database with no birth record has no family, so no slot. Disposal follows End, so no instance is ever adopted.
    pub(super) async fn require_hold_drained(&self, db: Db) -> Result<()> {
        use rtdb_unit_store::crypt::{lineage::hold_fence, lineage_secrets};

        let store = self.databases.opener().store();
        let family = match lineage_secrets::lineage_of(store.as_ref(), db.0).await {
            Ok(family) => family,
            Err(error) if error.code == rtdb_unit_store::errors::LINEAGE_UNRESOLVED => return Ok(()),
            Err(error) => return Err(error),
        };
        let slot = hold_fence::SlotRecord::current(store.as_ref(), family).await?;
        if slot.instances.iter().any(|instance| instance.identity.issuer == db.0) {
            return Err(hold_fence::hold_draining());
        }
        Ok(())
    }

    /// Selects the source cut in the keeper register before the destination can adopt it.
    pub(super) async fn prepare_pool_move(
        &self, db: Db, to: &Pool, authority: MoveAuthority, pools: Arc<dyn crate::PoolLogs>,
    ) -> Result<SealOutcome> {
        let log = self.log(db);
        pools.of(to).await?;
        let guard = MoveGuard {
            records: &self.records, cell: &self.cell, database: db, from: &self.pool,
            to, authority: &authority, phase: MovePhase::Adopt,
        };
        guard.check().await?;
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if let Some((fence, _)) = MoveFence::open(&log, &observed).await? {
            fence.require_order(&self.pool, to, &authority)?;
            return Ok(SealOutcome::Sealed {
                version: fence.cut.head_version, lsn: fence.cut.head_position, writer_epoch: observed.writer_epoch,
            });
        }
        if matches!(&observed.head.value, Head::End { .. }) { return Err(Anomaly::ended()); }
        if observed.head.pool != log.db.pool { return Err(head_moved(db, "the source does not own the keeper head")); }
        self.require_hold_drained(db).await?;
        let standing = Standing::read_live(&log, &observed.head).await?;
        standing.require_unquarantined(db)?;
        if matches!(standing, Standing::Live { service: Service::Resuming { .. }, .. }) {
            return Err(log_error(Refusal::Busy));
        }
        let writer_epoch = observed.writer_epoch;
        let cut = match &observed.head.value {
            Head::Hot { .. } => {
                let purpose = ParkPurpose::Move {
                    destination: to.clone(), authority, writer_epoch: observed.writer_epoch, standing,
                };
                self.park_for(db, purpose).await?
            }
            Head::Cold(_) => {
                let observed = if log.read_annex(&observed.head).await.map_err(log_error)?.row_deadline_append.is_some() {
                    let head = log.settle_row_deadline_append(observed.head).await.map_err(write_error)?;
                    let settled = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
                    if settled.head != head { return Err(head_moved(db, "the settled Move cut changed")); }
                    settled
                } else {
                    observed
                };
                guard.check().await?;
                let version = observed.head.version.0;
                let fence = MoveFence {
                    database: db, source: self.pool.clone(), destination: to.clone(), authority,
                    predecessor: version,
                    cut: SuspensionCut {
                        head_version: version.checked_add(1).ok_or_else(|| log_error(Refusal::Exhausted))?,
                        head_position: observed.head.value.recorded().0, time_micros: observed.cut.time_micros,
                        frame_digest: observed.cut.frame_digest,
                    },
                    standing, original_digest: None,
                };
                log.fence_parked_for_move(&observed, fence.id()?, fence.encode()?).await.map_err(write_error)?
            }
            Head::End { .. } => return Err(Anomaly::ended()),
        };
        Ok(SealOutcome::Sealed { version: cut.version.0, lsn: cut.value.recorded().0, writer_epoch })
    }

    /// Retires source dues and releases the freeze only after the selected route is published.
    pub(super) async fn retire_moved_dues(&self, guard: &MoveGuard<'_>, destination: &PoolLog) -> Result<()> {
        let db = guard.database;
        let destination = destination.database(db.0);
        guard.check().await?;
        let adopted = destination.observe_head().await.map_err(log_error)?;
        if adopted.head.pool != destination.db.pool { return Err(log_error(Refusal::Busy)); }
        let Some((fence, phase)) = MoveFence::open(&destination, &adopted).await? else {
            // Only matching publication can clear a selected adoption. A retry already passed cleanup.
            return Ok(());
        };
        fence.require_order(guard.from, guard.to, guard.authority)?;
        if phase != MoveStep::Adopted { return Err(log_error(Refusal::Busy)); }
        self.registers.timers().retire_database_move(guard, db).await?;
        self.registers.fired_dues().retire_database_move(guard, db).await?;
        let version = adopted.head.version.0.checked_add(1).ok_or_else(|| log_error(Refusal::Exhausted))?;
        let standing = fence.standing.step(rtdb_standing::StandingEvent::PoolMove { next_head_version: version })
            .map_err(rtdb_standing::StandingRefusal::into_anomaly)?;
        guard.check().await?;
        destination.finish_move(&adopted, fence.id()?, standing.encode()?).await.map_err(write_error)?;
        Ok(())
    }

    async fn birth_origin(&self, db: Db) -> Result<Option<rtdb_log::scoped_head::BirthOrigin>> {
        use rtdb_log::scoped_head::BirthOrigin;
        use rtdb_unit_store::crypt::lineage::{Birth, lineage};

        let buffers = self.databases.opener().buffers();
        let manifest = lineage(buffers.object_store().as_ref(), db.0).await?;
        Ok(manifest.born_of.map(|parent| match parent.birth {
            Birth::Fork { .. } => BirthOrigin::Fork(parent.database),
            Birth::DeclaredLoss => BirthOrigin::DeclaredLoss(parent.database),
        }))
    }

    // ---------------------------------------------------------------------------------------------
    // Declared loss

    /// Declares `db`'s `Hot` head at `version` lost to `successor` (already born from `db`'s newest durable
    /// root): `End{Lost{successor}}` sealed without a quorum fence, over the operator's `evidence`. The caller
    /// waited out the quiet window first. A head sealed onward by a quorum lost nothing and refuses
    /// [`crate::errors::LOSS_REFUTED`]; a retry that finds the loss sealed to `successor` answers it.
    pub(super) async fn declare_lost(&self, db: Db, version: u64, order: Box<super::acts::LossOrder>) -> Result<SealOutcome> {
        decide::check_loss_evidence(&order.evidence)?;
        let successor = order.successor;
        let current = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        let name = db.to_string();
        match decide::loss(&name, db, current.head.value.clone(), successor, &order.evidence) {
            Loss::Declare { .. } => {}
            Loss::Declared => return Err(head_moved(db, "reopen the selected loss envelope")),
            Loss::SealedOnward => return Err(decide::not_lost(&name, db)),
            Loss::Refused(refused) => return Err(refused),
        }
        rtdb_log::head_annex::HeadAnnex::decode(&current.head.annex).ok_or_else(|| log_error(Refusal::Corrupted))?;
        if current.head.version.0 != version {
            return Err(head_moved(db, format!("expected version {version}, found {}", current.head.version.0)));
        }
        let durable = self.durable(db).await?
            .ok_or_else(|| Anomaly::from_code(crate::errors::LOSS_DURABLE, format!("{db} has a loss successor but no durable point")))?;
        let continued = Continued {
            successor: log_address::successor_ref(self.own.scope.pool.clone(), successor.0),
            root: durable.1,
            durable: match &durable.0 {
                DurablePoint::Checkpoint { checkpoint, stamps } => Some(((**checkpoint).clone(), stamps.clone())),
                DurablePoint::Empty | DurablePoint::Fork { .. } => None,
            },
        };
        let next = decide::lost(&order.evidence, Some(continued));
        let envelope = super::pool_heads::encode_terminal(&super::pool_heads::PreparedTerminal::Loss {
            predecessor: version,
            database: db,
            cut: SuspensionCut {
                head_version: version,
                head_position: current.head.value.recorded().0,
                time_micros: current.cut.time_micros,
                frame_digest: current.cut.frame_digest,
            },
            order,
        })?;
        let sealed = self.seal_end(db, current.head.version, next, envelope).await?;
        self.release(db).await;
        match sealed {
            Ok(head) => Ok(SealOutcome::Sealed { version: head.version.0, lsn: head.value.recorded().0, writer_epoch: current.writer_epoch }),
            // A quorum answered the fence: nothing was lost, and nothing was written. The segment is fenced, and the
            // next wake fails it over as a takeover does.
            Err(Refusal::NotLost) => Err(decide::not_lost(&name, db)),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    /// An `End` seal of `db` from `expected`, retried while its outcome is unknown and the head did not move.
    async fn seal_end(&self, db: Db, expected: HeadVersion, next: Next, envelope: Bytes) -> Result<std::result::Result<Versioned<Head>, Refusal>> {
        let log = self.log(db);
        for _ in 0..SEAL_ATTEMPTS {
            match log.seal_terminal_at(expected, next.clone(), envelope.clone()).await {
                Ok(Sealed::Settled(head)) => return Ok(Ok(head)),
                Ok(Sealed::Hot { .. }) => return Err(Anomaly::from_code(crate::errors::SEAL, "An End seal installed a Hot head")),
                Err(WriteError::Definite(refusal)) => return Ok(Err(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let observed = log.observe_head().await.map_err(log_error)?;
                    rtdb_log::checked_head(&log, &observed.head.value)?;
                    match decide::after_unknown_seal(&next, expected, &observed.head) {
                        AfterUnknown::Retry => {
                            tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause,
                                "An end seal's outcome was unknown and the head did not move; sealing again");
                        }
                        AfterUnknown::Landed if expected.0.checked_add(1) == Some(observed.head.version.0) => {
                            let scope = log.scoped_heads.as_ref().ok_or_else(|| log_error(Refusal::InvalidBasis))?;
                            let selected = scope.read_control_record(
                                &log.db, &observed.head.annex, rtdb_log::head_annex::ControlKind::Terminal,
                            ).await.map_err(log_error)?;
                            if selected == envelope { return Ok(Ok(observed.head)); }
                            return Ok(Err(Refusal::HeadMoved { current: Box::new(observed.head) }));
                        }
                        AfterUnknown::Landed | AfterUnknown::Moved => {
                            return Ok(Err(Refusal::HeadMoved { current: Box::new(observed.head) }));
                        }
                    }
                }
            }
        }
        Err(Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN,
            format!("{db}: the log could not settle a seal's outcome; retry")))
    }

    /// What survives `db`: its newest checkpoint, else its birth basis (Logkeeper's ruling 5).
    async fn durable(&self, db: Db) -> Result<Option<(DurablePoint, Bytes)>> {
        let buffers = self.databases.opener().buffers();
        let mut point = rtdb_fold_persisted::durable_roots::durable_point(buffers.object_store().as_ref(), db.0).await?;
        if let Some((DurablePoint::Checkpoint { checkpoint, stamps }, _)) = &mut point {
            *stamps = self.own.database(db.0).checkpoint_stamps(checkpoint).await;
        }
        Ok(point)
    }

    // ---------------------------------------------------------------------------------------------
    // Births

    /// Refuses an id anything ever used, read fresh: a head (an ended one is [`crate::errors::PLANNED_ENDED`]), a
    /// disposal tombstone, or a birth root that no head followed.
    pub async fn require_unclaimed(&self, db: Db) -> Result<()> {
        let name = db.to_string();
        if let Some(existing) = self.observe(db).await? {
            return Err(decide::claim_refused(&name, db, &existing.head.value));
        }
        let storage = self.databases.opener();
        if storage.disposed(db.0).await? {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{name} is disposed")));
        }
        if storage.newest_root(db.0).await?.is_some() {
            return Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, format!("{name} has a birth root")));
        }
        Ok(())
    }

    /// Births `db` `Cold` with no writer. Create-only: a head already there is the birth that stands, and a
    /// retry answers it.
    pub async fn birth(&self, db: Db, plan: &super::acts::BirthPlan) -> Result<super::acts::Born> {
        use super::acts::BirthPlan;
        if let BirthPlan::Created { founder, .. } = plan {
            founder.require_birth(&self.cell, db, &self.pool)?;
        }
        if let Some(existing) = self.observe(db).await? {
            if matches!(existing.head.value, Head::End { .. }) {
                return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{db} ended; no database is born under it again")));
            }
            return self.born(db, existing).await;
        }
        if self.databases.opener().disposed(db.0).await? {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{db} is disposed")));
        }
        let (root, basis) = match plan {
            BirthPlan::Created { window, census, custody_edep, .. } => {
                let cold = RootImage::empty_birth(*window, census.clone())?.with_birth_custody_edep(*custody_edep)?;
                // Before the head: a failover finds the birth window only in this object.
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::put_birth_root(buffers.object_store().as_ref(), db.0, &cold, None).await?;
                (cold.root, RootBasis::Empty)
            }
            BirthPlan::Forked { parent, cut_position, filter, window, custody_edep } => {
                let (root, basis) = self.fork_root(*parent, db, *cut_position, filter.as_ref(), *window, *custody_edep).await?;
                (root, basis)
            }
            BirthPlan::LossSuccessor { lost, custody_edep, .. } => self.loss_successor_root(*lost, db, *custody_edep).await?,
        };
        let log = self.log(db);
        let created = match basis {
            RootBasis::Empty => log.create(root).await,
            basis => {
                let registered = self.registered_fork_image(db, &root, &basis).await?;
                let folded = self.fold_fork_birth(&registered).await?;
                crate::fences::FenceEnrollments::new(self.registers.shared().objects().clone(), self.cell.clone())
                    .enroll_birth(DatabaseId::from_uuid(db.0), folded.fence_floors()).await?;
                let deadlines = self.fork_reaction_roots(&registered, &folded).await?;
                let image = registered.image();
                log.adopt_fork_with_deadlines(image.root.clone(), image.basis.clone(), deadlines).await
            }
        };
        match created {
            Ok(_) | Err(WriteError::Definite(Refusal::Exists)) => {}
            Err(error @ WriteError::Unknown(_)) => if self.observe(db).await?.is_none() { return Err(write_error(error)) },
            Err(error) => return Err(write_error(error)),
        }
        let born = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        self.born(db, born).await
    }

    async fn born(&self, db: Db, observed: HeadObservation) -> Result<super::acts::Born> {
        let log = self.log(db);
        if matches!(&observed.head.value, Head::Cold(image) if matches!(image.basis, RootBasis::Fork { .. }))
            && let rtdb_log::deadline::RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(log_error)?
            && roots.slots.is_some()
        {
            crate::due_runner::row_deadlines::arm_fork(
                &self.registers, &self.pool, db, roots, self.node.as_str(),
            ).await?;
        }
        let birth = log.birth_evidence(&observed.head.value).await?;
        let birth_bytes = birth.as_ref().map(|birth| birth.encode()).transpose()?.unwrap_or_default();
        Ok(super::acts::Born {
            version: observed.head.version.0,
            lsn: observed.head.value.recorded().0,
            writer_epoch: observed.writer_epoch,
            birth_bytes, loss_cut: None,
        })
    }

    /// The root `child` is born on as a fork of `parent` at `cut_position`, optionally filtered: from the parent's
    /// writer when it is seated here (it rolls in place inside the fork when it must), else from its newest
    /// root. Every staged upload runs under a fork-staging attempt whose collection is armed before any write.
    async fn fork_root(
        &self, parent: Db, child: Db, cut_position: u64, filter: Option<&ForkFilter>, window: Duration,
        custody_edep: Option<u64>,
    ) -> Result<(Bytes, RootBasis)> {
        let observed = self.observe(parent).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        let moving = self.require_fork_parent(&self.log(parent), &observed, Version(cut_position)).await?;
        let move_parent = moving.then_some(&observed);
        let selection = match filter {
            Some(filter) => {
                rtdb_history::fork_filter::admit_fork_filter(filter)?;
                let time_micros = match move_parent {
                    Some(observed) => self.cut_time_at(parent, observed, Version(cut_position)).await?,
                    None => self.cut_time(parent, Version(cut_position)).await?,
                }.ok_or_else(|| Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"))?;
                let cut = rtdb_value::coord::TimedCut {
                    basis: rtdb_value::coord::Cut::new(*parent.0.as_bytes(), cut_position),
                    system_time: Timestamp(time_micros),
                };
                Some((filter.clone(), cut))
            }
            None => None,
        };
        let from = ForkFrom::Position(cut_position);
        let cold = self.write_fork_staging(child, |staging| {
            self.ordinary_fork_image(parent, child, from, window, selection, staging, move_parent)
        }).await?;
        self.publish_birth_root(parent, child, cold.with_birth_custody_edep(custody_edep)?).await
    }

    /// Writes `child`'s birth root object. A retry that finds the object a fork of `parent` published answers it.
    async fn publish_birth_root(&self, parent: Db, child: Db, cold: RootImage) -> Result<(Bytes, RootBasis)> {
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let store = buffers.object_store();
        let witnessed = rtdb_log::KeeperTime::new(&self.own.database(parent.0))
            .witness().await?;
        match rtdb_fold_persisted::durable_roots::put_birth_root(store.as_ref(), child.0, &cold, Some(witnessed)).await {
            Ok(()) => Ok((cold.root, cold.basis)),
            Err(error) => {
                let Some(published) = rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), child.0).await? else {
                    return Err(error);
                };
                match published.decode()? {
                    ColdRoot::Fork(fork) if fork.parent == parent.0 => {
                        if let RootBasis::Fork { parent, .. } = &published.basis
                            && let Some(image) = fork.checkpoint_image(parent)?
                        {
                            storage.parent_roots().remember_object(parent.db.clone(), &image);
                        }
                        Ok((published.root, published.basis))
                    }
                    _ => Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth")),
                }
            }
        }
    }

    /// Runs `write` under a fresh fork-staging attempt of `child`. The preparer publishes its own cleanup (the
    /// pool-level collection item) before admitting any storage write, then checks after publishing `Writing`
    /// that no disposition owns the reservation and no head exists, so a disposer that closes the reservation
    /// either sees this attempt or wins before it touches storage.
    async fn write_fork_staging<T, F: Future<Output = Result<T>>>(
        &self, child: Db, write: impl FnOnce(WritingForkStaging) -> F,
    ) -> Result<T> {
        let attempt = uuid::Uuid::new_v4();
        let token = attempt.simple().to_string();
        let stages = self.databases.collection().fork_staging(child)?;
        let wall = self.databases.opener().settings().wall.now().as_millis().max(0);
        let mut due = DueMarker::of_db(self.pool.clone(), wall.saturating_add(super::millis(STAGING_BOUND)), DueKind::ForkStaging, child);
        due.id = format!("{child}.{token}");
        let preparing = stages.prepare(attempt, due.at).await?;
        self.registers.timers().arm_named(&due, self.node.as_str(), Some(&token)).await?;
        let writing = stages.start(preparing).await?;
        let admission = async {
            if self.records.fork_disposition(&self.pool, child).await?.is_some() {
                return Err(Anomaly::gone("The fork reservation has a disposition"));
            }
            if self.observe(child).await?.is_some() {
                return Err(staging_pending());
            }
            Ok(())
        }.await;
        if let Err(error) = admission {
            writing.finish().await?;
            return Err(error);
        }
        let staged = write(writing.clone()).await?;
        writing.finish().await?;
        Ok(staged)
    }

    /// The root a declared-loss successor is born on: a fork of `lost`'s newest checkpoint, which for the lost home of a database
    /// of shards is its successor `D′` composed at its cut (SHARD-v2 R60 §2 H1–H5, S5), or an unflushed successor of its birth
    /// basis. For `D′` it also answers what its deadline state is composed from at `u = C` (SHARD-v2 R60 P1 §4, seam D): the cut and
    /// every owner's root the composition flushed or listed, which home's checkpoint alone does not list.
    async fn loss_successor_root(
        &self, lost: Db, successor: Db, custody_edep: Option<u64>,
    ) -> Result<(Bytes, RootBasis)> {
        let (durable, _) = self.durable(lost).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::LOSS_DURABLE_PENDING, format!("{lost} has no durable point a successor can continue; retry")))?;
        let lost_log = self.own.database(lost.0);
        let witnessed = rtdb_log::KeeperTime::new(&lost_log).witness().await?;
        let (cold, basis) = match &durable {
            DurablePoint::Checkpoint { checkpoint, .. } => {
                self.databases.reader_database(DatabaseId::from(lost.0)).await?.fork_lost(&lost_log, checkpoint, successor.0, witnessed.upper(), custody_edep).await?
            }
            DurablePoint::Fork { .. } | DurablePoint::Empty => {
                // Never flushed: its durable state is its birth root, at one shard. A split after the birth is in the log past it,
                // which the birth root cannot show: such a database's successor is composed from the checkpointed root of roots
                // its split published, and is refused, retryably, until that root is its durable point (SHARD-v2 R60 H3, G2).
                // A birth root that is a full root is refused by the unflushed successor's own read of it.
                let born_at = match &durable { DurablePoint::Fork { cap, .. } => logkeeper_contract::Lsn(cap.0), _ => logkeeper_contract::Lsn(0) };
                self.databases.reader_database(DatabaseId::from(lost.0)).await?.require_aligned_loss_tail(&lost_log, born_at).await?;
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::put_unflushed_loss_successor(buffers.object_store().as_ref(), lost.0, successor.0, witnessed, custody_edep).await
                    ?
            }
        };
        if let RootBasis::Fork { parent, .. } = &basis
            && let ColdRoot::Fork(fork) = cold.decode()?
            && let Some(image) = fork.checkpoint_image(parent)?
        {
            self.databases.opener().parent_roots().remember_object(parent.db.clone(), &image);
        }
        Ok((cold.root, basis))
    }

    // ---------------------------------------------------------------------------------------------
    // Derivation, history window, hygiene

    /// Pass E's pure `derive` over `db`'s committed state: the seated writer's folded head when it is held here,
    /// else the newest root a reader loads. A database that moved out owes nothing in the pool it left.
    pub async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet> {
        if let Disposition::Ended(EndDisposition::Moved) = disposition {
            return Ok(DueSet::empty());
        }
        if let Some(serving) = self.held(db) {
            return Ok(serving.writer().due_report(disposition).await?.1);
        }
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        if self.databases.newest_root(DatabaseId::from(db.0)).await?.is_none() {
            return Ok(DueSet::empty());
        }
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
        serving.writer().set_history_window(window).await?;
        Ok(serving.writer().applied_head().await?.cut().basis.position())
    }

    /// Edits the census register on the writer this node holds.
    pub async fn edit_census_register(&self, db: Db, declaration: CensusRegister) -> Result<()> {
        self.writer_for(db)?.writer().edit_census_register(declaration).await
    }


    /// The signed birth `child`'s head carries, once it has one.
    pub async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        let Some(observed) = self.observe(child).await? else { return Ok(None) };
        self.log(child).fork_birth_evidence(&observed.head.value).await?.map(|birth| birth.encode()).transpose()
    }

    /// The keepers' witnessed time, checked against this cell: a fork's evidence expires by it.
    pub async fn fork_time(&self) -> Result<(i64, i64)> {
        let witness = self.own.clock.witness(&self.own.scope).await.map_err(log_error)?;
        let time = witness.check(&self.own.scope.cell, self.own.verifier.as_ref()).map_err(|error| {
            Anomaly::from_code(crate::errors::WITNESS_UNCHECKED, format!("The keepers' time witness for fork expiry does not check ({error}); retry"))
        })?;
        Ok((time.lo, time.hi))
    }

    /// The exact cut `db` restores to as of `as_of_micros`, read from a restore's pending basis if one stands,
    /// else from the head, with that head's writer epoch. Only a head this node may seal answers: an ended one
    /// has nothing to restore, and one another node writes is its writer's to restore.
    pub async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        let log = self.log(db);
        let observed = match &log.scoped_heads {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_error)?;
        let head = &observed.head;
        rtdb_log::checked_head(&log, &head.value)?;
        match decide::place(head, self.me, &self.pool) {
            Place::Ended { .. } => return Err(ended(db)),
            Place::Writer(_) => {
                return Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db}: another node writes it; its writer resolves its restore time")));
            }
            Place::Here | Place::Parked { .. } => {}
        }
        self.checked_restore_root(db, &head.value).await?;
        let storage = self.databases.opener();
        let database = if matches!(head.value, Head::Hot { .. }) {
            let buffers = storage.buffers();
            storage.reader_at_head(log.clone(), head.clone(), buffers.object_store().as_ref(), None).await?
        } else {
            storage.recorded_reader_at_head(log.clone(), head.clone()).await?
        };
        Ok((observed.writer_epoch, database.resolve_restore_time(&log, observed, Timestamp(as_of_micros)).await?))
    }

    /// The readable floor and restorable range, read on the writer this node holds.
    pub async fn restore_points(&self, db: Db) -> Result<RestorePoints> {
        let (floor, window, range) = self.writer_for(db)?.writer().restore_points().await?;
        Ok(RestorePoints {
            readable_floor: ReadableFloor { system_time_micros: floor.0, history_window_secs: window.as_secs() },
            restorable: RestorableRange { from_micros: range.from.0, through_micros: range.through.0 },
        })
    }

    /// Releases any writer this node still holds for `db` once its head no longer names this node. Read errors
    /// propagate (I05-07, I05-08).
    pub async fn hygiene(&self, db: Db) -> Result<()> {
        let current = self.observe(db).await?;
        let here = current.as_ref().is_some_and(|observed| matches!(decide::place(&observed.head, self.me, &self.pool), Place::Here));
        if !here && self.held(db).is_some() {
            self.release(db).await;
        }
        Ok(())
    }
}

/// The lowest writer epoch a seat over `standing` may land at: one past every retired epoch.
pub fn standing_floor(standing: &Standing) -> u64 {
    match standing {
        Standing::Live { service, .. } => service.retired_through().saturating_add(1),
        Standing::Ended(_) => u64::MAX,
    }
}

/// The lost database named by a declared-loss cold birth.
fn loss_predecessor(image: &logkeeper_contract::ColdImage) -> Result<Option<DatabaseId>> {
    use rtdb_fold_persisted::durable_roots::ForkCut;

    let lost = match ColdRoot::decode(&image.root)? {
        ColdRoot::Empty { lost, .. } => lost,
        ColdRoot::Fork(fork) => match fork.cut {
            ForkCut::DeclaredLoss { lost } => Some(lost),
            _ => None,
        },
        ColdRoot::Root(_) => None,
    };
    Ok(lost.map(DatabaseId::from))
}

/// The writer's seal at the end its park of `segment` recovered, from the `Cold` head's committed checkpoint, with the
/// segment's genesis, which the park then drops. `None` when the checkpoint's evidence is the keepers' fence
/// certificate, or the segment held no batch: an earlier park's seal of the same end stays kept.
pub(crate) fn sealed_at_park(segment: &SegmentRef, parked: &Head) -> Option<WriterSeal> {
    match &parked.checkpoint()?.evidence {
        CheckpointEvidence::Committed { genesis, batch_seal } if genesis.id() == segment.id && batch_seal.previous_last < batch_seal.last => {
            Some(WriterSeal { genesis: segment.genesis.clone(), seal: Some(*batch_seal) })
        }
        CheckpointEvidence::Committed { .. } | CheckpointEvidence::Sealed { .. } => None,
    }
}

/// Keeps the fence-backed checkpoint before a park drops its segment or a terminal decision replaces the parked head.
pub(crate) async fn keep_parked_fence(
    registers: &Registers, cell: &Cell, log: &DatabaseLog, head: &Versioned<Head>, writer_epoch: u64,
) -> Result<()> {
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = &head.value else { return Ok(()) };
    let Some(checkpoint) = head.value.checkpoint() else { return Ok(()) };
    if *through == Lsn(0) || !matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { genesis, .. } if *through < genesis.base) {
        return Ok(());
    }
    log.check_head(&head.value).map_err(|_| rtdb_log::fence_refused())?;
    let evidence = FenceBacked { writer_epoch, checkpoint: checkpoint.bytes() };
    keep_parked_seal(registers, cell, Db(log.database()), &ParkedSeal::FenceBacked(evidence)).await
}

pub(crate) async fn keep_parked_seal(registers: &Registers, cell: &Cell, db: Db, kept: &ParkedSeal) -> Result<()> {
    match registers.control_records().keep_parked_seal(cell, db, kept).await? {
        CasOutcome::Applied(_) => Ok(()),
        CasOutcome::Conflict => Err(Anomaly::from_code(crate::errors::PARKED_SEAL_MOVED, format!("{db}'s parked seal moved; park again"))),
    }
}

mod fork;
mod quarantine;
mod terminal;

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_standing::{Quarantine, StandingEvent, SuspensionCut, SuspensionId, TerminalDecision};

    fn suspended() -> Standing {
        let identity = SuspensionId { database_id: uuid::Uuid::from_u128(1), writer_epoch: 4, retry_key: b"k".to_vec() };
        let cut = SuspensionCut { head_position: 9, head_version: 5, time_micros: None, frame_digest: None };
        Standing::default()
            .step(StandingEvent::BeginSuspend { identity: identity.clone(), cut })
            .and_then(|suspending| suspending.step(StandingEvent::CompleteSuspend { identity, cut }))
            .unwrap()
    }

    #[test]
    fn a_serving_standing_grants_a_serving_seat_above_its_retired_epochs() {
        let standing = Standing::Live { service: Service::Serving { retired_through: 6, resumed: None }, quarantine: None };
        assert_eq!(seat_grant(&standing, SeatKind::Serving).unwrap(), SeatGrant::Serving { retired_through: 6 });
        assert_eq!(standing_floor(&standing), 7);
    }

    #[test]
    fn a_suspended_standing_holds_no_idle_seat_and_admits_only_a_transient_erase_seat() {
        let standing = suspended();
        assert_eq!(seat_kind(&standing), SeatKind::Erasure);
        assert_eq!(seat_kind(&Standing::default()), SeatKind::Serving);
        assert_eq!(seat_grant(&standing, SeatKind::Serving).unwrap_err().code.name, rtdb_value::error::SUSPENDED);
        assert!(seat_grant(&standing, SeatKind::Erasure).unwrap().is_erasure_only());
    }

    #[test]
    fn a_suspended_erase_seat_carries_the_suspension_scope_and_fence_its_refusal_answers() {
        let grant = seat_grant(&suspended(), SeatKind::Erasure).unwrap();
        assert_eq!(grant, SeatGrant::ErasureOnly {
            retired_through: 0,
            scope: Some(crate::records::ScopeRef { database_id: Db(uuid::Uuid::from_u128(1)), writer_epoch: 4 }),
            fence: Some(TerminalCut { position: 9, time_micros: None }),
        });
        let db = logkeeper_contract::DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::test_pool("pool"),
            db: logkeeper_contract::DbId(1),
        };
        let refused = erase_only_refusal(grant, &db).expect("a suspended erase seat refuses every other use");
        assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED, "a suspended database held for erase answers suspended, never NotHere");
        assert!(erase_only_refusal(SeatGrant::Serving { retired_through: 0 }, &db).is_none());
        assert!(erase_only_refusal(seat_grant(&Standing::default(), SeatKind::Erasure).unwrap(), &db).is_none());
    }

    #[test]
    fn a_quarantined_or_ended_standing_has_no_writer() {
        let quarantined = Standing::Live {
            service: Service::default(),
            quarantine: Some(Quarantine { evidence_digest: [1; 32], verified_through: None }),
        };
        assert_eq!(seat_grant(&quarantined, SeatKind::Serving).unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
        assert_eq!(seat_grant(&quarantined, SeatKind::Erasure).unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
        let ended = Standing::Ended(TerminalDecision::Dropped { end_position: 3 });
        assert_eq!(seat_grant(&ended, SeatKind::Serving).unwrap_err().code, crate::errors::SEAT_REFUSED);
        assert_eq!(standing_floor(&ended), u64::MAX);
    }

    #[test]
    fn a_resuming_standing_seats_a_serving_writer_that_retires_the_suspended_epochs() {
        let identity = SuspensionId { database_id: uuid::Uuid::from_u128(1), writer_epoch: 4, retry_key: vec![6; 16] };
        let cut = SuspensionCut { head_version: 6, head_position: 0, time_micros: None, frame_digest: None };
        let standing = Standing::Live {
            service: Service::Resuming {
                identity,
                retired_through: 4,
                selected: Box::new(rtdb_standing::ResumeSelection {
                    order: rtdb_standing::ResumeOrder {
                        key: rtdb_standing::ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() },
                        fingerprint: [2; 32], retry_key: vec![3; 16],
                    },
                    pool: Pool::new("pool"), fence: cut, cut, successor_epoch: 8, verified_through: 0,
                    fence_sealed: None, sealed: None, due: DueSet::empty(),
                }),
            },
            quarantine: None,
        };
        assert_eq!(seat_grant(&standing, SeatKind::Serving).unwrap(), SeatGrant::Serving { retired_through: 4 });
        assert_eq!(standing_floor(&standing), 5);
    }

    #[test]
    fn a_definite_seat_refusal_is_a_moved_head_or_a_live_writer() {
        let db = Db(uuid::Uuid::from_u128(9));
        let parked = Versioned {
            pool: logkeeper_testkit::test_pool("pool"),
            version: HeadVersion(3),
            value: Head::Cold(logkeeper_contract::ColdImage {
                root: Bytes::from_static(b"root"),
                cut: logkeeper_contract::Cut { through: Lsn(2), chain: [0; 32], last_masking: Lsn(0) },
                basis: RootBasis::Empty,
            }),
            annex: Bytes::new(),
        };
        assert_eq!(seat_refused(db, Refusal::HeadMoved { current: Box::new(parked.clone()) }).code.name, HEAD_MOVED);
        assert_eq!(seat_refused(db, Refusal::Ended { current: Box::new(parked) }).code.name, HEAD_MOVED);
        assert_eq!(seat_refused(db, Refusal::NotWriter).code.name, NOT_HELD);
        assert_eq!(seat_refused(db, Refusal::Fenced).code.name, NOT_HELD);
    }
}
