//! The residency acts [`LifecycleActs`] runs under a database's single turn: the wake that seats this node's
//! writer, the successor's half of an adapter handoff, and the writer's roll (Pass C §3.2, §3.4, T18).
//!
//! A wake keeps the writer this node holds, admits itself against [`Residency`](crate::residency::Residency)'s
//! bounds, takes the turn, reads where the head is and seats `Open{me}` under the grant the committed `Standing`
//! admits. The seat report is the exact report of that seal: it lands before the wake answers, so before the
//! agent starts the serving region (the view, sources and jobs) over the seated writer. A wake whose exact report
//! fails releases the writer it seated: no writer serves before its report.

use rtdb_value::error::public;
use std::{convert::Infallible, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_effects::plan::{drive, lent};
use rtdb_log::errors::HEAD_MOVED;
use rtdb_store::register::{Db, Pool};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::EquivocationReport;

use super::verbs::quarantined_during;
use super::wake_run::{self, Act, End, Looked, Told, Unfinished};
use super::{LifecycleActs, MoveFenceTarget, SealOp, SealOutcome};
use crate::decide::{self, Place, Wake, WakeRefused};
use rtdb_cell_records::outcome::Outcome;
use rtdb_cell_registers::records::under_way;
use rtdb_cell_registers::standing::Standing;
use rtdb_cell_membership::membership::WriterAbsence;
use rtdb_fold_persisted::obligations::Disposition;
use rtdb_history::attachment::due::ReportPosition;
use rtdb_cell_membership::dispatch::DispatchBudget;
use crate::head_evidence::{self, NameGone};
use crate::lifecycle::dispatch_unavailable;
use crate::lifecycle::tenure::Permit;
use crate::lifecycle::seats::{KeptLook, Reopening, Rolled, Seats, seat_grant, seat_kind, standing_floor};
use crate::seat::SeatKind;
use crate::residency::Tenancy;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wake_w50_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turn_step;
use turn_step::Note;

/// How many times a wake reads the head again after another seal moved it. A wait out of the keepers' `NotSilent`
/// on this node's own segment is not an attempt; [`decide::SILENCE_WAITS`] bounds those.
const WAKE_ATTEMPTS: usize = 4;

/// The pinned Open head a handoff left after fencing its segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handed {
    pub version: u64,
    pub last_writer: KeyDigest,
}

/// What a wake may seal over besides a parked head or this node's own `Open` head.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WakeBasis {
    /// Demand or maintenance: another node's `Open` writer answers a redirect, and this node keeps the writer it holds.
    Ordinary,
    /// The awake timer's reevaluation: this node's writer that storage withdrew (a handoff whose successor never
    /// sealed) is dropped and its `Open` head sealed onward. Another node's `Open` writer answers a redirect.
    Reevaluate,
    /// The prepared fork child's birth seat, over the head at `version` that carried no signed birth when the
    /// preparation read it. Nothing says that an earlier preparation's writer is gone: see [`Permit::Unborn`].
    UnpublishedChild { version: u64 },
    /// A settled exact-key absence of the writer the checked `Open` predecessor names. It seals over that exact
    /// predecessor only: a changed head version or writer discards it, and the keeper compares the same version.
    Absent(WriterAbsence),
}

impl WakeBasis {
    fn permit(&self) -> Permit {
        match self {
            Self::Ordinary | Self::Reevaluate => Permit::Own,
            Self::UnpublishedChild { version } => Permit::Unborn { version: *version },
            Self::Absent(absence) => Permit::from(absence),
        }
    }
}

type WakeAct = Act<(u64, Place), Standing, Seated, EquivocationReport, Duration>;
type WakeTold = Told<(u64, Place), Standing, Seated, EquivocationReport, Duration, Outcome<Db, Pool>, Anomaly>;

impl LifecycleActs {
    /// Seats this node's writer of `db` for `kind`, or answers where the request goes instead.
    pub async fn wake(&self, db: Db, basis: WakeBasis, kind: SeatKind) -> Result<Outcome<Db, Pool>> {
        let tenancy = self.residency.tenancy(db);
        let _permit = self.residency.admit_wake(db).inspect_err(|refused| self.heads.woken(db, Some(refused)))?;
        let _turn = tenancy.lock_turn().await;
        self.wake_locked(db, &tenancy, &basis, kind, None).await
    }

    /// Refresh takes the turn across both seals and never opens an adapter attachment. Demand can
    /// take its own turn after the certified park. A racing wake or move invalidates the exact request.
    pub(crate) async fn refresh_park_recovery(&self, db: Db, expected_version: u64) -> Result<()> {
        let tenancy = self.residency.tenancy(db);
        let _permit = self.residency.admit_wake(db)?;
        let _turn = tenancy.lock_turn().await;
        let (version, _, standing) = self.heads.read_standing(db).await?;
        if version != expected_version
            || !turn_step::is_parked_at(parked_version(self.heads.locate(db).await?), expected_version)
        {
            return Err(Anomaly::from_code(HEAD_MOVED, "The Cold head selected for recovery refresh changed"));
        }
        standing.require_not_resuming()?;
        let kind = seat_kind(&standing);
        seat_grant(&standing, kind, &self.pool, &self.cell)?;
        let op = SealOp::Seat {
            expected_version, permit: Permit::Own, writer_epoch: standing_floor(&standing), next_standing: standing,
        };
        match self.heads.apply_seal(db, op).await? {
            SealOutcome::Sealed { lsn, writer_epoch, .. } => self.report_seat(db, &tenancy, kind, writer_epoch, lsn).await?,
            SealOutcome::Equivocated(report) => {
                self.record_equivocation_quarantine(db, &tenancy, &report).await?;
                return Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("{db}'s writer equivocated while seating")));
            }
        }
        self.park_locked(db, &tenancy).await.map(drop)
    }

    /// Seats this successor over the exact fenced predecessor the old writer handed off.
    pub async fn handoff(&self, db: Db, handed: Handed) -> Result<Outcome<Db, Pool>> {
        let tenancy = self.residency.tenancy(db);
        let _permit = self.residency.admit_wake(db).inspect_err(|refused| self.heads.woken(db, Some(refused)))?;
        let _turn = tenancy.lock_turn().await;
        self.wake_locked(db, &tenancy, &WakeBasis::Ordinary, SeatKind::Serving, Some(handed)).await
    }

    /// The writer's roll, under the turn: checked on every writer tick and after an append error. What `reopening`
    /// returns outlives the turn, in [`Rolled::Reseated`], until the caller serves the fresh writer.
    pub async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.roll_locked(db, &tenancy, reopening).await
    }

    /// A writer withdrawn over an equivocation asks for a roll too. Its report is recorded first: the roll would release
    /// the seat, and the report with it. A roll whose replay met an equivocation records it before answering.
    async fn roll_locked(&self, db: Db, tenancy: &Tenancy, reopening: Reopening) -> Result<Rolled> {
        if self.settle_incident(db, tenancy).await? {
            return Ok(Rolled::Released);
        }
        let rolled = self.heads.roll(db, reopening).await;
        self.settle_incident(db, tenancy).await?;
        rolled
    }

    /// Rolls `db` under its turn ONLY if `expected` is still the held seat, ignoring delayed
    /// chore callbacks from a superseded or replaced tenure (`A -> B -> A`).
    pub async fn roll_seat(
        &self, db: Db, expected: &std::sync::Arc<crate::seat::Seat>, reopening: Reopening,
    ) -> Result<Rolled> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        if !turn_step::still_holds(tenancy.held().map(|seated| std::sync::Arc::ptr_eq(&seated.seat, expected))) {
            return Ok(Rolled::Kept);
        }
        self.roll_locked(db, &tenancy, reopening).await
    }

    /// Fences the local writer under the database turn and returns its predecessor for the planned handoff. `None` says that
    /// this node holds no writer of `db`, and nothing else: a database that got quarantined did not move.
    pub async fn move_writer(&self, db: Db, budget: &DispatchBudget) -> Result<Option<Handed>> {
        self.move_writer_for(db, MoveFenceTarget::AnyHeld, budget).await
    }

    /// Fences the local writer under the database turn subject to `target` (for a target that names a
    /// tenure, verifying that the held seat and observed head still belong to its epoch and segment).
    pub async fn move_writer_for(
        &self, db: Db, target: MoveFenceTarget, budget: &DispatchBudget,
    ) -> Result<Option<Handed>> {
        let tenancy = self.residency.tenancy(db);
        let _turn = budget.run(tenancy.lock_turn()).await.ok_or_else(dispatch_unavailable)?;
        if self.settle_incident(db, &tenancy).await? {
            return Err(quarantined_during("move"));
        }
        self.heads.fence_for_move(db, target).await
    }

    /// Releases the writer this node holds of `db`, under the turn: a serving region that could not start leaves
    /// the head `Open{me}` with no writer here, which the next wake seals onward.
    pub async fn release(&self, db: Db) {
        let tenancy = self.residency.tenancy(db);
        {
            let _turn = tenancy.lock_turn().await;
            self.release_locked(db, &tenancy).await;
        }

    }

    /// Releases `expected` under the turn if it is still the held seat, whatever its head says now. Answers whether it
    /// was.
    pub async fn release_seat(
        &self, db: Db, expected: &std::sync::Arc<crate::seat::Seat>, budget: &DispatchBudget,
    ) -> Result<bool> {
        let tenancy = self.residency.tenancy(db);
        let _turn = budget.run(tenancy.lock_turn()).await.ok_or_else(dispatch_unavailable)?;
        if !turn_step::still_holds(tenancy.held().map(|seated| std::sync::Arc::ptr_eq(&seated.seat, expected))) {
            return Ok(false);
        }
        self.release_locked(db, &tenancy).await;
        Ok(true)
    }

    /// Releases the held writer and records what it reported. A report that cannot be recorded now stays owed on the
    /// tenancy, which refuses the next seat until it is.
    pub(super) async fn release_locked(&self, db: Db, tenancy: &Tenancy) {
        self.heads.release(db).await;
        if let Err(error) = self.settle_incident(db, tenancy).await {
            tracing::error!(target: "rtdb::incident", %db, code = %error.code.name, "A released writer's equivocation is not recorded yet");
        }
    }

    /// Releases the writer this node holds of `db` if the head left its tenure, under the turn: a request found the
    /// held writer and the head disagreeing. A writer the turn finds in its tenure stays.
    pub async fn release_stale(&self, db: Db, budget: &DispatchBudget) -> Result<()> {
        let tenancy = self.residency.tenancy(db);
        let _turn = budget.run(tenancy.lock_turn()).await.ok_or_else(dispatch_unavailable)?;
        self.settle_incident(db, &tenancy).await?;
        self.heads.run_hygiene(db).await?;
        self.settle_incident(db, &tenancy).await.map(drop)
    }

    /// Where `db`'s head leaves this node, read without the turn: `None` when it does not exist.
    pub async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        self.heads.locate(db).await
    }

    /// The wake, under the turn. A refusal is noted, also one before the seal. Only a wake that ends with a writer here
    /// ends a series of refusals: a seated writer can still be released, and a redirect opens nothing.
    pub(super) async fn wake_locked(
        &self, db: Db, tenancy: &Tenancy, basis: &WakeBasis, kind: SeatKind, handed: Option<Handed>,
    ) -> Result<Outcome<Db, Pool>> {
        let woken = self.wake_from_head(db, tenancy, basis, kind, handed).await;
        match turn_step::note_of(woken.is_err(), matches!(woken, Ok(Outcome::Writing { .. }))) {
            Note::Opened => self.heads.woken(db, None),
            Note::Refused => self.heads.woken(db, woken.as_ref().err()),
            Note::Nothing => {}
        }
        woken
    }

    /// The run [`wake_run`] says what comes next, and [`Self::wake_act`] carries it out. The look of a refused seat lives as
    /// long as the attempts of this wake.
    async fn wake_from_head(
        &self, db: Db, tenancy: &Tenancy, basis: &WakeBasis, kind: SeatKind, handed: Option<Handed>,
    ) -> Result<Outcome<Db, Pool>> {
        let first = lent(wake_run::begin(handed.is_some(), WAKE_ATTEMPTS, decide::SILENCE_WAITS), KeptLook::default());
        let Ok((end, _)) = drive(first, |(act, mut kept): (_, KeptLook)| async move {
            let told = self.wake_act(db, tenancy, basis, kind, handed, act, &mut kept).await;
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), kept))
        }).await;
        match end {
            Ok(End::Writing) => Ok(Outcome::Writing { db }),
            Ok(End::Gone) => Ok(Outcome::Gone),
            Ok(End::Answer(outcome)) => Ok(outcome),
            Err(unfinished) => Err(wake_unfinished(db, unfinished)),
        }
    }

    /// Carries out one act of a wake. An error says nothing of whether a write landed.
    #[allow(clippy::too_many_arguments)]
    async fn wake_act(
        &self, db: Db, tenancy: &Tenancy, basis: &WakeBasis, kind: SeatKind, handed: Option<Handed>,
        act: WakeAct, kept: &mut KeptLook,
    ) -> Result<WakeTold> {
        match act {
            Act::Keep | Act::Resume => self.retain_writer(db, tenancy, basis, handed, act).await,
            Act::Wait(wait) => Ok(self.wait_for_seat(wait).await),
            Act::Quarantine(report) => {
                self.record_equivocation_quarantine(db, tenancy, &report).await?;
                Ok(Told::Quarantined)
            }
            Act::Report(Seated { kind, writer_epoch, lsn }) => {
                self.tell_seat(db, kind, writer_epoch, lsn).await?;
                Ok(Told::Reported)
            }
            Act::Release => {
                self.release_locked(db, tenancy).await;
                Ok(Told::Released)
            }
            Act::Tidy => {
                self.heads.run_hygiene(db).await?;
                Ok(Told::Tidied)
            }
            _ => self.wake_head(db, tenancy, basis, kind, handed, act, kept).await,
        }
    }

    async fn wait_for_seat(&self, wait: Duration) -> WakeTold {
        self.monotonic.sleep(wait).await;
        Told::Waited
    }

    async fn retain_writer(
        &self, db: Db, tenancy: &Tenancy, basis: &WakeBasis, handed: Option<Handed>, act: WakeAct,
    ) -> Result<WakeTold> {
        let drops_withdrawn = turn_step::drops_withdrawn(matches!(basis, WakeBasis::Ordinary), handed.is_some());
        if let Act::Resume = act {
            return match self.finish_left_resume(db, tenancy).await {
                Ok(()) => Ok(Told::Resumed { kept: keeps_writer(tenancy, drops_withdrawn) }),
                Err(error) if error.has_detail(public::HEAD_MOVED) => Ok(Told::Moved(error)),
                Err(error) => Err(error),
            };
        }
        self.settle_incident(db, tenancy).await?;
        if keeps_writer(tenancy, drops_withdrawn) {
            // A writer whose tenure the head left is released, and the wake goes on from the head.
            self.heads.run_hygiene(db).await?;
        }
        if !keeps_writer(tenancy, drops_withdrawn) { return Ok(Told::Vacant); }
        let (_, _, standing) = self.heads.read_standing(db).await?;
        Ok(Told::Kept { resuming: standing.is_resuming() })
    }

    #[allow(clippy::too_many_arguments)]
    async fn wake_head(
        &self, db: Db, tenancy: &Tenancy, basis: &WakeBasis, kind: SeatKind, handed: Option<Handed>,
        act: WakeAct, kept: &mut KeptLook,
    ) -> Result<WakeTold> {
        let permit = handed.map_or_else(|| basis.permit(), |handed| {
            Permit::Handed { version: handed.version, writer: handed.last_writer }
        });
        Ok(match act {
            Act::Restore => {
                self.heads.settle_standing_restore(db).await?;
                Told::Restored
            }
            Act::Look => {
                return self.look_for_wake(db, tenancy, handed, permit).await;
            }
            Act::Admit => {
                let (_, _, standing) = self.heads.read_standing(db).await?;
                Told::Standing { resuming: standing.is_resuming(), standing }
            }
            Act::Seat { head: (version, place), standing, waits } => {
                seat_grant(&standing, kind, &self.pool, &self.cell)?;
                // The seat opens what the standing admits: an erasure wake of a serving database seats a serving writer.
                let seated = seat_kind(&standing);
                let seat = SealOp::Seat {
                    expected_version: wake_w50_step::seat_version(version, handed.map(|handed| handed.version)),
                    permit,
                    writer_epoch: standing_floor(&standing),
                    next_standing: standing,
                };
                return self.apply_wake_seat(db, seat, kept, seated, place, waits).await;
            }
            Act::Keep | Act::Resume | Act::Wait(_) | Act::Quarantine(_) | Act::Report(_) | Act::Release | Act::Tidy =>
                unreachable!("handled by wake_act"),
        })
    }

    async fn look_for_wake(&self, db: Db, tenancy: &Tenancy, handed: Option<Handed>, permit: Permit) -> Result<WakeTold> {
        // An attempt whose writer opened, equivocated and then lost its seat left its report here.
        self.settle_incident(db, tenancy).await?;
        let Some((version, place)) = self.heads.locate(db).await? else {
            let under_way = matches!(head_evidence::headless(&self.records, &self.cell, db).await?, NameGone::UnderWay);
            return Ok(Told::Head(Looked::Missing { under_way }));
        };
        // The seat judges a handed predecessor alone, against the head it seals over.
        if handed.is_none() && let Wake::Answer(outcome) = decide::wake(&place, version, permit) {
            return Ok(Told::Head(Looked::Answer(outcome)));
        }
        Ok(Told::Head(Looked::Open((version, place))))
    }

    async fn apply_wake_seat(
        &self, db: Db, seat: SealOp, kept: &mut KeptLook, seated: SeatKind, place: Place, waits: usize,
    ) -> Result<WakeTold> {
        Ok(match self.heads.apply_seal_again(db, seat, kept).await {
            Ok(SealOutcome::Sealed { lsn, writer_epoch, .. }) => Told::Seated(Seated { kind: seated, writer_epoch, lsn }),
            Ok(SealOutcome::Equivocated(report)) => Told::Equivocated(report),
            Err(error) if error.has_detail(public::HEAD_MOVED) => Told::Moved(error),
            Err(error) => match decide::wake_refused(&error, &place, turn_step::waits_spent(decide::SILENCE_WAITS, waits)) {
                WakeRefused::Again => Told::Again,
                WakeRefused::Wait(wait) => Told::Wait(wait, error),
                WakeRefused::Answer(outcome) => Told::Answer(outcome),
                WakeRefused::Fail => return Err(error),
            },
        })
    }

    /// The seat report: the exact report of the seal that seated the writer. It is ranked at the writer epoch, as that writer's
    /// own reports are ([`ReportPosition`]): the standing the seat committed may already have moved the head past the epoch.
    async fn tell_seat(&self, db: Db, kind: SeatKind, writer_epoch: u64, lsn: u64) -> Result<()> {
        let disposition = match kind {
            SeatKind::Serving => Disposition::Serving,
            SeatKind::Erasure => Disposition::Parked,
        };
        let set = self.heads.derive(db, disposition).await?;
        self.due_reporter.report(db.0, ReportPosition::sealed(writer_epoch, Lsn(lsn)), &set).await
    }

    /// [`Self::tell_seat`] outside a wake. A writer whose report did not land is released, so none serves before its report.
    async fn report_seat(&self, db: Db, tenancy: &Tenancy, kind: SeatKind, writer_epoch: u64, lsn: u64) -> Result<()> {
        let reported = self.tell_seat(db, kind, writer_epoch, lsn).await;
        if reported.is_err() {
            self.release_locked(db, tenancy).await;
        }
        reported
    }
}

/// A seat that a wake sealed, as its report names it.
struct Seated {
    kind: SeatKind,
    writer_epoch: u64,
    lsn: u64,
}

/// The version of a head that is parked.
fn parked_version(located: Option<(u64, Place)>) -> Option<u64> {
    match located {
        Some((version, Place::Parked { .. })) => Some(version),
        _ => None,
    }
}

fn wake_unfinished(db: Db, unfinished: Unfinished<Anomaly>) -> Anomaly {
    match unfinished {
        Unfinished::UnderWay => under_way(db),
        Unfinished::Contended =>
            Anomaly::from_code(rtdb_cell_registers::errors::WAKE_CONTENDED, format!("{db}'s head kept moving; retry")),
        Unfinished::Quarantined => Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED,
            format!("{db}'s writer equivocated while seating; database quarantined")),
        Unfinished::Unreported(error) | Unfinished::Failed(error) => error,
        Unfinished::Unsettled => Anomaly::from_code(rtdb_cell_registers::standing::errors::STANDING_STATE,
            format!("A step of {db}'s wake answered another one")),
    }
}

/// Whether a wake keeps the writer this node holds: one that `drops_withdrawn` drops a writer storage withdrew on
/// its own (an adapter handoff whose successor never sealed) and seals the head onward.
fn keeps_writer(tenancy: &Tenancy, drops_withdrawn: bool) -> bool {
    tenancy.held().is_some_and(|seated| decide::keeps_writer(drops_withdrawn, crate::residency::occupancy(&seated.seat) == rtdb_writer::SeatOccupancy::HandedOff))
}
