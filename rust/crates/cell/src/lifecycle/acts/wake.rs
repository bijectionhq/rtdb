//! The residency acts [`LifecycleActs`] runs under a database's single turn: the wake that seats this node's
//! writer, the successor's half of an adapter handoff, and the writer's roll (Pass C §3.2, §3.4, T18).
//!
//! A wake keeps the writer this node holds, admits itself against [`Residency`](crate::residency::Residency)'s
//! bounds, takes the turn, reads where the head is and seats `Hot{me}` under the grant the committed `Standing`
//! admits. The seat report is the exact report of that seal: it lands before the wake answers, so before the
//! agent starts the serving region (the view, sources and jobs) over the seated writer. A wake whose exact report
//! fails releases the writer it seated: no writer serves before its report.

use logkeeper_contract::{Head, KeyDigest};
use rtdb_store::register::Db;
use rtdb_value::coord::Lsn;
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result};

use super::{LifecycleActs, SealOp, SealOutcome};
use crate::decide::{self, Outcome, Place, Wake};
use crate::due::{Disposition, ReportPosition};
use crate::lifecycle::seats::{Reopening, Rolled, SeatKind, Seats, seat_grant, seat_kind, standing_floor};
use crate::residency::Tenancy;

/// How many times a wake reads the head again after another seal moved it.
const WAKE_ATTEMPTS: usize = 4;

/// The pinned head an adapter handoff left: `Hot{last_writer}` at `handed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handed {
    pub version: u64,
    pub last_writer: KeyDigest,
}

impl LifecycleActs {
    /// Seats this node's writer of `db` for `kind`, or answers where the request goes instead. A `failover`
    /// (a takeover, the `awake` timer) seals a head another node writes; otherwise that node is the answer.
    pub async fn wake(&self, db: Db, failover: bool, kind: SeatKind) -> Result<Outcome> {
        let tenancy = self.residency.tenancy(db);
        if keeps_writer(&tenancy, failover) {
            return Ok(Outcome::Writing { db });
        }
        let _permit = self.residency.admit_wake(db)?;
        let _turn = tenancy.lock_turn().await;
        self.wake_locked(db, &tenancy, failover, kind, None).await
    }

    /// The successor's half of an adapter handoff: the old writer withdrew at `handed`, so this node seals the
    /// head with `handed` as the expected version, and no other seal lands between the two. A head that is no
    /// longer the handed-off one, or a seal another seal beat, follows the head as an ordinary wake does.
    pub async fn handoff(&self, db: Db, handed: Handed) -> Result<Outcome> {
        let tenancy = self.residency.tenancy(db);
        if tenancy.held().is_some() {
            return Ok(Outcome::Writing { db });
        }
        let _permit = self.residency.admit_wake(db)?;
        let _turn = tenancy.lock_turn().await;
        self.wake_locked(db, &tenancy, false, SeatKind::Serving, Some(handed)).await
    }

    /// The writer's roll, under the turn: checked on every writer tick and after an append error. A teardown holds
    /// what `reopening` returns until the fresh writer is seated.
    pub async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        self.heads.roll(db, reopening).await
    }

    /// The old writer's half of a planned move to the node whose writer key is `to`, under the turn: this node's
    /// writer fences its own segment and is released, and the request goes to `to`, which seals the head to itself.
    /// A database this node does not write answers `Done`.
    pub async fn move_writer(&self, db: Db, to: KeyDigest) -> Result<Outcome> {
        let tenancy = self.residency.tenancy(db);
        let moved = {
            let _turn = tenancy.lock_turn().await;
            self.heads.fence_for_move(db).await
        };
        self.residency.prune_if_released(db);
        Ok(if moved? { Outcome::Redirect { writer: to } } else { Outcome::Done })
    }

    /// Fences the departing escrow epoch through the ordinary move path and requests a wake where needed.
    pub(crate) async fn fence_escrow_issuer(&self, seats: &Seats, db: Db, expected_epoch: u64) -> Result<bool> {
        let tenancy = self.residency.tenancy(db);
        let _turn = tenancy.lock_turn().await;
        let current = seats.observe(db).await?.ok_or_else(rtdb_log::no_writer)?;
        let epoch = current.writer_epoch;
        if !self.records.issuer_rotation_pending(&self.cell, db, expected_epoch).await? { return Ok(false); }
        match current.head.value {
            Head::Hot { .. } if epoch == expected_epoch => {
                seats.fence_for_move(db).await?;
                Ok(true)
            }
            Head::Cold(_) if epoch >= expected_epoch => Ok(true),
            Head::Hot { .. } if epoch > expected_epoch => Ok(false),
            _ => Err(Anomaly::from_code(Kind::Conflict(ConflictKind::WriterEpochStale).code(),
                "The departing issuer epoch is no longer available for a handoff")),
        }
    }

    /// Releases the writer this node holds of `db`, under the turn: a serving region that could not start leaves
    /// the head `Hot{me}` with no writer here, which the next wake seals onward.
    pub async fn release(&self, db: Db) {
        let tenancy = self.residency.tenancy(db);
        {
            let _turn = tenancy.lock_turn().await;
            self.heads.release(db).await;
        }
        self.residency.prune_if_released(db);
    }

    /// Where `db`'s head leaves this node, read without the turn: `None` when it does not exist.
    pub async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        self.heads.locate(db).await
    }

    pub(super) async fn wake_locked(
        &self, db: Db, tenancy: &Tenancy, failover: bool, kind: SeatKind, mut handed: Option<Handed>,
    ) -> Result<Outcome> {
        if keeps_writer(tenancy, failover) {
            return Ok(Outcome::Writing { db });
        }
        for _ in 0..WAKE_ATTEMPTS {
            let Some((version, place)) = self.heads.locate(db).await? else { return Ok(Outcome::Gone) };
            let pinned = handed.take().filter(|handed| {
                handed.version == version && matches!(place, Place::Writer(writer) if writer == handed.last_writer)
            });
            if pinned.is_none()
                && let Wake::Answer(outcome) = decide::wake(&place, failover)
            {
                return Ok(outcome);
            }
            let (_, _, standing) = self.heads.read_standing(db).await?;
            seat_grant(&standing, kind)?;
            // The seat opens what the standing admits: an erasure wake of a serving database seats a serving writer.
            let seated = seat_kind(&standing);
            let seat = SealOp::Seat {
                expected_version: version,
                writer_epoch: standing_floor(&standing),
                next_standing: standing,
            };
            let outcome = match self.heads.apply_seal(db, seat).await {
                Ok(outcome) => outcome,
                Err(error) if error.is(&Kind::Conflict(ConflictKind::HeadMoved)) => continue,
                Err(error) if error.is_not_here() => match place {
                    // The writer is alive (S1): its keepers refused the fence.
                    Place::Writer(writer) => return Ok(Outcome::Redirect { writer }),
                    _ => continue,
                },
                Err(error) => return Err(error),
            };
            let (version, lsn) = match outcome {
                SealOutcome::Sealed { version, lsn, .. } => (version, lsn),
                SealOutcome::Equivocated(report) => {
                    self.record_equivocation_quarantine(db, tenancy, &report).await?;
                    return Err(Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("{db}'s writer equivocated while seating; database quarantined")));
                }
            };
            self.report_seat(db, seated, version, lsn).await?;
            self.heads.run_hygiene(db).await?;
            return Ok(Outcome::Writing { db });
        }
        Err(Anomaly::from_code(crate::errors::WAKE_CONTENDED, format!("{db}'s head kept moving; retry")))
    }

    /// The seat report: the exact report of the seal that seated the writer. A writer whose report did not land
    /// is released, so none serves before its report.
    async fn report_seat(&self, db: Db, kind: SeatKind, version: u64, lsn: u64) -> Result<()> {
        let disposition = match kind {
            SeatKind::Serving => Disposition::Serving,
            SeatKind::Erasure => Disposition::Parked,
        };
        let reported = match self.heads.derive(db, disposition).await {
            Ok(set) => self.due_reporter.report(db.0, ReportPosition::sealed(version, Lsn(lsn)), &set).await,
            Err(error) => Err(error),
        };
        if reported.is_err() {
            self.heads.release(db).await;
        }
        reported
    }
}

/// Whether a wake keeps the writer this node holds: a `failover` drops one storage withdrew on its own (an
/// adapter handoff whose successor never sealed) and seals the head onward.
fn keeps_writer(tenancy: &Tenancy, failover: bool) -> bool {
    tenancy.held().is_some_and(|seated| decide::keeps_writer(failover, seated.seat.writer().status().handed_off))
}
