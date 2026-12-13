//! The node's [`HeadAuthority`]: the head-register half [`PoolHeads`] composed with the writer-bound half
//! [`Seats`] (Pass C §3.2, §4 `seam` row: "one injected storage port stays").
//!
//! Each [`SealOp`] goes to the half that owns it. A seal that ends or restores a head this node holds `Hot`
//! parks it first through [`Seats`], then seals from the parked version, so an `End` or a restore always seals a
//! `Cold` head; a `Standing` the seal carries is then committed by the annex CAS on the head it left.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_effects::Monotonic;
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use rtdb_format::census::CensusRegister;

use super::acts::{BirthPlan, Born, HeadAuthority, PreparedFork, SealOp, SealOutcome, VerifiedDiscardBirth, WriterSeat};
use super::desk::HeadView;
use super::restore_points::RestorePoints;
use rtdb_value::coord::{Lsn, TerminalCut, Version, WriterEpoch};
use super::pool_heads::{PoolHeads, RetireOutcome};
use super::seats::{Reopening, Rolled, Seats};
use crate::PoolLogs;
use crate::decide::Place;
use crate::due::{Disposition, DueSet, EndDisposition, ReportPosition};
use crate::records::{
    ForkDiscard, ForkDiscardTarget, MoveGuard, QuarantineEvidenceRecord, RestoreReceipt, TerminalSealEvidenceRecord,
};
use crate::standing::{Standing, TerminalDecision};

/// The node's one injected head port: [`PoolHeads`] and [`Seats`].
pub struct NodeHeads {
    heads: PoolHeads,
    seats: Arc<Seats>,
    pools: Arc<dyn PoolLogs>,
    monotonic: Arc<dyn Monotonic>,
}

impl NodeHeads {
    pub fn new(heads: PoolHeads, seats: Arc<Seats>, pools: Arc<dyn PoolLogs>, monotonic: Arc<dyn Monotonic>) -> Self {
        Self { heads, seats, pools, monotonic }
    }

    pub fn seats(&self) -> &Arc<Seats> { &self.seats }

    /// The version of `db`'s head once any `Hot{me}` head this node holds is parked: a seal that ends or
    /// restores always seals a `Cold` head. A head another node writes is not this node's to seal.
    async fn parked_version(&self, db: Db, expected_version: u64) -> Result<u64> {
        match self.seats.locate(db).await? {
            Some((version, Place::Here)) if version == expected_version => Ok(self.seats.park(db).await?.version.0),
            Some((_, Place::Writer(_))) => Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db}: another node writes it; its writer acts on it"))),
            _ => Ok(expected_version),
        }
    }

    /// Commits `next` on the head a seal left at `outcome`, unless it already carries it.
    async fn with_standing(&self, db: Db, outcome: SealOutcome, next: &Standing) -> Result<SealOutcome> {
        let SealOutcome::Sealed { version, .. } = outcome else { return Ok(outcome) };
        let (_, _, current) = self.heads.read_standing(db).await?;
        if current == *next {
            return Ok(outcome);
        }
        self.heads.commit_standing(db, version, next).await
    }
}

#[async_trait]
impl HeadAuthority for NodeHeads {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        self.heads.read_standing(db).await
    }

    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<(Version, WriterEpoch)> {
        self.seats.restore_frontier(db, expected).await
    }

    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        self.seats.locate(db).await
    }

    async fn apply_seal(&self, db: Db, op: SealOp) -> Result<SealOutcome> {
        match op {
            SealOp::CommitStanding { expected_version, next_standing } => {
                self.heads.commit_standing(db, expected_version, &next_standing).await
            }
            SealOp::Seat { expected_version, writer_epoch, next_standing } => {
                self.seats.seat(db, expected_version, writer_epoch, &next_standing).await
            }
            SealOp::Park { expected_version, next_standing } => {
                let parked = match self.seats.locate(db).await? {
                    Some((version, Place::Here)) if version == expected_version => self.seats.park(db).await?,
                    Some((version, _)) => {
                        return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}: a park expected version {expected_version} of a head this node writes, found {version}")));
                    }
                    None => return Err(Anomaly::from_code(crate::errors::UNKNOWN_DATABASE, format!("{db} does not exist"))),
                };
                let outcome = SealOutcome::Sealed {
                    version: parked.version.0,
                    lsn: parked.value.recorded().0,
                    writer_epoch: self.heads.read(db).await?.map_or(0, |committed| committed.writer_epoch),
                };
                self.with_standing(db, outcome, &next_standing).await
            }
            SealOp::Suspend { expected_version, identity } => {
                let parked = self.seats.park_suspended(db, expected_version, identity).await?;
                Ok(SealOutcome::Sealed {
                    version: parked.version.0,
                    lsn: parked.value.recorded().0,
                    writer_epoch: self.heads.read(db).await?.map_or(0, |committed| committed.writer_epoch),
                })
            }
            SealOp::End { expected_version, decision } => {
                // §2.10-H.19 U7: an End waits, retryably, while an instance its database issued stands; a loss is declared over a
                // writer that is gone, and its successor carries the issuer on.
                if !matches!(decision, TerminalDecision::Lost { .. }) {
                    self.seats.require_hold_drained(db).await?;
                }
                let version = match &decision {
                    TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. } => expected_version,
                    _ => self.parked_version(db, expected_version).await?,
                };
                // A held head parks first: the end seals at the position the park recorded.
                let decision = if version == expected_version {
                    decision
                } else {
                    let (_, position, _) = self.heads.read_standing(db).await?;
                    retarget(decision, position)
                };
                if matches!(&decision, TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. }) {
                    self.seats.require_parked_home_history(db, version).await?;
                }
                if matches!(decision, TerminalDecision::Dropped { .. }) {
                    let due = self.seats.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
                    self.seats.report_due(db, ReportPosition::cover(version + 1), &due).await?;
                    let ended = self.heads.end_parked(db, version, &decision).await?;
                    if let SealOutcome::Sealed { version, lsn, .. } = ended {
                        self.seats.report_due(db, ReportPosition::sealed(version, Lsn(lsn)), &due).await?;
                    }
                    Ok(ended)
                } else {
                    self.heads.end_parked(db, version, &decision).await
                }
            }
            SealOp::Restore { expected_version, target_position, next_standing, retry_digest, kept, custody_edep } => {
                let version = self.parked_version(db, expected_version).await?;
                let restored = self.seats.restore(db, version, target_position, retry_digest, kept, custody_edep).await?;
                self.with_standing(db, restored, &next_standing).await
            }
            SealOp::PrepareMove { expected_version, to_pool } => {
                self.seats.require_hold_drained(db).await?;
                let version = self.parked_version(db, expected_version).await?;
                self.seats.prepare_pool_move(db, version, &to_pool, Arc::clone(&self.pools)).await
            }
            SealOp::Adopt { expected_version, from_pool, next_standing, authority } => {
                let adopted = self.seats.adopt(db, expected_version, &from_pool, &authority, Arc::clone(&self.pools)).await?;
                self.with_standing(db, adopted, &next_standing).await
            }
            SealOp::DeclareLost { expected_version, successor, evidence, .. } => {
                self.seats.declare_lost(db, expected_version, successor, &evidence).await
            }
        }
    }

    async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        self.seats.roll(db, reopening).await
    }

    async fn birth(&self, db: Db, plan: BirthPlan) -> Result<Born> {
        self.seats.birth(db, &plan).await
    }

    async fn prepare_fork(&self, child: Db, fork: PreparedFork) -> Result<Born> {
        self.seats.prepare_fork(child, &fork).await
    }

    async fn require_unclaimed(&self, db: Db) -> Result<()> {
        self.seats.require_unclaimed(db).await
    }

    async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet> {
        self.seats.derive(db, disposition).await
    }

    async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64> {
        self.seats.append_history_window(db, window).await
    }

    async fn edit_census_register(&self, db: Db, declaration: CensusRegister) -> Result<()> {
        self.seats.edit_census_register(db, declaration).await
    }


    async fn restore_points(&self, db: Db) -> Result<RestorePoints> {
        self.seats.restore_points(db).await
    }

    async fn head_view(&self, db: Db) -> Result<Option<HeadView>> {
        Ok(self.heads.read(db).await?.map(|committed| HeadView {
            version: committed.version(),
            position: committed.position(),
            time_micros: committed.time_micros,
            writer_epoch: committed.writer_epoch,
            standing: committed.standing,
        }))
    }

    async fn verify_fork_log_cut(&self, parent: Db, cut: rtdb_value::coord::TerminalCut, seal: &[u8]) -> Result<()> {
        self.seats.verify_fork_log_cut(parent, cut, seal).await
    }

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        self.seats.fork_birth(child).await
    }

    async fn fork_time(&self) -> Result<(i64, i64)> {
        self.seats.fork_time().await
    }

    async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        self.seats.resolve_restore_time(db, as_of_micros).await
    }

    async fn verify_quarantine_bound(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64> {
        self.seats.verify_quarantine_bound(db, evidence, seal).await
    }

    async fn install_quarantine_successor(
        &self,
        db: Db,
        evidence: &QuarantineEvidenceRecord,
        seal: &[u8],
        verified_through: u64,
    ) -> Result<()> {
        self.seats.install_quarantine_successor(db, evidence, seal, verified_through).await
    }

    async fn prepare_terminal_seal(&self, db: Db, expected_version: u64, evidence: &TerminalSealEvidenceRecord) -> Result<u64> {
        self.seats.require_hold_drained(db).await?;
        self.seats.verify_terminal_children(db, expected_version, evidence, self.pools.as_ref()).await?;
        let version = self.parked_version(db, expected_version).await?;
        if version != expected_version {
            self.seats.verify_terminal_children(db, version, evidence, self.pools.as_ref()).await?;
        }
        Ok(version)
    }

    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        self.seats.recorded_restore(db, retry_digest).await
    }

    async fn verify_discard_birth(&self, child: Db, target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        self.seats.verify_discard_birth(child, target).await
    }

    async fn retire_unborn(&self, child: Db, order: ForkDiscard, expected_feed_key: &[u8]) -> Result<RetireOutcome> {
        self.heads.retire_unborn(child, order, expected_feed_key).await
    }

    /// A declared loss can seal without a fence quorum: one quiet window from the keepers' required limits
    /// outlasts any segment lease started before the operator's evidence of termination.
    async fn await_quiet(&self, _db: Db) -> Result<()> {
        let quiet = self.heads.quiet_window()?;
        self.monotonic.sleep(quiet.duration()).await;
        Ok(())
    }

    async fn moved_standing(&self, db: Db, from_pool: &Pool) -> Result<(u64, u64, Standing)> {
        self.heads.moved_standing(db, from_pool).await
    }

    async fn retire_moved_dues(&self, guard: &MoveGuard<'_>) -> Result<()> {
        self.seats.retire_moved_dues(guard, &self.pools.of(guard.to).await?).await
    }

    async fn run_hygiene(&self, db: Db) -> Result<()> {
        self.seats.hygiene(db).await
    }

    async fn release(&self, db: Db) {
        self.seats.release(db).await;
    }

    async fn fence_for_move(&self, db: Db) -> Result<bool> {
        self.seats.fence_for_move(db).await
    }
}

/// `decision` at the `end_position` a park recorded, for an end planned against the `Hot` head it replaced.
fn retarget(decision: TerminalDecision, end_position: u64) -> TerminalDecision {
    match decision {
        TerminalDecision::Dropped { .. } => TerminalDecision::Dropped { end_position },
        TerminalDecision::Sealed { successor, capture_digest, evidence_digest, .. } => {
            TerminalDecision::Sealed { successor, capture_digest, end_position, evidence_digest }
        }
        TerminalDecision::Split { children, evidence_digest, .. } => {
            TerminalDecision::Split { children, end_position, evidence_digest }
        }
        TerminalDecision::Moved { to_pool, .. } => TerminalDecision::Moved { to_pool, end_position },
        TerminalDecision::Lost { successor, .. } => TerminalDecision::Lost { successor, end_position },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_end_planned_against_a_held_head_seals_at_the_position_its_park_recorded() {
        assert_eq!(
            retarget(TerminalDecision::Dropped { end_position: 4 }, 9),
            TerminalDecision::Dropped { end_position: 9 }
        );
        assert_eq!(
            retarget(TerminalDecision::Moved { to_pool: "p2".into(), end_position: 4 }, 9),
            TerminalDecision::Moved { to_pool: "p2".into(), end_position: 9 }
        );
        let sealed = TerminalDecision::Sealed {
            successor: uuid::Uuid::from_u128(2), capture_digest: [1; 32], end_position: 4, evidence_digest: [3; 32],
        };
        assert_eq!(
            retarget(sealed, 9),
            TerminalDecision::Sealed {
                successor: uuid::Uuid::from_u128(2), capture_digest: [1; 32], end_position: 9, evidence_digest: [3; 32],
            }
        );
    }
}
