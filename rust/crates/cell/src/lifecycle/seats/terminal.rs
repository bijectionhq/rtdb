//! Terminal successor and split child verification on [`Seats`] before sealing `End{Terminal}` or `End{Split}`.

use logkeeper_contract::{EndCause, Head, Refusal};
use rtdb_log::log_error;
use rtdb_value::coord::TerminalCut;
use rtdb_store::register::Db;
use rtdb_unit_store::crypt::lineage::ChildBirth;
use rtdb_value::error::{Anomaly, Result};

use super::{Seats, head_moved};
use crate::decide::{self, SuccessorFork};
use crate::records::TerminalSealEvidenceRecord;

impl Seats {
    /// Checks the same Cold head the terminal seal expects, including heads parked by earlier writers.
    pub(in crate::lifecycle) async fn require_parked_home_history(&self, db: Db, version: u64) -> Result<()> {
        let log = self.log(db);
        let head = log.head().await.map_err(log_error)?;
        if head.version.0 != version || !matches!(&head.value, Head::Cold(_)) {
            return Err(head_moved(db, "the terminal seal's parked head changed"));
        }
        let reader = self.databases.opener().recorded_reader_at_head(log, head).await?;
        let folded = reader.applied_head().await?;
        if !folded.meta.shard_placement().held_by_home() || !folded.catalog().shard_roots().is_empty() {
            return Err(Anomaly::from_code(rtdb_database::errors::BASIS_UNRETAINED,
                "Terminal sealing requires a parked head whose full shard history is held by home"));
        }
        Ok(())
    }

    /// Verifies that the successor or ordered filtered split children named in `evidence` were
    /// directly forked from `db` (or `evidence.split_source`) at the exact cut and filter digests.
    pub async fn verify_terminal_children(
        &self,
        db: Db,
        evidence: &TerminalSealEvidenceRecord,
        pools: &dyn crate::PoolLogs,
    ) -> Result<()> {
        let recorded = self.cut_time(db, evidence.cut_position).await?;
        if !decide::expected_time_holds(evidence.cut_time_micros, recorded) {
            return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s cut time does not match expected time")));
        }
        if !evidence.is_split() {
            let successor = Db(evidence.successor);
            let buffers = self.databases.opener().buffers();
            let birth = rtdb_unit_store::crypt::lineage::child_birth(
                buffers.object_store().as_ref(),
                db.0,
                successor.0,
            )
            .await?;
            let expected = TerminalCut { position: evidence.cut_position, time_micros: evidence.cut_time_micros };
            return match decide::successor_fork(birth, &expected) {
                SuccessorFork::At => Ok(()),
                SuccessorFork::NotAt { .. } => Err(Anomaly::from_code(crate::errors::NOT_FORKED_AT, format!("{successor} is not a direct fork of {db} at cut {}", expected.position))),
                SuccessorFork::Unrecorded => Err(decide::successor_unrecorded(successor)),
            };
        }

        evidence.validate_split()?;
        let (source_db, source_cut) = evidence.split_source.map_or(
            (db, TerminalCut { position: evidence.cut_position, time_micros: evidence.cut_time_micros }),
            |source| (source.database, source.cut),
        );
        let buffers = self.databases.opener().buffers();

        for (child, filter_digest) in &evidence.split_children {
            let not_reserved = || {
                Anomaly::from_code(crate::errors::SPLIT_CHILD_NOT_RESERVED, format!("Split child {child} is not a live reserved fork of {source_db}"))
            };
            let Some(named) = self.records.binding(&self.cell, *child).await? else {
                return Err(not_reserved());
            };
            let child_pool = named
                .birth.fork_reservation_pool.clone()
                .or_else(|| named.birth.provisioned.as_ref().map(|reservation| reservation.pool.clone()))
                .unwrap_or_else(|| self.pool.clone());
            let child_log = pools.of(&child_pool)?.database(child.0);
            let head = match child_log.head().await {
                Ok(head) => {
                    rtdb_log::checked_head(&child_log, &head.value)?;
                    if matches!(&head.value, Head::End { cause, .. } if !matches!(cause, EndCause::Moved { .. })) {
                        return Err(not_reserved());
                    }
                    head
                }
                Err(Refusal::NotFound) => return Err(not_reserved()),
                Err(error) => return Err(log_error(error)),
            };
            if !matches!(
                rtdb_unit_store::crypt::lineage::child_birth(buffers.object_store().as_ref(), source_db.0, child.0).await?,
                ChildBirth::Forked { .. }
            ) {
                return Err(not_reserved());
            }
            let birth = child_log
                .fork_birth_evidence(&head.value)
                .await?
                .ok_or_else(|| {
                    Anomaly::from_code(crate::errors::FORK_BIRTH_PENDING, "The reserved split child's signed birth is unavailable")
                })?;
            let birth = birth.forked().ok_or_else(rtdb_log::seal_pack::malformed)?;
            let point = birth.branch().ok_or_else(rtdb_log::seal_pack::malformed)?;
            if point.cut.basis.database.0 != source_db.0.into_bytes() || birth.child().0 != child.0.into_bytes() {
                return Err(not_reserved());
            }
            if point.cut.basis.version.0 != source_cut.position || point.time_micros() != source_cut.time_micros {
                return Err(Anomaly::from_code(crate::errors::SPLIT_CHILD_WRONG_CUT, format!("Split child {child} was not forked at source cut {}", source_cut.position)));
            }
            if point.filter.map(|digest| digest.0) != Some(*filter_digest) {
                return Err(Anomaly::from_code(crate::errors::SPLIT_CHILD_WRONG_FILTER, format!("Split child {child}'s signed filter digest does not match the split decision")));
            }
        }
        Ok(())
    }
}
