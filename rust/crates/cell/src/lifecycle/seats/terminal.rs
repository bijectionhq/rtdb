//! Terminal successor and split child verification on [`Seats`] before sealing `End{Terminal}` or `End{Split}`.

use logkeeper_contract::{Head, Lsn, Refusal};
use rtdb_fold_persisted::durable_roots::ColdRoot;
use rtdb_log::log_error;
use rtdb_log::scoped_head::{HeadObservation, RecordedCut};
use rtdb_value::coord::Version;
use rtdb_store::register::Db;
use rtdb_unit_store::crypt::lineage::ChildBirth;
use rtdb_value::error::{Anomaly, Result};

use super::{Seats, head_moved};
use crate::decide::{self, SuccessorFork};
use crate::records::TerminalSealEvidenceRecord;

fn terminal_cut_at(observed: &HeadObservation, expected: Lsn) -> Option<RecordedCut> {
    (observed.head.value.recorded() == expected).then_some(observed.cut)
}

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
        let holds_history = if folded.meta.placed() {
            folded.meta.placed_decide().held_by_home() && folded.catalog().shard_roots().is_empty()
        } else {
            folded.holds_full_history()
        };
        if !holds_history {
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
        expected_version: u64,
        evidence: &TerminalSealEvidenceRecord,
        pools: &dyn crate::PoolLogs,
    ) -> Result<()> {
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if observed.head.version.0 != expected_version {
            return Err(head_moved(db, "the terminal seal's expected head moved"));
        }
        let requested_lsn = Lsn(evidence.cut_position);
        let recorded_cut = terminal_cut_at(&observed, requested_lsn)
            .ok_or_else(|| head_moved(db, "the terminal seal's recorded cut changed"))?;
        let log = self.log(db);
        let scoped = log.scoped_heads.is_some();
        let cold = self.checked_restore_root(db, &observed.head.value).await?;
        let reader = self.databases.opener().recorded_reader_at_head(log, observed.head).await?;
        let version = if let Some(ColdRoot::Root(root)) = cold {
            // A published root can follow the last data batch. Direct forks
            // record the root's authenticated frontier in their lineage.
            root.root_publish.frontier
        } else {
            let folded = reader.applied_head().await?;
            let lsn = rtdb_value::coord::Lsn(requested_lsn.0);
            folded.meta.inherited_birth_version()
                .filter(|_| folded.meta.birth_root_lsn() == Some(lsn))
                .unwrap_or_else(|| folded.cut().basis.version())
        };
        let recorded = if scoped {
            recorded_cut.time_micros
        } else {
            reader.restore_cap_time(version).await?.map(|time| time.0)
        };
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
            return match decide::successor_fork(birth, version, evidence.cut_time_micros) {
                SuccessorFork::At => Ok(()),
                SuccessorFork::NotAt { .. } => Err(Anomaly::from_code(crate::errors::NOT_FORKED_AT, format!("{successor} is not a direct fork of {db} at version {}", version.0))),
                SuccessorFork::Unrecorded => Err(decide::successor_unrecorded(successor)),
            };
        }

        evidence.validate_split()?;
        let (source_db, source_version, source_time) = evidence.split_source.map_or(
            (db, version, evidence.cut_time_micros),
            |source| (source.database, Version(source.cut.position), source.cut.time_micros),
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
            let child_log = pools.of(&child_pool).await?.database(child.0);
            let head = match child_log.head().await {
                Ok(head) => {
                    rtdb_log::checked_head(&child_log, &head.value)?;
                    if matches!(&head.value, Head::End { .. }) {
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
            let birth = birth.forked(child_log.facts())?.ok_or_else(rtdb_log::seal_pack::malformed)?;
            let point = birth.branch().ok_or_else(rtdb_log::seal_pack::malformed)?;
            if point.cut.basis.database.0 != source_db.0.into_bytes() || birth.child().0 != child.0.into_bytes() {
                return Err(not_reserved());
            }
            if point.cut.basis.version != source_version || point.time_micros() != source_time {
                return Err(Anomaly::from_code(crate::errors::SPLIT_CHILD_WRONG_CUT, format!("Split child {child} was not forked at source version {}", source_version.0)));
            }
            if point.filter.map(|digest| digest.0) != Some(*filter_digest) {
                return Err(Anomaly::from_code(crate::errors::SPLIT_CHILD_WRONG_FILTER, format!("Split child {child}'s signed filter digest does not match the split decision")));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{ColdImage, Cut, EMPTY_CHAIN, HeadVersion, RootBasis, Versioned};

    #[test]
    fn terminal_time_comes_from_the_observation_at_the_exact_recorded_lsn() {
        let head = Versioned {
            pool: logkeeper_testkit::test_pool("pool"),
            version: HeadVersion(8), annex: Default::default(),
            value: Head::Cold(ColdImage {
                cut: Cut { through: Lsn(7), chain: EMPTY_CHAIN, last_masking: Lsn(0) },
                root: Default::default(), basis: RootBasis::Empty,
            }),
        };
        let observed = HeadObservation::from_parts(head, 6, HeadVersion(8), RecordedCut::parked(Some(113), [5; 32]));

        assert_eq!(terminal_cut_at(&observed, Lsn(7)).unwrap().time_micros, Some(113));
        assert_eq!(terminal_cut_at(&observed, Lsn(47)), None);
    }
}
