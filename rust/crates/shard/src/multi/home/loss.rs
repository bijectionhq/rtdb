//! A declared loss of an owner while home survives (SHARD-v2 R60 §2 L1, L2, L3): home's two records of it, and what each decides.
//!
//! - **`ShardLossDeclared` (L1).** Once Logkeeper sealed the lost owner's head `End{Lost{successor}}` and its successor database was
//!   born from the lost database's durable checkpoint, home appends `ShardLossDeclared{shard, lost, successor, c0}`
//!   ([`Home::declare_owner_lost`]). From it on home is *Restoring* ([`super::restoring`]) with its hold at the lowest `c0` declared,
//!   and a coordinator's committed `Xact` that names a declared owner is refused at admission: only a `Refuse` decides it.
//! - **`ShardSuccession` (L2).** Once the cut `C` is fixed, home appends `ShardSuccession{shard, database, epoch, cut}`
//!   ([`Home::succeed_owner`]). At its own version every undecided `Xact` above `C` that names the shard is decided **undone by cut**
//!   ([`XactLedger::undo_by_cut`]): no copy is owed for it, so no participant writes a `Void` over a `Commit` (L3), the X9 floor it held
//!   is released, and A20 no longer waits on it. Every version granted to the lost shard's old epoch is discharged (V5′ "fenced past").
//!   The placement map folds the shard's successor database and epoch ([`ShardPlacement::succeed`]).
//!
//! Neither record waits on A20 ([`PendingGlobal::commit`]): they decide what A20 waits for, so a wait there would never end (review
//! rev 2, R1). Neither takes the `Place` path, so `HOME_SLOT_HELD` never applies. At N = 1 no home runs, and nothing here is written.
//!
//! [`XactLedger::undo_by_cut`]: crate::multi::xacts::XactLedger
//! [`ShardPlacement::succeed`]: crate::shard_placement::ShardPlacement

use crate::HeadPlacement as _;
use crate::write::placement::HeadFold;
use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{PlacedRecord as Record, AdoptedTail, LossBatchOwner, LossDecision, ShardRecord, XactOutcome};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::{Bound, Home, HomeState, PendingGlobal, control::Control, loss_batch::LossRoster};

/// What home holds of one declared loss until the `Restored` that ends it commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DeclaredOwnerLoss {
    pub(super) lost: uuid::Uuid,
    pub(super) successor: uuid::Uuid,
    pub(super) c0: Version,
    /// The cut of the shard's `ShardSuccession`, once it landed.
    pub(super) cut: Option<Version>,
}

/// Whether `record` is one of the loss records, which gate grants but never wait on A20 (R60 R1).
pub(super) fn exempt_from_a20(record: &Record) -> bool {
    matches!(record, Record::Shard(ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. }))
}

impl HomeState {
    /// Folds a landed loss record of home's own stream (R60 L1, L2), after the placement map folded it.
    pub(super) fn fold_loss(&mut self, record: &ShardRecord) {
        match record {
            ShardRecord::ShardLossDeclared { shard, lost, successor, c0, .. } => {
                let c0 = Version(*c0);
                let entry = self.declared.entry(*shard).or_insert(DeclaredOwnerLoss { lost: *lost, successor: *successor, c0, cut: None });
                entry.c0 = entry.c0.min(c0);
                self.restoring = Some(super::restoring::Restoring::lowered(self.restoring, c0));
            }
            ShardRecord::ShardSuccession { shard, cut, .. } => {
                let cut = Version(*cut);
                if let Some(declared) = self.declared.get_mut(shard) {
                    declared.cut = Some(declared.cut.map_or(cut, |held| held.min(cut)));
                }
                for v in self.xacts.undo_by_cut(*shard, cut) {
                    self.release_span(v);
                }
                // V5′ "fenced past": every version granted to the lost shard's old epoch is a hole now.
                self.outstanding.remove(shard);
                // R60 M2: the declaration decided every transaction that held a global back on the lost owner.
                self.unreachable.remove(shard);
            }
            _ => {}
        }
    }

    /// Refuses a coordinator's committed `Xact` that names a declared owner (R60 L1): only a `Refuse` decides it, or the succession
    /// decides it undone by cut.
    pub(super) fn check_not_naming_declared(&self, record: &Record) -> Result<()> {
        let Record::Shard(ShardRecord::Xact { outcome: XactOutcome::Commit, writes, .. }) = record else { return Ok(()) };
        match writes.iter().find(|share| self.declared.contains_key(&share.shard)) {
            Some(share) => Err(Anomaly::from_code(crate::errors::RESTORING,
                "A cross-shard transaction that names an owner declared lost commits no more; it is refused or undone by the cut")
                .with_context("shard", share.shard.0.into())),
            None => Ok(()),
        }
    }
}

impl Home {
    /// Rebuilds the runtime pause and pending successions from Home's retained data stream.
    pub(crate) fn recover_loss_declarations(&self, frames: &[crate::CommittedFrame]) -> Result<()> {
        let mut state = self.lock();
        let Some(pause) = state.meta.shard_placement().mark_fold_state().restoring() else { return Ok(()) };
        if !frames.first().is_some_and(|frame| frame.version.0 == pause.declared_at
            && matches!(frame.record, Record::Shard(ShardRecord::ShardLossDeclared { .. }))) {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "Home's pending loss has no retained declaration at its recorded version"));
        }
        for frame in frames {
            if let Record::Shard(record @ (ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. })) = &frame.record {
                state.fold_loss(record);
            }
        }
        if state.restoring.is_none_or(|restoring| restoring.held_above != Version(pause.c0)) {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "Home's retained declarations disagree with its recorded loss bound"));
        }
        Ok(())
    }

    pub(in crate::multi) fn hold_loss_roster(&self, batch: uuid::Uuid, owners: impl Iterator<Item = (ShardId, u64)>) {
        self.lock().loss_epochs = owners.map(|(shard, epoch)| (shard, (epoch, batch))).collect();
    }

    pub(in crate::multi) fn release_loss_roster(&self) {
        let mut state = self.lock();
        state.loss_epochs.clear();
        state.loss_refuted_fences.clear();
        state.registry.clear_loss_evidence();
        drop(state);
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    pub(in crate::multi) fn loss_roster_is_open(&self) -> bool {
        !self.lock().loss_epochs.is_empty()
    }

    pub(in crate::multi) fn loss_roster_owns(&self, shard: ShardId, epoch: u64) -> bool {
        self.lock().loss_epochs.get(&shard).is_some_and(|(at, _)| *at == epoch)
    }

    pub(in crate::multi) async fn recover_loss_roster(&self) -> Result<Option<LossRoster>> {
        if self.placement().is_absent() {
            return Ok(None);
        }
        let roster = LossRoster::replay(self.log.loss_roster_records().await?)?;
        if let Some(roster) = &roster {
            self.enter_restoring(Version(u64::MAX));
            self.hold_loss_roster(roster.batch, roster.owners.values().map(|owner| (owner.request.shard, owner.request.epoch)));
        } else {
            self.release_loss_roster();
        }
        Ok(roster)
    }

    pub(in crate::multi) async fn append_loss_roster(
        self: &Arc<Self>, batch: uuid::Uuid, owners: Vec<LossBatchOwner>,
    ) -> Result<LossRoster> {
        self.hold_loss_roster(batch, owners.iter().map(|owner| (owner.shard, owner.epoch)));
        let record = ShardRecord::LossBatch { batch, owners: owners.clone() };
        self.append_control(Control::LossBatch { batch, owners }).await?;
        LossRoster::replay(vec![record])?.ok_or_else(|| Anomaly::from_code(
            rtdb_log::errors::LOG_CORRUPTED, "The new loss roster could not be opened"))
    }

    pub(in crate::multi) async fn record_loss_decision(
        self: &Arc<Self>, batch: uuid::Uuid, shard: ShardId, outcome: LossDecision,
    ) -> Result<()> {
        self.append_control(Control::LossOwnerDecided { batch, shard, outcome }).await.map(drop)
    }

    pub(in crate::multi) fn loss_holder_debt(&self) -> Vec<crate::multi::xacts::HolderDebt> {
        self.lock().xacts.unsettled_holders().collect()
    }

    /// The ledger includes the unsettled holders recovered from a resumed Home's owed Marks.
    pub(crate) fn first_unsettled_xact(&self) -> Option<(Version, ShardId)> {
        self.lock().xacts.unsettled_holders().next().map(|debt| (debt.v, debt.coordinator))
    }

    /// Appends `ShardLossDeclared` for `shard`, whose stream lived in `lost` and continues in `successor`, with the bound `c0`
    /// (R60 L1). Home is *Restoring* from its landing. A repeat for the same shard lowers `c0` (L7).
    pub async fn declare_owner_lost(
        self: &Arc<Self>, shard: ShardId, lost: uuid::Uuid, successor: uuid::Uuid, c0: Version, batch: Option<uuid::Uuid>,
    ) -> Result<Bound> {
        if shard == ShardId::HOME {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Home's own loss is declared on its database, not as an owner's"));
        }
        let record = Record::Shard(ShardRecord::ShardLossDeclared { shard, lost, successor, c0: c0.0, batch });
        self.begin_record(record, rtdb_history::Entry::default(), true, false)?.commit().await
    }

    /// Appends `ShardSuccession` for `shard`, continuing in `database` under `epoch` from `cut` (R60 L2). Refused for a shard no
    /// `ShardLossDeclared` named, and for a cut above that declaration's `c0`.
    pub async fn succeed_owner(self: &Arc<Self>, shard: ShardId, database: uuid::Uuid, epoch: u64, cut: Version) -> Result<Bound> {
        let declared = self.lock().declared.get(&shard).copied()
            .ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A succession follows the owner's declared loss"))?;
        if cut > declared.c0 || database != declared.successor {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "A succession continues in the declared successor at a cut at or below the declaration's bound"));
        }
        let record = Record::Shard(ShardRecord::ShardSuccession { shard, database, epoch, cut: cut.0 });
        self.begin_record(record, rtdb_history::Entry::default(), true, false)?.commit().await
    }

    /// Appends the copied adoption of a succeeded giver while ordinary grants are paused (R60 L-a, R87 §2.7.4).
    pub(crate) async fn adopt_lost_merge(
        self: &Arc<Self>, from: ShardId, place: Version, root: [u8; 32], copied: Vec<Vec<u8>>,
        giver_edep: Option<u64>,
    ) -> Result<Bound> {
        let succeeded = {
            let state = self.lock();
            state.restoring.is_some() && state.declared.get(&from).is_some_and(|loss| {
                loss.cut.is_some() && state.meta.shard_placement().merged_stream(loss.successor)
                    .is_some_and(|merge| merge.shard() == from && merge.place() == place.0 && merge.ended().is_none())
            })
        };
        if !succeeded {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "A restore adopts a pending merge only from the declared giver's installed successor"));
        }
        let record = Record::Shard(ShardRecord::Adopted { place: place.0, from, root: Some(root), giver_edep, tail: AdoptedTail::Copied(copied) });
        self.begin_waiting(record, rtdb_history::Entry::default(), false, true).await?.commit().await
    }

    /// The owners home holds declared lost, each with its lost database, its successor, its bound and its cut once succeeded.
    pub fn declared_losses(&self) -> Vec<(ShardId, uuid::Uuid, uuid::Uuid, Version, Option<Version>)> {
        self.lock().declared.iter().map(|(shard, declared)| (*shard, declared.lost, declared.successor, declared.c0, declared.cut)).collect()
    }

    /// Forgets the declared losses once the `Restored` that ends them committed (R60 L6), and leaves *Restoring*.
    pub fn end_losses(&self) {
        self.lock().declared.clear();
        self.leave_restoring();
    }
}

/// The refusal of a gating global that would wait on an undecided `Xact` naming `shard`, an owner past X8 (R60 M2).
pub(super) fn unreachable(shard: ShardId) -> Anomaly {
    Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
        "An owner past its slot window has an undecided cross-shard transaction this record would wait on; declare it lost, then retry")
        .with_context("shard", shard.0.into())
}

impl HomeState {
    /// Refuses `record`, a gating global about to take its version, where an undecided `Xact` names an owner past X8 (R60 M2): it
    /// would arm the gate on every healthy shard and wait on a decision only the owner's declaration makes. A loss record never
    /// waits on A20, so it is never refused.
    pub(super) fn check_reachable(&self, record: &Record) -> Result<()> {
        if exempt_from_a20(record) {
            return Ok(());
        }
        match self.xacts.undecided_naming(Version(u64::MAX), &self.unreachable) {
            Some(shard) => Err(unreachable(shard)),
            None => Ok(()),
        }
    }
}

impl Home {
    /// Records that an open cross-shard transaction waited on `shard` past X8 (`slot_window_max`), and alerts
    /// `rtdb.shard/owner-unreachable` (R60 M2). Wakes every armed global waiting on A20, so one that waits on it is withdrawn.
    pub fn mark_unreachable(&self, shard: ShardId) {
        if shard == ShardId::HOME || !self.lock().unreachable.insert(shard) {
            return;
        }
        tracing::error!(code = %crate::errors::OWNER_UNREACHABLE.name, shard = shard.0,
            "An owner stayed silent past its slot window: gating globals that would wait on it are refused until it is declared lost or failed over");
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// The owners past X8 that home refuses gating globals on (R60 M2).
    pub fn unreachable_owners(&self) -> Vec<ShardId> { self.lock().unreachable.iter().copied().collect() }
}

impl PendingGlobal {
    /// Whether this record waits on A20 at its commit: a gating global does, unless it is a loss record (R60 R1).
    pub(super) fn waits_on_a20(&self) -> bool {
        self.gate && !self.record.as_ref().is_some_and(|record| exempt_from_a20(record) || super::drains::is_topology_record(record))
    }
}

#[cfg(test)]
mod resume_tests {
    use super::*;
    use logkeeper_contract::Lsn;
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_history::frame_header::FrameCoordinates;
    use rtdb_value::coord::WriterEpoch;

    #[test]
    fn loss_resume_rebuilds_the_pause_and_successions_from_home_data() -> Result<()> {
        let shard = ShardId(1);
        let lost = uuid::Uuid::from_u128(2);
        let successor = uuid::Uuid::from_u128(3);
        let declared = ShardRecord::ShardLossDeclared { shard, lost, successor, c0: 4, batch: None };
        let succeeded = ShardRecord::ShardSuccession { shard, database: successor, epoch: 2, cut: 4 };
        let meta = DbHead::genesis([1; 16])
            .fold_shard_record(&ShardRecord::Prepare { shard, database: lost, capacity: 16 }, 1)?
            .fold_shard_record(&ShardRecord::Stream { shard, database: lost }, 2)?
            .fold_shard_record(&ShardRecord::Place { shard, epoch: 1, seat: None, places: vec![PlaceRange::of_cells(1, 5)] }, 3)?
            .fold_shard_record(&declared, 5)?.fold_shard_record(&succeeded, 6)?;
        let log = Arc::new(crate::MemoryHomeLog::starting_at(Lsn(7)));
        let home = Home::new(log, FrameCoordinates::default(), WriterEpoch(7), Version(6), meta);
        let frame = |at, record| crate::CommittedFrame {
            version: Version(at), lsn: Lsn(at), record: Record::Shard(record), sections: rtdb_history::Entry::default(),
        };
        assert_eq!(home.recover_loss_declarations(&[]).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        let pending = [frame(5, declared), frame(6, succeeded)];
        home.recover_loss_declarations(&pending)?;
        home.recover_loss_declarations(&pending)?;
        assert_eq!(home.restoring_cut(), Some(Version(4)));
        assert_eq!(home.declared_losses(), [(shard, lost, successor, Version(4), Some(Version(4)))]);
        Ok(())
    }
}
