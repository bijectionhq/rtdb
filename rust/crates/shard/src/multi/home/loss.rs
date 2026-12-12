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
//! [`ShardPlacement::succeed`]: rtdb_fold_persisted::history::ShardPlacement

use std::sync::Arc;

use rtdb_format::log_record::{Record, shard::{AdoptedTail, ShardId, ShardRecord, XactOutcome}};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::{Bound, Home, HomeState, PendingGlobal};

/// What home holds of one declared loss until the `Restored` that ends it commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Declared {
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
            ShardRecord::ShardLossDeclared { shard, lost, successor, c0 } => {
                let c0 = Version(*c0);
                let entry = self.declared.entry(*shard).or_insert(Declared { lost: *lost, successor: *successor, c0, cut: None });
                entry.c0 = entry.c0.min(c0);
                self.restoring = Some(super::restoring::Restoring::lowered(self.restoring, c0));
            }
            ShardRecord::ShardSuccession { shard, cut, .. } => {
                let cut = Version(*cut);
                if let Some(declared) = self.declared.get_mut(shard) {
                    declared.cut = Some(declared.cut.map_or(cut, |held| held.min(cut)));
                }
                self.xacts.undo_by_cut(*shard, cut);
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
    /// The ledger includes the unsettled holders recovered from a resumed Home's owed Marks.
    pub(crate) fn first_unsettled_xact(&self) -> Option<(Version, ShardId)> {
        self.lock().xacts.unsettled_holders().next().map(|debt| (debt.v, debt.coordinator))
    }

    /// Appends `ShardLossDeclared` for `shard`, whose stream lived in `lost` and continues in `successor`, with the bound `c0`
    /// (R60 L1). Home is *Restoring* from its landing. A repeat for the same shard lowers `c0` (L7).
    pub async fn declare_owner_lost(self: &Arc<Self>, shard: ShardId, lost: uuid::Uuid, successor: uuid::Uuid, c0: Version) -> Result<Bound> {
        if shard == ShardId::HOME {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Home's own loss is declared on its database, not as an owner's"));
        }
        let record = Record::Shard(ShardRecord::ShardLossDeclared { shard, lost, successor, c0: c0.0 });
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
        let record = Record::Shard(ShardRecord::Adopted { place: place.0, from, root: Some(root), tail: AdoptedTail::Copied(copied) });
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
