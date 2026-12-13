//! *Restoring* (SHARD-v2 R60 §2 L1, §4 A1): the write pause of a restore or a declared loss at N > 1.
//!
//! A restore, or a declared loss of an owner while home survives, rolls the whole database back in place to one version `C` of home's
//! version line. From the moment home enters *Restoring* until the `Restored` record commits:
//!
//! - **No new client commit.** Every grant is refused Busy [`RESTORING`](crate::errors::RESTORING), home's own included: home
//!   speculates nothing past the cut ([`Home::grant_for`], [`Home::grant_xact_for`]). The global records the procedure appends itself
//!   take their versions directly and are not grants.
//! - **The acknowledgement hold.** A batch of an owner's own stream above `held_above` (the cut `C` of a restore to a time, `c0` of a
//!   declared loss) is refused at admission ([`Home::admit_own`]), before its writer appends it: its client is answered a definite
//!   not-applied [`RESTORING`](crate::errors::RESTORING) naming the cut. A batch home owes an owner on its behalf (a participant's copy),
//!   and a shard record (`Xact`, `Copy`, `Adopted`), are admitted: the cut decides them, never the hold.
//! - **Keyed completion (M1).** [`Home::await_owners_settled`] resolves once every surviving owner has no version granted and
//!   unsettled: every batch it was granted before the pause landed or was released, so it holds no acknowledgement it could still give.
//!   That is each owner's keyed acknowledgement of the pause. Only from then on does the guarantee hold that no acknowledged version is
//!   undone. An owner that never settles within its patience is unreachable, refused Busy
//!   [`OWNER_UNREACHABLE`](crate::errors::OWNER_UNREACHABLE) naming it (M2): the procedure waits for its declaration.
//!
//! A further restore or declaration that arrives during the pause joins it (L7): the hold only ever lowers. At N = 1 no home exists, so
//! nothing here runs.

use crate::HeadPlacement as _;
use std::{collections::BTreeSet, time::Duration};

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::PlacedRecord as Record;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::{Home, HomeState};
use crate::FrameBatch;

/// The pause home is in, if any.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Restoring {
    /// The highest version whose acknowledgement is not held: an owner's own client batch above it waits at admission.
    pub(super) held_above: Version,
    /// The cut `C` once the procedure fixed it (R60 L1, L2): every held acknowledgement is then answered, committed at or below
    /// it, otherwise a definite not-applied [`RESTORING`](crate::errors::RESTORING) naming it. `None` until then.
    pub(super) cut: Option<Version>,
}

impl Restoring {
    /// The pause holding every acknowledgement above `held_above`, lowered from `previous` where one was entered already (L7:
    /// a further restore or declaration joins the procedure, and the hold and the cut only lower).
    pub(super) fn lowered(previous: Option<Self>, held_above: Version) -> Self {
        Self { held_above: previous.map_or(held_above, |pause| pause.held_above.min(held_above)), cut: previous.and_then(|pause| pause.cut) }
    }
}

/// The refusal of a grant, or of an admission above the held cut, while home is *Restoring*.
pub(super) fn restoring(held_above: Version) -> Anomaly {
    Anomaly::from_code(crate::errors::RESTORING, "The database is being restored; nothing commits above the restore's cut until it lands")
        .with_context("cut", held_above.0.into())
}

impl HomeState {
    /// Refuses a grant while home is *Restoring* (R60 A1, L1).
    pub(super) fn check_not_restoring(&self) -> Result<()> {
        match self.restoring {
            Some(pause) => Err(restoring(pause.held_above)),
            None => Ok(()),
        }
    }

    /// The versions of `batch`, an owner's own batch, whose acknowledgement the pause holds (R60 L1, A1): its client's frames above
    /// the held cut. A batch home owes on its behalf, and a shard record, are decided by the cut and admitted. Once the cut is
    /// fixed a held batch is answered instead: refused, a definite not-applied naming the cut, where a frame lies above it.
    pub(super) fn check_admission_held(&self, batch: &FrameBatch, on_behalf: bool) -> Result<Vec<Version>> {
        let Some(pause) = self.restoring else { return Ok(Vec::new()) };
        if on_behalf {
            return Ok(Vec::new());
        }
        let client = |record: &Record| matches!(record, Record::Beacon);
        if !self.loss_epochs.is_empty() {
            return Ok(batch.frames.iter().filter(|frame| client(&frame.record)).map(|frame| frame.version).collect());
        }
        let held: Vec<Version> = batch.frames.iter()
            .filter(|frame| frame.version > pause.held_above && client(&frame.record)).map(|frame| frame.version).collect();
        match pause.cut {
            Some(cut) if held.iter().any(|version| *version > cut) => Err(restoring(cut)),
            Some(_) => Ok(Vec::new()),
            None => Ok(held),
        }
    }

    /// The owners in `owners` still holding a version granted and neither landed, released nor held (M1): a held version is one
    /// whose acknowledgement the owner gives only once the cut is fixed, so it is that owner's keyed answer.
    fn unsettled(&self, owners: &BTreeSet<ShardId>, through: Version) -> Vec<ShardId> {
        owners.iter().copied()
            .filter(|shard| self.outstanding.get(shard)
                .is_some_and(|versions| versions.range(..=through).any(|version| !self.held.contains(&(*shard, *version)))))
            .collect()
    }
}

impl Home {
    /// R87 Z1 and Z7. Keep lanes running while a fork waits for an earlier holder's terminal.
    pub(in crate::multi) async fn await_fork_holders(&self, cut: Version, patience: Duration) -> Result<()> {
        let blocking = || {
            let state = self.lock();
            state.xacts.fork_blocker(cut, state.meta.shard_placement().mark_fold_state().undone())
        };
        let mut changed = self.globals_committed.subscribe();
        let wait = async {
            while blocking().is_some() {
                if changed.changed().await.is_err() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                        "Home stopped while a fork waited for a holder"));
                }
            }
            Ok(())
        };
        match tokio::time::timeout(patience, wait).await {
            Ok(settled) => settled,
            Err(_) => match blocking() {
                None => Ok(()),
                Some(shard) => Err(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
                    "A holder did not settle the fork's prefix within the detection interval")
                    .with_context("shard", shard.0.into())),
            },
        }
    }

    /// Enters *Restoring* holding every acknowledgement above `held_above`, or lowers the hold of a pause already entered (L7: a
    /// further restore or declaration joins the procedure, and lowering the cut only undoes more).
    pub fn enter_restoring(&self, held_above: Version) {
        let mut state = self.lock();
        state.restoring = Some(Restoring::lowered(state.restoring, held_above));
        drop(state);
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Fixes the cut `C` of the pause (R60 L1, L2, RC6): every acknowledgement held at admission is answered from here on,
    /// committed at or below `C`, otherwise a definite not-applied naming `C`. A cut fixed again only lowers (L7).
    pub fn fix_cut(&self, cut: Version) {
        let mut state = self.lock();
        if let Some(pause) = state.restoring.as_mut() {
            pause.held_above = pause.held_above.min(cut);
            pause.cut = Some(pause.cut.map_or(cut, |fixed| fixed.min(cut)));
        }
        drop(state);
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Holds `batch`, an owner's own batch, while a frame of it is a client's above the held cut and the cut is not yet fixed
    /// (R60 L1, A1): its acknowledgement waits, and the versions it holds count as that owner's keyed answer to the pause (M1).
    /// Once the cut is fixed the batch is answered: admitted at or below it, refused [`RESTORING`](crate::errors::RESTORING)
    /// naming it above. A pause the procedure gave up on before any record admits it.
    pub(super) async fn await_acknowledgement_hold(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> {
        let mut changed = self.globals_committed.subscribe();
        let mut holding: Vec<(ShardId, Version)> = Vec::new();
        let answer = loop {
            let decided = {
                let mut state = self.lock();
                if state.meta.shard_placement().has_fence_intent(batch.shard, batch.epoch) {
                    break Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "Home has barred this owner epoch"));
                }
                match state.check_admission_held(batch, on_behalf) {
                    Err(refused) => Some(Err(refused)),
                    Ok(held) if held.is_empty() => Some(Ok(())),
                    Ok(held) => {
                        if holding.is_empty() {
                            holding = held.iter().map(|version| (batch.shard, *version)).collect();
                            state.held.extend(holding.iter().copied());
                            drop(state);
                            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                        }
                        None
                    }
                }
            };
            if let Some(answer) = decided {
                break answer;
            }
            if changed.changed().await.is_err() {
                break Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                    "Home stopped while an owner's batch waited for the restore's cut"));
            }
        };
        if !holding.is_empty() {
            let mut state = self.lock();
            for key in &holding {
                state.held.remove(key);
            }
        }
        answer
    }

    /// Leaves *Restoring* once the `Restored` record committed, or once the procedure that entered it gave up before any record:
    /// grants resume, and every grant that waited is woken to ask again.
    pub fn leave_restoring(&self) {
        self.lock().restoring = None;
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// The held cut of the pause home is in, `None` outside one.
    pub fn restoring_cut(&self) -> Option<Version> { self.lock().restoring.map(|pause| pause.held_above) }

    /// The cut `C` the pause fixed, `None` before it is fixed or outside a pause (R60 L1).
    pub fn fixed_cut(&self) -> Option<Version> { self.lock().restoring.and_then(|pause| pause.cut) }

    /// `cut` snapped down below every grant that shares the time of the line at it (R60 RC6, `C := batch_at(t(C+1) − 1µs)`), as far
    /// as home's ledger of timed grants holds the line there: a cut it holds nothing at is answered as it is, and the procedure
    /// snaps it again over the owners' durable batch times once they are flushed.
    pub fn snap_ties(&self, cut: Version) -> Version { self.lock().times.snapped(cut) }

    /// A version at or above `v⁺`, the first version whose time exceeds the line's at `v` (SHARD-v2 R60 P1 P2′), as far as home's
    /// ledger of timed grants shows one, never below it; `None` where it shows none yet.
    pub fn line_after(&self, v: Version) -> Option<Version> { self.lock().times.after(v) }

    /// Waits until every owner of `owners` holds no version granted and unsettled (R60 M1): each one's keyed acknowledgement that
    /// it can give no further acknowledgement of a version the pause holds. Grants are refused meanwhile, so each owner's set only
    /// shrinks. An owner still unsettled after `patience` is unreachable: refused Busy
    /// [`OWNER_UNREACHABLE`](crate::errors::OWNER_UNREACHABLE) naming the first (M2), and a repeat of the operation, or the owner's
    /// declaration, finishes it.
    pub async fn await_owners_settled(&self, owners: &BTreeSet<ShardId>, patience: Duration) -> Result<()> {
        self.await_owners_settled_through(owners, Version(u64::MAX), patience).await
    }

    /// During an owner loss, the declaration's bound excludes grants that wait for its cut to be fixed.
    pub(in crate::multi) async fn await_owners_settled_through(
        &self, owners: &BTreeSet<ShardId>, through: Version, patience: Duration,
    ) -> Result<()> {
        let mut changed = self.globals_committed.subscribe();
        let wait = async {
            loop {
                if self.lock().unsettled(owners, through).is_empty() {
                    return Ok(());
                }
                if changed.changed().await.is_err() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                        "Home stopped while a restore waited for the owners to settle"));
                }
            }
        };
        match tokio::time::timeout(patience, wait).await {
            Ok(answer) => answer,
            Err(_) => {
                let first = self.lock().unsettled(owners, through).first().copied();
                match first {
                    None => Ok(()),
                    Some(shard) => {
                        // R60 M2: an owner that gives no keyed answer is unreachable.
                        self.mark_unreachable(shard);
                        Err(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
                            "An owner did not settle its granted versions within the detection interval")
                            .with_context("shard", shard.0.into()))
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_refusal_names_the_held_cut() {
        let refused = restoring(Version(10));
        assert_eq!(refused.code, crate::errors::RESTORING);
        assert_eq!(refused.context.get("cut").and_then(|cut| cut.as_u64()), Some(10));
    }
}
