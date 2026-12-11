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

use std::{collections::BTreeSet, time::Duration};

use rtdb_format::log_record::{Record, shard::ShardId};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::{Home, HomeState};
use crate::port::FrameBatch;

/// The pause home is in, if any.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Restoring {
    /// The highest version whose acknowledgement is not held: an owner's own batch above it is refused at admission.
    pub(super) held_above: Version,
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

    /// Refuses `batch`, an owner's own batch, where a frame of it lies above the held cut and is a client's (R60 L1, A1): a
    /// batch home owes on its behalf, and a shard record, are decided by the cut and admitted.
    pub(super) fn check_admission_held(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> {
        let Some(pause) = self.restoring else { return Ok(()) };
        if on_behalf {
            return Ok(());
        }
        let client = |record: &Record| !matches!(record, Record::Shard(_));
        if batch.frames.iter().any(|frame| frame.version > pause.held_above && client(&frame.record)) {
            return Err(restoring(pause.held_above));
        }
        Ok(())
    }

    /// The owners in `owners` still holding a version granted and neither landed nor released.
    fn unsettled(&self, owners: &BTreeSet<ShardId>) -> Vec<ShardId> {
        owners.iter().copied()
            .filter(|shard| self.outstanding.get(shard).is_some_and(|versions| !versions.is_empty()))
            .collect()
    }
}

impl Home {
    /// Enters *Restoring* holding every acknowledgement above `held_above`, or lowers the hold of a pause already entered (L7: a
    /// further restore or declaration joins the procedure, and lowering the cut only undoes more).
    pub fn enter_restoring(&self, held_above: Version) {
        let mut state = self.lock();
        let held_above = state.restoring.map_or(held_above, |pause| pause.held_above.min(held_above));
        state.restoring = Some(Restoring { held_above });
    }

    /// Leaves *Restoring* once the `Restored` record committed, or once the procedure that entered it gave up before any record:
    /// grants resume, and every grant that waited is woken to ask again.
    pub fn leave_restoring(&self) {
        self.lock().restoring = None;
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// The held cut of the pause home is in, `None` outside one.
    pub fn restoring_cut(&self) -> Option<Version> { self.lock().restoring.map(|pause| pause.held_above) }

    /// Waits until every owner of `owners` holds no version granted and unsettled (R60 M1): each one's keyed acknowledgement that
    /// it can give no further acknowledgement of a version the pause holds. Grants are refused meanwhile, so each owner's set only
    /// shrinks. An owner still unsettled after `patience` is unreachable: refused Busy
    /// [`OWNER_UNREACHABLE`](crate::errors::OWNER_UNREACHABLE) naming the first (M2), and a repeat of the operation, or the owner's
    /// declaration, finishes it.
    pub async fn await_owners_settled(&self, owners: &BTreeSet<ShardId>, patience: Duration) -> Result<()> {
        let mut changed = self.globals_committed.subscribe();
        let wait = async {
            loop {
                if self.lock().unsettled(owners).is_empty() {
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
                let first = self.lock().unsettled(owners).first().copied();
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
