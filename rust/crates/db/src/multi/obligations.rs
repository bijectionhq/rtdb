//! The timed work a database owes while it may be parked, which RTDB cannot schedule for itself: the control plane arms
//! a durable due item for each obligation before it releases the tenure, and each due item activates the database, whose
//! reclaim pass does the work and hands the next obligations back at its next park.

use std::sync::Arc;

use rtdb_index::fold_meta::destroy_by;
use rtdb_types::{Result, Timestamp};

use super::MultiDatabase;

/// A time by which the database must be active again, and why.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Obligation {
    pub at: Timestamp,
    pub reason: ObligationReason,
}

/// What a database owes, folded at the head whose journal position is `through`.
///
/// Positions grow across epochs, so a successor holder's folds order after its predecessor's, and the newest fold is
/// the one with the highest `through`. Two sets at the same `through` differ only in time-dependent wakes
/// (`WakeLaggards`), so a conditional put that admits `through` at or above the stored one is correct.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObligationSet {
    pub through: u64,
    pub obligations: Vec<Obligation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObligationReason {
    /// An erase committed but its key rotation has not recorded the retirement deadline, which counts from when the
    /// rotation commits; due at once, so that the woken writer finishes the rotation.
    FinishRotation,
    /// A descendant has not applied one of this database's erasure notices; the reclaim pass wakes it again.
    WakeLaggards,
    /// The destroy time, [`rtdb_index::fold_meta::destroy_by`] of an erasure deadline: the retired generation's, at
    /// which it is destroyed whatever still needs it, or an erase's whose rewrite superseded a fork ancestor's copies,
    /// at which the copies only this database's family still reaches are deleted.
    ErasureDeadline,
    /// The retired generation's retirement deadline, from which it is destroyed as soon as nothing needs it.
    RetirementDeadline,
    /// The destroy time of the key of a custody group this database created and revoked, ahead of its legal deadline.
    CustodyDestroy,
    /// A root the database cut retired files, which a collection pass of the database deletes (IDEAL §5). Armed on its
    /// own by the holder that cut the root, never folded: the pending retirement records are what the pass reads.
    Collect,
}

impl MultiDatabase {
    /// What the database owes from its folded head: nothing once its last retired generation is destroyed and no erase
    /// awaits its rotation. Reads the key service's destruction state and the descendants' registered roots, and writes
    /// nothing.
    pub async fn obligations(&self) -> Result<ObligationSet> {
        let state = self.state();
        let through = state.coordinates.position(state.head)?;
        let mut obligations = self.custody_obligations().await?;
        obligations.extend(self.rotation_obligations().await?);
        if let Some(at) = crate::domain::copies_owed(self.store.as_ref(), self.options.database).await? {
            obligations.push(Obligation { at, reason: ObligationReason::ErasureDeadline });
        }
        Ok(ObligationSet { through, obligations })
    }

    /// The destroy time of each revoked custody group's key this database created and has not destroyed.
    async fn custody_obligations(&self) -> Result<Vec<Obligation>> {
        let meta = Arc::clone(&self.state().transactions.head().meta);
        let vault = self.tokens.custody_vault().with_origins(meta.custody_origins());
        let mut obligations = Vec::new();
        for (group, at) in meta.custody_destroy_by() {
            if !self.stream.keys.service().destroyed(vault.generation(group)).await? {
                obligations.push(Obligation { at, reason: ObligationReason::CustodyDestroy });
            }
        }
        Ok(obligations)
    }

    async fn rotation_obligations(&self) -> Result<Vec<Obligation>> {
        let state = self.state();
        let rotation = match state.rotation {
            Some(rotation) => {
                let retired = rotation.generation.checked_sub(1).ok_or_else(|| missing("The rotation retired no generation"))?;
                (!self.stream.keys.destroyed(retired).await?).then_some((retired, Some(rotation)))
            }
            None => None,
        };
        let (retired, rotation) = match rotation {
            Some(owed) => owed,
            None if state.transactions.pending_erasure().is_some() => (state.generation, None),
            None => return Ok(Vec::new()),
        };
        let now = (self.clock)().0;
        let recorded = rotation.and_then(|rotation| Some((rotation.cut, rotation.retirement?)));
        // Until the rotation records its deadline, a writer that finishes it samples the commit no earlier than now,
        // so now's deadline is the earliest the recorded one can be.
        let deadline = match recorded {
            Some((cut, observation)) => match observation.unreadable_by {
                Some(deadline) => deadline,
                None => self.rotation_plan(retired, cut)?.retirement(observation.observed_at)?.unreadable_by(),
            },
            None => {
                let cut = state.head.0.checked_add(1).map(super::Lsn).ok_or_else(|| missing("The journal is full"))?;
                self.rotation_plan(retired, cut)?.retirement(self.upper())?.unreadable_by()
            }
        };
        let micros = |duration: std::time::Duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
        let cut = match rotation {
            Some(rotation) => rotation.cut,
            None => state.head.0.checked_add(1).map(super::Lsn).ok_or_else(|| missing("The journal is full"))?,
        };
        // The legal deadline of the erases the rotation retires caps both.
        let legal = self.legal_cap(cut)?;
        let deadline = legal.map_or(deadline, |legal| deadline.min(destroy_by(Timestamp(legal)).0));
        let erasure = deadline.saturating_add(micros(self.options.retired_generation_grace));
        // Only a rotation observed past its legal deadline's destroy time has a retirement deadline after it, and the
        // destroy waits for that deadline.
        let erasure = destroy_by(Timestamp(legal.map_or(erasure, |legal| erasure.min(legal)))).0.max(deadline);
        let mut obligations = vec![
            Obligation { at: Timestamp(deadline), reason: ObligationReason::RetirementDeadline },
            Obligation { at: Timestamp(erasure), reason: ObligationReason::ErasureDeadline },
        ];
        if recorded.is_none() {
            obligations.push(Obligation { at: Timestamp(now), reason: ObligationReason::FinishRotation });
        }
        if !self.notice_laggards(Some(retired)).await?.is_empty() {
            let next = now.saturating_add(micros(self.options.notice_cadence)).min(erasure);
            obligations.push(Obligation { at: Timestamp(next), reason: ObligationReason::WakeLaggards });
        }
        Ok(obligations)
    }
}

fn missing(message: &str) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::fault("rtdb.multi/obligations", message)
}
