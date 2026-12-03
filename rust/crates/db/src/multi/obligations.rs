//! The timed work a database owes while it may be parked, which RTDB cannot schedule for itself: the control plane arms
//! a durable due item for each obligation before it releases the tenure, and each due item activates the database, whose
//! reclaim pass does the work and hands the next obligations back at its next park.

use rtdb_types::{Result, Timestamp};

use super::MultiDatabase;

/// A time by which the database must be active again, and why.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Obligation {
    pub at: Timestamp,
    pub reason: ObligationReason,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObligationReason {
    /// An erase committed but its key rotation has not recorded the retirement deadline, which counts from when the
    /// rotation commits; due at once, so that the woken writer finishes the rotation.
    FinishRotation,
    /// A descendant has not applied one of this database's erasure notices; the reclaim pass wakes it again.
    WakeLaggards,
    /// The retired generation's erasure deadline, at which it is destroyed whatever still needs it.
    ErasureDeadline,
    /// The retired generation's retirement deadline, from which it is destroyed as soon as nothing needs it.
    RetirementDeadline,
}

impl MultiDatabase {
    /// What the database owes from its folded head: nothing once its last retired generation is destroyed and no erase
    /// awaits its rotation. Reads the key service's destruction state and the descendants' registered roots, and writes
    /// nothing.
    pub async fn obligations(&self) -> Result<Vec<Obligation>> {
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
        let erasure = deadline.saturating_add(micros(self.options.retired_generation_grace));
        let mut obligations = vec![
            Obligation { at: Timestamp(deadline), reason: ObligationReason::RetirementDeadline },
            Obligation { at: Timestamp(erasure), reason: ObligationReason::ErasureDeadline },
        ];
        if recorded.is_none() {
            obligations.push(Obligation { at: Timestamp(now), reason: ObligationReason::FinishRotation });
        }
        if !self.notice_laggards(Some(retired)).await?.is_empty() {
            let next = now.saturating_add(micros(self.options.collection_grace)).min(erasure);
            obligations.push(Obligation { at: Timestamp(next), reason: ObligationReason::WakeLaggards });
        }
        Ok(obligations)
    }
}

fn missing(message: &str) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::fault("rtdb.multi/obligations", message)
}
