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
    /// A descendant has not applied one of this database's erasure notices; the reclaim pass wakes it again.
    WakeLaggards,
    /// The retired generation's erasure deadline, at which it is destroyed whatever still needs it.
    ErasureDeadline,
    /// The retired generation's retirement deadline, from which it is destroyed as soon as nothing needs it.
    RetirementDeadline,
}

impl MultiDatabase {
    /// What the database owes from its folded head: nothing once its last retired generation is destroyed. Reads the
    /// key service's destruction state and the descendants' registered roots, and writes nothing.
    pub async fn obligations(&self) -> Result<Vec<Obligation>> {
        let Some(rotation) = self.state().rotation else { return Ok(Vec::new()) };
        let Some(retired) = rotation.generation.checked_sub(1) else { return Ok(Vec::new()) };
        let Some(deadline) = rotation.retirement.and_then(|retirement| retirement.unreadable_by) else { return Ok(Vec::new()) };
        if self.stream.keys.destroyed(retired).await? {
            return Ok(Vec::new());
        }
        let micros = |duration: std::time::Duration| i64::try_from(duration.as_micros()).unwrap_or(i64::MAX);
        let erasure = deadline.saturating_add(micros(self.options.retired_generation_grace));
        let mut obligations = vec![
            Obligation { at: Timestamp(deadline), reason: ObligationReason::RetirementDeadline },
            Obligation { at: Timestamp(erasure), reason: ObligationReason::ErasureDeadline },
        ];
        if !self.notice_laggards(Some(retired)).await?.is_empty() {
            let next = (self.clock)().0.saturating_add(micros(self.options.collection_grace)).min(erasure);
            obligations.push(Obligation { at: Timestamp(next), reason: ObligationReason::WakeLaggards });
        }
        Ok(obligations)
    }
}
