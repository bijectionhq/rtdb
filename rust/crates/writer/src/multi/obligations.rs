//! The obligations computed from the current folded head.

use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet, Owing};
use rtdb_types::Result;

use super::erasure::ErasureView;

impl ErasureView<'_> {
    /// What the database owes from its folded head: its open erases' job, the destroy of a revoked custody group's
    /// key ([`ErasureView::revocation_owed`]), and a Store closure scan that can progress. A closure scan the head
    /// cannot be read for is owed. Writes nothing.
    pub async fn obligations(&self) -> Result<ObligationSet> {
        let revoke = self.revocation_owed_checked().await;
        let closure = self.database.write_view().store_closure_owed().await.unwrap_or(true);
        let state = self.database.state();
        let through = state.coordinates.position(state.head)?;
        let meta = &state.transactions.head().meta;
        let now = meta.head().system_time;
        let obligations = meta.erasure().earliest_erase_by(u64::MAX).is_some()
            .then_some(Obligation { at: now, reason: ObligationReason::Erase })
            .into_iter()
            .chain(revoke.then_some(Obligation { at: now, reason: ObligationReason::Revoke }))
            .chain(closure.then_some(Obligation { at: now, reason: ObligationReason::Closure }))
            .collect();
        Ok(ObligationSet { through, obligations })
    }

    /// What the database owes while no writer may be running. `root_moved` says whether this writer cut a root past the
    /// one it opened from.
    pub async fn owing(&self, root_moved: bool) -> Result<Owing> {
        let now = (self.database.clock)();
        let obligations = self.obligations().await?;
        let meta = &self.database.state().transactions.head().meta;
        Ok(Owing {
            now, obligations, root_moved, runs_source: meta.running_source().is_some(),
            pin_expiries: meta.live_pins(None).map(|(_, pin)| pin.expires).collect(),
        })
    }
}
