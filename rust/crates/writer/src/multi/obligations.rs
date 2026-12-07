//! The obligations computed from the current folded head.

use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_log::{Due, WitnessedDeadline};
use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet, Owing};
use rtdb_value::error::Result;

use super::erasure::ErasureView;

impl ErasureView<'_> {
    /// What the database owes from its folded head: its open erases' job, the destroy of a revoked custody group's
    /// key ([`ErasureView::revocation_owed`]), and a Store closure scan that can progress. A closure scan the head
    /// cannot be read for is owed. Writes nothing and reads no clock.
    pub async fn obligations(&self) -> Result<ObligationSet> {
        let revoke = self.revocation_owed_checked().await;
        let closure = self.database.write_view().store_closure_owed().await.unwrap_or(true);
        let state = self.database.state();
        let through = state.stream.version(state.head)?.0;
        let meta = &state.transactions.head().meta;
        let obligations = meta.earliest_erase_by(u64::MAX).is_some()
            .then_some(Obligation { due: Due::Now, reason: ObligationReason::Erase })
            .into_iter()
            .chain(revoke.then_some(Obligation { due: Due::Now, reason: ObligationReason::Revoke }))
            .chain(closure.then_some(Obligation { due: Due::Now, reason: ObligationReason::Closure }))
            .collect();
        Ok(ObligationSet { through, obligations })
    }

    /// What the database owes while no writer may be running. `root_moved` says whether this writer cut a root past the
    /// one it opened from. Reads no clock.
    pub async fn owing(&self, root_moved: bool) -> Result<Owing> {
        let obligations = self.obligations().await?;
        let meta = &self.database.state().transactions.head().meta;
        Ok(Owing {
            obligations,
            root_moved,
            pin_expiries: meta.live_pins(None).map(|(_, pin)| WitnessedDeadline::at(pin.expires)).collect(),
        })
    }
}
