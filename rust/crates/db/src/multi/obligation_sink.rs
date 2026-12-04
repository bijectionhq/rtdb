//! The control plane's port for the durable due items that wake a parked database when an obligation falls due.

use futures::future::BoxFuture;
use rtdb_types::Result;
use uuid::Uuid;

use super::{erasure::ErasureView, ObligationSet};

/// Arms the control plane's due items for a database. A writer calls it after each durable commit that changes what
/// the database owes (an erase, or the `EraseRecorded` that arms it) and before that commit is acknowledged to its caller.
pub trait ObligationSink: Send + Sync {
    /// `set` is the database's full current set from `ErasureView::obligations`, never a delta: the planner sets each
    /// `(database, reason)` item to the minimum over the sets it receives, so a delta holding only a later deadline
    /// would skip an earlier one.
    /// The exceptions: a set holding only `ObligationReason::Collect`, which a root cut arms by itself, since no fold
    /// carries it, so no full set ever would, and which a revocation arms beside the key destroy it owes; a set holding only `ObligationReason::Revoke`, which a writer whose
    /// destroy of a revoked custody key failed arms at once, before any full set is folded, and which a writer arms on
    /// each descendant of a database whose revocation it records; and a set holding only `ObligationReason::Erase`, at `through` 0, which a
    /// descendant's writer arms for an ancestor whose erase job failed for the descendant's new root.
    fn arm(&self, database: Uuid, set: &ObligationSet) -> BoxFuture<'_, Result<()>>;
}

impl ErasureView<'_> {
    /// Hands the sink what the database owes now. A failure is an incident rather than the caller's error: the commit
    /// is durable, and the next `reclaim_keys` or the control plane's tend arms the items again.
    pub(super) async fn arm_obligations(&self) {
        let Some(sink) = self.database.options.obligation_sink.clone() else { return };
        let armed = match self.obligations().await {
            Ok(set) => sink.arm(self.database.options.database, &set).await,
            Err(error) => Err(error),
        };
        if let Err(error) = armed {
            tracing::error!(
                metric = "rtdb_obligation_arm_failed", db_id = %self.database.options.database, %error,
                "The control plane did not arm this database's obligations; the next reclaim pass or tend arms them",
            );
        }
    }
}

/// The custody groups `request` may revoke, in either branch, which change what the database owes once it commits.
pub(super) fn revoked_groups(request: &rtdb_tx::transact::Transact) -> std::collections::BTreeSet<rtdb_tx::transact::CustodyGroupId> {
    request.ops.iter().chain(&request.otherwise)
        .filter_map(|op| match op {
            rtdb_tx::transact::Op::RevokeCustodyGroup { group, .. } => Some(*group),
            _ => None,
        })
        .collect()
}
