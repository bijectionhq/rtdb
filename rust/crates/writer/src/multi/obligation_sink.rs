//! The control plane's port for the durable due items that wake a parked database when an obligation falls due.

use super::erasure::ErasureView;

impl ErasureView<'_> {
    /// Hands the sink what the database owes now. A failure is an incident rather than the caller's error: the commit
    /// is durable, and the next `reclaim_keys` or the control plane's tend arms the items again.
    pub(super) async fn arm_obligations(&self) {
        if let Some(reporter) = self.database.options.due_reporter.clone() {
            if let Ok(obligations) = self.obligations().await {
                let meta = &self.database.state().transactions.head().meta;
                let head_version = self.database.seat.epoch.map_or(0, |a| a.epoch.0);
                let input = crate::due::DeriveInput {
                    has_open_erase: obligations.obligations.iter().any(|o| o.reason == rtdb_store::directory::obligations::ObligationReason::Erase),
                    needs_revoke: obligations.obligations.iter().any(|o| o.reason == rtdb_store::directory::obligations::ObligationReason::Revoke),
                    needs_closure: obligations.obligations.iter().any(|o| o.reason == rtdb_store::directory::obligations::ObligationReason::Closure),
                    earliest_pin_expiry_micros: meta.live_pins(None).map(|(_, pin)| pin.expires.0).min(),
                    ..crate::due::DeriveInput::default()
                };
                let set = crate::due::derive(&input, crate::due::Disposition::Serving);
                let position = crate::due::ReportPosition::sealed(head_version, obligations.through);
                if let Err(error) = reporter.report(self.database.options.database, position, &set).await {
                    tracing::error!(
                        metric = "rtdb_obligation_arm_failed", db_id = %self.database.options.database, %error,
                        "The control plane did not accept this database's due report",
                    );
                }
            }
        }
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
pub(super) fn revoked_groups(request: &rtdb_tx::transact::Transact) -> std::collections::BTreeSet<rtdb_fold_persisted::custody_release::CustodyGroupId> {
    request.ops.iter().chain(&request.otherwise)
        .filter_map(|op| match op {
            rtdb_tx::transact::Op::RevokeCustodyGroup { group, .. } => Some(*group),
            _ => None,
        })
        .collect()
}
