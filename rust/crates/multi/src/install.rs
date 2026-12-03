//! Lifecycle requests on a node: create, fork, drop, restore, salvage, move,
//! and the deadlines class's lifecycle fires (SPEC §5.7 to §5.9, §5.12,
//! §5.13).
//!
//! They arrive as `peer::Request::Lifecycle` on the node's peer channel, over
//! mutually authenticated TLS (P6). The peer's certificate is the only
//! credential (OD-SP1): it names `{node, cell, pool, role}` and never a
//! database, so there is no token, grant or permit. Operator tooling and the
//! RT reconciler run under the cell's `Reconcile` certificate; nodes forward
//! nothing. Every request is idempotent, so a retry after a dropped connection
//! is safe, and an answer of `Redirect` or `Elsewhere` asks the caller to send
//! the same request on.

use rtdb_identity::{Certified, Role};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::application::{Lifecycle, Outcome, Request};

/// Whether `peer` may make `request` of a node in `cell`.
pub fn admits(peer: &Certified, cell: &str, request: &Request) -> bool {
    if peer.scope.cell != cell {
        return false;
    }
    match request {
        Request::Create { .. }
        | Request::Fork { .. }
        | Request::Drop { .. }
        | Request::Restore { .. }
        | Request::RestoreAt { .. }
        | Request::Salvage { .. }
        | Request::Move { .. }
        | Request::Fire { .. }
        | Request::SetHistoryWindow { .. }
        | Request::RestorePoints { .. } => matches!(peer.role, Role::Reconcile),
    }
}

/// Answers one lifecycle request from `peer`.
pub async fn answer(lifecycle: &Lifecycle, peer: &Certified, request: Request) -> Result<Outcome> {
    if !admits(peer, lifecycle.cell().as_str(), &request) {
        return Err(Anomaly::new(
            AnomalyCategory::Forbidden,
            "rtdb.multi/lifecycle-forbidden",
            "The peer certificate does not authorize this lifecycle request",
        ));
    }
    lifecycle.handle(request).await
}
