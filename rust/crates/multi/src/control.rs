use std::sync::Arc;

use rtdb_cell::control::{ACT_TIMEOUT, ControlHandler, ControlPlane};
use rtdb_cell::peer::{self, Dialer};
use rtdb_identity::NodeIdentity;
use rtdb_store::directory::{Cell, Registers};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

/// Runs the operator API under the control pool's identity.
pub async fn run_control(
    identity: NodeIdentity, store: Arc<dyn rtdb_store::directory::ConditionalStore>, listener: TcpListener, clock: &'static dyn rtdb_types::HostClock, cancellation: CancellationToken,
) -> Result<()> {
    if !identity.scope().is_control() {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/control-pool", "The control process needs a certificate of the cell's control pool"));
    }
    let cell = Cell::new(identity.scope().cell.to_string());
    let peer_clock = Arc::new(clock);
    let dialer = Dialer::new(identity.clone(), ACT_TIMEOUT, peer_clock.clone())?;
    let plane = ControlPlane::new(store.clone(), cell.clone(), dialer, clock);
    let registers = Registers::new(store);
    let membership = Arc::clone(plane.membership());
    let membership_registers = registers.clone();
    let membership_cancel = cancellation.child_token();
    let refresh = tokio::spawn(async move { membership.run_cell(&membership_registers, membership_cancel).await; });
    let served = peer::serve(listener, identity, peer_clock, Arc::new(ControlHandler { plane }), cancellation).await;
    refresh.abort();
    let _ = refresh.await;
    served
}
