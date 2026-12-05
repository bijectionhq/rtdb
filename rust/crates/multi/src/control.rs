use std::sync::Arc;

use rtdb_cell::control::{ACT_TIMEOUT, ControlHandler, ControlPlane};
use rtdb_cell::peer::{self, Dialer};
use rtdb_identity::NodeIdentity;
use rtdb_native_api::grant_roots::GrantRootAdmin;
use rtdb_store::directory::Cell;
use rtdb_cell::registers::Registers;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct RootAdmin(Arc<ControlPlane>);

#[async_trait::async_trait]
impl GrantRootAdmin for RootAdmin {
    async fn edit(&self, pool: &str, version: u64, edit: rtdb_identity::capability::RootEdit) -> Result<()> {
        self.0.edit_grant_root(pool, version, edit).await
    }
}

/// Runs the operator API under the control pool's identity.
pub async fn run_control(
    identity: NodeIdentity, store: Arc<dyn rtdb_store::ObjectStore>, listener: TcpListener, clock: &'static dyn rtdb_budget::runtime::HostClock, cancellation: CancellationToken,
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
    let membership_client = rtdb_cell::membership::MembershipClient::new(cell.as_str(), identity.trust().clone())?;
    let membership_cancel = cancellation.child_token();
    let refresh = tokio::spawn(async move {
        rtdb_cell::membership::run_cell(&membership, &membership_registers, &membership_client, &clock, membership_cancel).await;
    });
    let disposal = {
        let plane = plane.clone();
        let cancellation = cancellation.child_token();
        tokio::spawn(async move { plane.run_register_disposal(cancellation).await })
    };
    let (operator_http2, incoming) = tokio::sync::mpsc::channel(32);
    let admin = rtdb_flight_sql::serve_root_admin(Arc::new(RootAdmin(plane.clone())), incoming, cancellation.clone());
    let peers = peer::serve(listener, identity, peer_clock, Arc::new(ControlHandler { plane, operator_http2 }), cancellation);
    let served = tokio::try_join!(peers, admin).map(|((), ())| ());
    refresh.abort();
    disposal.abort();
    let _ = tokio::join!(refresh, disposal);
    served
}
