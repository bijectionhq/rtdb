use std::{sync::Arc, time::Duration};

use rtdb_cell::control::{ACT_TIMEOUT, ControlHandler, ControlPlane};
use rtdb_cell::membership::{
    MembershipClient,
    agent::{MembershipAgent, MembershipConfig, StatelessDrain},
};
use rtdb_cell::peer::{self, Dialer};
use rtdb_cell::records::{ControlRecords, MemberRole};
use rtdb_cell::registers::Registers;
use rtdb_identity::NodeIdentity;
use rtdb_native_api::grant_roots::GrantRootAdmin;
use rtdb_store::directory::{Cell, NodeId, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct RootAdmin(Arc<ControlPlane>);

#[async_trait::async_trait]
impl GrantRootAdmin for RootAdmin {
    async fn edit(&self, pool: &str, version: u64, transition: rtdb_trust::capability::RootTransition) -> Result<()> {
        self.0.edit_grant_root(pool, version, transition).await
    }
}

/// Runs the operator API under the control pool's identity (Pass C §3.3, I05-36: wiring only).
pub async fn run_control(
    identity: NodeIdentity, store: Arc<dyn rtdb_store::ObjectStore>, listener: TcpListener, addr: String, effects: &rtdb_effects::Effects, cancellation: CancellationToken,
) -> Result<()> {
    if !identity.scope().is_control() {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/control-pool", "The control process needs a certificate of the cell's control pool"));
    }
    let cell = Cell::new(identity.scope().cell.to_string());
    let peer_wall = Arc::clone(effects.wall());
    let dialer = Dialer::new(identity.clone(), ACT_TIMEOUT, Arc::clone(&peer_wall))?;
    let plane = ControlPlane::new(store.clone(), cell.clone(), dialer, Arc::clone(effects.monotonic()), Arc::clone(&peer_wall));
    let registers = Registers::new(store.clone());
    let membership = Arc::clone(plane.membership());
    let membership_registers = registers.clone();
    let membership_client = MembershipClient::new(cell.as_str(), identity.trust().clone())?;
    let member_cancel = cancellation.child_token();
    let member_agent = Arc::new(MembershipAgent::new(
        Arc::clone(&peer_wall),
        Pool::new(rtdb_identity::CONTROL_POOL),
        NodeId::new(identity.node().to_string()),
        "control".into(),
        MemberRole::Control { addr },
        MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5))?,
        ControlRecords::new(store),
        Arc::new(StatelessDrain),
    ));
    let member = {
        let cancellation = member_cancel.clone();
        tokio::spawn(async move {
            let _ = member_agent.run(|| true, cancellation).await;
        })
    };
    let membership_cancel = cancellation.child_token();
    let refresh_wall = Arc::clone(&peer_wall);
    let refresh = tokio::spawn(async move {
        rtdb_cell::membership::run_cell(&membership, &membership_registers, &membership_client, refresh_wall.as_ref(), membership_cancel).await;
    });
    let (operator_http2, incoming) = tokio::sync::mpsc::channel(32);
    let admin = rtdb_flight_sql::serve_root_admin(Arc::new(RootAdmin(plane.clone())), incoming, cancellation.clone());
    let peers = peer::serve(listener, identity, peer_wall, Arc::new(ControlHandler { plane, operator_http2 }), cancellation);
    let served = tokio::try_join!(peers, admin).map(|((), ())| ());
    refresh.abort();
    member_cancel.cancel();
    let _ = tokio::join!(refresh, member);
    served
}
