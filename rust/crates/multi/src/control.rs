use std::{sync::Arc, time::Duration};

use rtdb_cell::control::{ACT_TIMEOUT, ControlHandler, ControlPlane};
use rtdb_cell::peer::{self, Dialer};
use rtdb_identity::{Clock as _, NodeIdentity};
use rtdb_native_api::grant_roots::GrantRootAdmin;
use rtdb_store::directory::{Cell, NodeId, Pool};
use rtdb_cell::{
    membership::MembershipClient,
    registers::{Registers, member::{MemberRecord, MemberRole}},
};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct RootAdmin(Arc<ControlPlane>);

#[async_trait::async_trait]
impl GrantRootAdmin for RootAdmin {
    async fn edit(&self, pool: &str, version: u64, edit: rtdb_trust::capability::RootEdit) -> Result<()> {
        self.0.edit_grant_root(pool, version, edit).await
    }
}

/// Runs the operator API under the control pool's identity.
pub async fn run_control(
    identity: NodeIdentity, store: Arc<dyn rtdb_store::ObjectStore>, listener: TcpListener, addr: String, clock: &'static dyn rtdb_budget::runtime::HostClock, cancellation: CancellationToken,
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
    let membership_client = MembershipClient::new(cell.as_str(), identity.trust().clone())?;
    let member_cancel = cancellation.child_token();
    let member = {
        let registers = registers.clone();
        let cancellation = member_cancel.clone();
        let advertisement = MemberRecord {
            role: MemberRole::Node, zone: "control".into(), addr, key_digest: rtdb_cell::routing::writer_key_hex(identity.key().digest()),
            cache: None, peer_cache: None, reads_up_to: rtdb_format::FORMAT_VERSION,
            draining: false, utilization: 0.0, expires_at: 0,
        };
        let node = NodeId::new(identity.node().to_string());
        tokio::spawn(async move {
            advertise_control(&registers, node, advertisement, clock, cancellation).await
        })
    };
    let membership_cancel = cancellation.child_token();
    let refresh = tokio::spawn(async move {
        rtdb_cell::membership::run_cell(&membership, &membership_registers, &membership_client, &clock, membership_cancel).await;
    });
    let (operator_http2, incoming) = tokio::sync::mpsc::channel(32);
    let admin = rtdb_flight_sql::serve_root_admin(Arc::new(RootAdmin(plane.clone())), incoming, cancellation.clone());
    let peers = peer::serve(listener, identity, peer_clock, Arc::new(ControlHandler { plane, operator_http2 }), cancellation);
    let served = tokio::try_join!(peers, admin).map(|((), ())| ());
    refresh.abort();
    member_cancel.cancel();
    let _ = tokio::join!(refresh, member);
    served
}

async fn advertise_control(
    registers: &Registers, node: NodeId,
    mut record: MemberRecord, clock: &'static dyn rtdb_budget::runtime::HostClock, cancellation: CancellationToken,
) {
    const HEARTBEAT: Duration = Duration::from_secs(5);
    let pool = Pool::new(rtdb_identity::CONTROL_POOL);
    let mut tick = tokio::time::interval(HEARTBEAT);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let members = registers.members();
    let mut cursor = rtdb_cell::registers::ring_position(node.as_str());
    cancellation.run_until_cancelled(async {
        loop {
            tick.tick().await;
            let now = clock.unix_millis();
            record.expires_at = now.saturating_add(3 * HEARTBEAT.as_millis() as i64);
            if let Err(error) = members.advertise_control(&node, &record).await {
                tracing::warn!(code = %error.code, "Could not advertise the control replica");
            }
            match members.ring_from(&pool, &cursor, 8).await {
                Ok(page) => for key in page {
                    cursor = format!("{}/{}", key.ring, key.node.as_str());
                    if let Err(error) = members.expire_control(&key, now).await {
                        tracing::warn!(code = %error.code, "Could not retire an expired control advertisement");
                    }
                },
                Err(error) => tracing::warn!(code = %error.code, "Could not read the control ring"),
            }
        }
    }).await;
    record.expires_at = clock.unix_millis();
    let _ = tokio::time::timeout(HEARTBEAT, async {
        if let Ok(key) = members.advertise_control(&node, &record).await {
            members.expire_control(&key, record.expires_at).await?;
        }
        Ok::<(), Anomaly>(())
    }).await;
}
