//! The control plane's side of `rtdb_db::DescendantWaker`: a holder's reclaim pass asks it to start a parked descendant
//! that has not applied one of the holder's erasure notices, and it does so as `Activate` in the descendant's pool,
//! through the same walk ingress and the deadlines class use (SPEC §5.1, §5.13).
//!
//! The descendant's pool is the writer scope of its log's placement, as the keepers report it (`head_lin`), which is
//! where `activate_verdict` sends a `Gone{rescope}` too. A log this node may not read falls back to the node's own pool,
//! where fork children start.
//!
//! `wake` is synchronous and called from inside the reclaim pass, so it only spawns the request. A failure is logged:
//! the pass asks again once per collection grace, and the parent's `WakeLaggards` obligation keeps a due item armed
//! while the descendant lags.

use std::sync::Arc;

use rtdb_db::{DescendantWaker, WakeReason};
use rtdb_directory::{Pool, Table};
use rtdb_identity::NodeIdentity;
use rtdb_journal_logkeeper::Keepers;
use rtdb_types::Result;
use uuid::Uuid;

use crate::ingress::{Ingress, IngressOptions};
use crate::peer::{Dialer, Inc, stream};

pub struct PoolWaker {
    ingress: Arc<Ingress>,
    keepers: Keepers,
    /// This node's pool: where a descendant whose log this node cannot read is activated.
    own: Pool,
}

impl PoolWaker {
    /// A waker that activates with `identity`'s node certificate (the `Node` role may send `Activate`).
    pub fn new(identity: &NodeIdentity, table: Arc<dyn Table>, keepers: Keepers) -> Result<Arc<Self>> {
        let options = IngressOptions::default();
        let ingress = Ingress::new(table, Dialer::new(identity.clone(), options.peer_timeout)?, options)?;
        let own = crate::candidates::own_pool(&identity.scope())?;
        Ok(Arc::new(Self { ingress, keepers, own }))
    }
}

impl DescendantWaker for PoolWaker {
    fn wake(&self, inc: Uuid, reason: WakeReason) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(%inc, ?reason, "No runtime to wake a descendant on; the next reclaim pass asks again");
            return;
        };
        let (ingress, keepers, own) = (Arc::clone(&self.ingress), self.keepers.clone(), self.own.clone());
        runtime.spawn(async move {
            let inc = Inc(inc);
            let pool = match keepers.log(stream(inc)).head_lin().await {
                Ok(head) => Pool::new(head.writer_scope.pool.as_str()),
                Err(error) => {
                    tracing::debug!(%inc, ?error, "Could not read the descendant's placement; waking it in this node's pool");
                    own
                }
            };
            match ingress.wake(&pool, inc).await {
                Ok(epoch) => tracing::debug!(target: "rtdb_multi::waker", %inc, ?reason, epoch, "Woke a descendant"),
                Err(error) => tracing::warn!(target: "rtdb_multi::waker", %inc, ?reason, pool = pool.as_str(), code = %error.code,
                    "Could not wake a descendant; the parent's next reclaim pass asks again"),
            }
        });
    }
}
