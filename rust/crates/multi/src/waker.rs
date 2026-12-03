//! The control plane's side of `rtdb_db::DescendantWaker`: a writer's reclaim pass asks it to start a parked
//! descendant that has not applied one of the writer's erasure notices. It arms a create-only `due/` timer for the
//! descendant (`DueKind::Erasure`, due now) in this node's pool; the pool's timer runner fires it, re-reads the head
//! and wakes the database, whose open folds and applies what it owes (`cell::timers`). A timer never acts outside
//! its pool: a descendant moved to another pool has a head that is `End{successor}` here, which the runner leaves,
//! and the parent's next reclaim pass asks again.
//!
//! `wake` is synchronous and called from inside the reclaim pass, so it only spawns the arm. A failed arm is logged:
//! the pass asks again once per collection pass, and the timer is idempotent, so a repeat is one marker.

use std::sync::Arc;

use rtdb_db::{DescendantWaker, WakeReason};
use rtdb_directory::{Db, DueKind, DueMarker, Millis, Pool, Registers, now_ms};
use uuid::Uuid;

pub struct PoolWaker {
    registers: Registers,
    /// This node's pool: fork children start in their parent's pool, and only its timers are this node's to arm.
    pool: Pool,
    /// Who armed the timer, for audit.
    node: String,
}

impl PoolWaker {
    pub fn new(registers: Registers, pool: Pool, node: String) -> Arc<Self> { Arc::new(Self { registers, pool, node }) }

    /// The timer a wake of `descendant` arms, due at `now`.
    pub fn marker(&self, descendant: Uuid, now: Millis) -> DueMarker {
        DueMarker::of_db(self.pool.clone(), now, DueKind::Erasure, Db(descendant))
    }
}

impl DescendantWaker for PoolWaker {
    fn wake(&self, inc: Uuid, reason: WakeReason) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(%inc, ?reason, "No runtime to arm a descendant's timer on; the next reclaim pass asks again");
            return;
        };
        let (registers, marker, node) = (self.registers.clone(), self.marker(inc, now_ms()), self.node.clone());
        runtime.spawn(async move {
            match registers.arm(&marker, &node).await {
                Ok(()) => tracing::debug!(target: "rtdb_multi::waker", %inc, ?reason, key = %marker.key(), "Armed a descendant's wake"),
                Err(error) => tracing::warn!(target: "rtdb_multi::waker", %inc, ?reason, code = %error.code,
                    "Could not arm a descendant's wake; the parent's next reclaim pass asks again"),
            }
        });
    }
}
