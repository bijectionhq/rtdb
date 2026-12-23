//! Which Control processes a node takes orders from. A certificate says that a process may be Control, and only a live entry
//! of the cell's Control roster says that it still is.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_cell_membership::membership::Membership;
use rtdb_cell_records::{records::ControlRecords, timing::wall_millis};
use rtdb_effects::HeldSince;
use rtdb_identity::Certified;
use rtdb_store::register::{Cell, Millis, NodeId};
use rtdb_value::error::{Anomaly, Result};

/// One entry of the roster as a node read it.
struct Entry {
    expires_at: Millis,
    read: HeldSince,
    /// What the lease had left at the read.
    left: Duration,
}

/// How recent the roster entry behind a request of Control has to be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Seen {
    /// Read for this very request, so a process that has left the roster is refused at once. Whatever changes something or
    /// hands out a key needs this.
    Now,
    /// Read before, while the lease that it stated has not ended. Enough for a read.
    Kept,
}

/// Passive Object: the roster entries that this node has read. A read of Control uses an entry again until the lease that it
/// states ends, so it costs no roster read. An order always costs one.
pub struct ControlEntries {
    records: ControlRecords,
    cell: Cell,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
    held: parking_lot::Mutex<BTreeMap<NodeId, Entry>>,
}

impl ControlEntries {
    pub fn new(records: ControlRecords, cell: Cell, wall: Arc<dyn WallClock>, monotonic: Arc<dyn Monotonic>) -> Self {
        Self { records, cell, wall, monotonic, held: parking_lot::Mutex::default() }
    }

    /// Admits a request of `peer` as one of a live Control process of this cell.
    pub(crate) async fn require(&self, peer: &Certified, seen: Seen) -> Result<()> {
        if !Membership::certified_control(&self.cell, peer) {
            return Err(super::unauthenticated());
        }
        let node = NodeId::new(peer.node.to_string());
        if self.holds(&node, peer, seen) {
            return Ok(());
        }
        let read = HeldSince::now(&self.monotonic);
        let now = wall_millis(self.wall.as_ref());
        let lease = Membership::control_lease(&self.records, &self.cell, self.wall.as_ref(), peer).await.map_err(|error| {
            tracing::warn!(node = node.as_str(), code = %error.code, "The Control roster could not be read, so an order of Control was refused");
            unseen("The Control roster cannot be read; retry")
        })?;
        let expires_at = lease.ok_or_else(|| unseen("The Control roster holds no live entry of the sender; retry once it is registered"))?;
        let left = Duration::from_millis(u64::try_from(expires_at.saturating_sub(now)).unwrap_or(0));
        let mut held = self.held.lock();
        held.retain(|_, entry| entry.read.elapsed(&self.monotonic) < entry.left);
        held.insert(node, Entry { expires_at, read, left });
        Ok(())
    }

    fn holds(&self, node: &NodeId, peer: &Certified, seen: Seen) -> bool {
        self.held.lock().get(node).is_some_and(|entry| {
            let within_read = seen == Seen::Kept && entry.read.elapsed(&self.monotonic) < entry.left;
            Membership::held_entry_admits(&self.cell, peer, entry.expires_at, wall_millis(self.wall.as_ref()), within_read)
        })
    }
}

fn unseen(message: &str) -> Anomaly { Anomaly::from_code(rtdb_cell_records::errors::CONTROL_UNSEEN, message) }

#[cfg(test)]
mod tests;
