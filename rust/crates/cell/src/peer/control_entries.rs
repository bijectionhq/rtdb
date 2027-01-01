//! Which Control processes a node takes orders from. A certificate says that a process may be Control, and only a live entry
//! of the cell's Control roster says that it still is.

use std::collections::BTreeMap;
use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;

#[path = "control_entries_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_entries_step;
use control_entries_step::{self as step, Failure};

use bijection_effects::{Monotonic, WallClock};
use rtdb_cell_membership::membership::Membership;
use rtdb_cell_registers::{records::ControlRecords, timing::wall_millis};
use rtdb_effects::HeldSince;
use rtdb_identity_records::Certified;
use rtdb_store::register::{Cell, Millis, NodeId};
use rtdb_value::error::{Anomaly, Result};

pub(crate) use super::order_step::Seen;
use super::order_step::{permits_cache, remaining_millis, within_lifetime};

/// One entry of the roster as a node read it.
struct Entry {
    expires_at: Millis,
    read: HeldSince,
    /// What the lease had left at the read.
    left_ns: u128,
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
        let cached = step::read_mode(Membership::certified_control(&self.cell, peer), permits_cache(seen))
            .ok_or_else(super::unauthenticated)?;
        let node = NodeId::new(peer.node.to_string());
        if !step::needs_roster(self.held_admission(&node, peer, cached)) {
            return Ok(());
        }
        let read = HeldSince::now(&self.monotonic);
        let now = wall_millis(self.wall.as_ref());
        let lease = Membership::control_lease(&self.records, &self.cell, self.wall.as_ref(), peer).await.map_err(|error| {
            tracing::warn!(node = node.as_str(), code = error.code.name, "The Control roster could not be read, so an order of Control was refused");
        });
        let expires_at = step::roster_deadline(lease).map_err(|failure| match failure {
            Failure::Unread => unseen("The Control roster cannot be read; retry"),
            Failure::Missing => unseen("The Control roster holds no live entry of the sender; retry once it is registered"),
        })?;
        let left_ns = step::budget_nanos(remaining_millis(expires_at, now));
        let mut held = self.held.lock();
        held.retain(|_, entry| within_lifetime(entry.read.elapsed(&self.monotonic).as_nanos(), entry.left_ns));
        held.insert(node, Entry { expires_at, read, left_ns });
        Ok(())
    }

    fn held_admission(&self, node: &NodeId, peer: &Certified, cached: bool) -> Option<bool> {
        self.held.lock().get(node).map(|entry| {
            let age = step::cache_age(cached, || entry.read.elapsed(&self.monotonic).as_nanos());
            let within_read = step::age_allows(age, entry.left_ns);
            Membership::held_entry_admits(&self.cell, peer, entry.expires_at, wall_millis(self.wall.as_ref()), within_read)
        })
    }
}

fn unseen(message: &str) -> Anomaly { Anomaly::from_code(rtdb_cell_registers::errors::CONTROL_UNSEEN, message) }

#[cfg(test)]
mod tests;
