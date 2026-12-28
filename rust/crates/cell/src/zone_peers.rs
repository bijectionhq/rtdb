//! The control plane's side of the zone peer cache (storage `peer_cache`): which of the zone's nodes and workers
//! serve their disk caches, the identity each cache is ranked by, and the verified listener this process serves its
//! own cache on.
//!
//! The peer cache is a pure hint. A peer answers only from its own caches and every byte it returns is checked against
//! the object's published digest or opened under its keys, so a stale roster, a wrong zone or a forged member record costs a
//! slower read, never a wrong one.

#[path = "zone_peers_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_peers_step;
use zone_peers_step as step;

use std::sync::Arc;

use rtdb_identity_records::{Certified, member::MemberAddress};
use rtdb_read_tiers::{peer_cache::ZonePeers, peer_server::PeerRoster};
use rtdb_store::register::{Cell, Pool};
use rtdb_domain::{names::NodeId};

use rtdb_cell_membership::membership::Membership;

/// The zone's peer-cache addresses from the pool's current membership version.
pub struct RosterPeers {
    wall: Arc<dyn bijection_effects::WallClock>,
    membership: Arc<Membership>,
    cell: Cell,
    pool: Pool,
    zone: String,
}

impl RosterPeers {
    pub fn new(
        membership: Arc<Membership>, cell: Cell, pool: Pool, zone: String, wall: Arc<dyn bijection_effects::WallClock>,
    ) -> Arc<Self> {
        Arc::new(Self { membership, cell, pool, zone, wall })
    }
}

impl PeerRoster for RosterPeers {
    /// Whether the pool's current membership holds `peer` as a live writer or worker. Without a current view it holds nobody,
    /// so an asker reads the provider.
    fn admits(&self, peer: &Certified) -> bool {
        step::admitted(self.membership.pool(&self.pool).map(|view| {
            view.admits_member(&self.cell, &self.pool, peer, rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()))
        }))
    }

    fn route(&self, cache: NodeId) -> Option<MemberAddress> {
        step::routed(self.membership.pool(&self.pool).map(|view| {
            view.cache_route(&self.zone, cache, rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()))
        }))
    }
}

impl ZonePeers for RosterPeers {
    fn peers(&self) -> Vec<NodeId> {
        step::roster(self.membership.pool(&self.pool).map(|snapshot| {
            snapshot.cache_peers(&self.zone, rtdb_cell_registers::timing::wall_millis(self.wall.as_ref()))
        }))
    }
}
