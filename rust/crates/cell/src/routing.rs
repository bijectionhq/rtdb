//! Passive routing port for `rtdb-edge` (`RoutingPort`, Pass C §2, §4, I05-29).
//!
//! Resolves database names through [`ControlRecords`] routes and [`PoolMembership`] without
//! shadowing `rtdb-edge` or duplicating hex digest helpers.

use std::sync::Arc;

use rtdb_budget::runtime::HostClock;
use rtdb_identity::Clock as _;
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::membership::pool::{MemberStatus, PoolMembership};
use crate::name::DatabaseName;
use crate::records::{ControlRecords, MemberRecord};

/// Canonical lowercase hex formatting of a 32-byte writer key digest (I05-29: one helper).
pub fn writer_key_hex(digest: [u8; 32]) -> String {
    rtdb_value::ordered_hex::hex_bytes(&digest)
}

/// Passive routing facade consumed by `rtdb-edge`.
pub struct RoutingPort {
    clock: &'static dyn HostClock,
    cell: Cell,
    records: ControlRecords,
    membership: Arc<PoolMembership>,
}

impl RoutingPort {
    pub fn new(
        clock: &'static dyn HostClock,
        cell: Cell,
        records: ControlRecords,
        membership: Arc<PoolMembership>,
    ) -> Self {
        Self { clock, cell, records, membership }
    }

    /// Resolves the pool `name` currently routes to.
    pub async fn pool_of(&self, name: &DatabaseName) -> Result<Pool> {
        let key = self.records.route_key(&self.cell, name)?;
        let Some(tagged) = self.records.routes().read(&key).await? else {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb.multi/unknown-name",
                format!("{name} has no route"),
            ));
        };
        Ok(tagged.value.pool)
    }

    /// Ranked placement candidates for `db`, filtered by `required_format`.
    pub fn candidates(&self, db: Db, required_format: Option<u32>) -> Option<Vec<MemberRecord>> {
        let now = self.clock.unix_millis();
        self.membership.candidates(&db.to_string(), now, required_format)
    }

    /// Resolves a redirect writer key through [`PoolMembership`], preserving `Live | Absent | Unknown`.
    pub fn redirect_target(&self, writer_key: [u8; 32]) -> MemberStatus {
        self.membership.by_writer_key(writer_key, self.clock.unix_millis())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::records::{MemberRole, PoolSnapshotRecord, RouteRecord};
    use rtdb_identity::SystemClock;
    use rtdb_store::directory::NodeId;
    use rtdb_testkit::memory_store::MemoryStore;
    use uuid::Uuid;

    #[tokio::test]
    async fn routing_port_resolves_routes_and_format_filtered_candidates() {
        let records = ControlRecords::new(Arc::new(MemoryStore::default()));
        let cell = Cell::new("c1");
        let name = DatabaseName::parse("orders").unwrap();
        let route_key = records.route_key(&cell, &name).unwrap();
        records
            .routes()
            .create(&route_key, &RouteRecord { pool: Pool::new("p1"), generation: Uuid::from_u128(1), claimant: None })
            .await
            .unwrap();

        let membership = Arc::new(PoolMembership::new(60_000));
        let now = SystemClock.unix_millis();
        membership.install(PoolSnapshotRecord {
            version: 1,
            updated_at_millis: now,
            members: vec![MemberRecord {
                node: NodeId::new("n1"),
                zone: "z1".into(),
                role: MemberRole::Node {
                    writer_key: [0xab; 32],
                    addr: "10.0.0.1:1".into(),
                    peer_cache: None,
                    cache: None,
                    reads_up_to: 228,
                    draining: false,
                    utilization: 0.0,
                },
                expires_at_millis: now + 30_000,
            }],
        });

        let port = RoutingPort::new(&SystemClock, cell, records, membership);
        assert_eq!(port.pool_of(&name).await.unwrap(), Pool::new("p1"));
        assert_eq!(port.candidates(Db(Uuid::from_u128(1)), Some(228)).unwrap().len(), 1);
        assert!(port.candidates(Db(Uuid::from_u128(1)), Some(229)).unwrap().is_empty());
        assert!(matches!(port.redirect_target([0xab; 32]), MemberStatus::Live(_)));
        assert_eq!(writer_key_hex([0xab; 32]).len(), 64);
    }
}
