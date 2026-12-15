//! The adapter handoff's placement. Storage's handoff on this node fences and withdraws the writer
//! (`SeatLifecycle::adapter_handoff`); this hook then asks the database's `rank` successor in the pool to seal over it
//! (`Request::SealHandoff`, `LifecycleActs::handoff`), so the adapter client never chooses where it lands.

use std::{sync::Arc, time::Duration};

use rtdb_store::register::{Cell, Db, NodeId as MemberNode, Pool};
use rtdb_effects::WallClock;
use logkeeper_contract::KeyDigest;
use rtdb_identity::NodeIdentity;
use rtdb_value::error::{Anomaly, Result};

use rtdb_cell_membership::{dispatch::DispatchBudget, membership::Membership};
use crate::peer::{Answer, Dialer, Request, Verdict};
use rtdb_value::coord::DatabaseId;

const SEAL_WITHIN: Duration = Duration::from_secs(30);

/// Asks a handed-off database's `rank` successor in this node's pool to seal over it. A successor that does not seal
/// leaves the database to the `awake` timer, as a planned move's target that does not take over does.
pub struct HandToSuccessor {
    wall: Arc<dyn WallClock>,
    membership: Arc<Membership>,
    pool: Pool,
    member: MemberNode,
    dialer: Dialer,
}

impl HandToSuccessor {
    pub fn new(network: Arc<dyn rtdb_net::Network>, identity: &NodeIdentity, membership: Arc<Membership>, wall: Arc<dyn WallClock>) -> Result<Self> {
        Ok(Self {
            membership,
            pool: crate::peer::own_pool(&identity.scope())?,
            member: MemberNode::new(identity.node().to_string()),
            dialer: Dialer::new(network, identity.clone(), SEAL_WITHIN, Arc::clone(&wall))?,
            wall,
        })
    }

    pub async fn handed_off(&self, database: [u8; 16], version: u64, last_writer: KeyDigest) {
        let database = DatabaseId(database);
        if let Err(error) = self.seal_successor(database, version, last_writer).await {
            tracing::warn!(code = %error.code, message = ?error.message, "A handoff's successor did not seal over it; the database wakes after q");
        }
    }

    async fn seal_successor(&self, db_id: DatabaseId, handed: u64, last_writer: KeyDigest) -> Result<()> {
        let budget = DispatchBudget::until(tokio::time::Instant::now() + SEAL_WITHIN);
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        let key = Db(db_id.uuid()).to_string();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let successor = self.membership.handoff_successor(&cell, &self.pool, &key, &self.member, now)
            .ok_or_else(|| Anomaly::from_code(
                rtdb_cell_records::errors::HANDOFF_SUCCESSOR, "No other node of the pool ranks for the database",
            ))?;
        let request = Request::SealHandoff { db_id, handed, last_writer };
        match self.dialer.request_writer_peer(&successor, &request, budget).await? {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            other => Err(Anomaly::from_code(rtdb_cell_records::errors::HANDOFF_SEAL, format!("{} did not seal over {db_id} ({other:?})", successor.addr()))),
        }
    }
}

impl std::fmt::Debug for HandToSuccessor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("HandToSuccessor").field("pool", &self.pool).field("member", &self.member).finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parking_lot::Mutex;
    use rtdb_cell_records::records::{MemberRecord, MemberRole};
    use rtdb_net::Network;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::peer::{Handler, write_frame};

    #[derive(Default)]
    struct Recorded(Mutex<Vec<Request>>);

    #[async_trait::async_trait]
    impl Handler for Recorded {
        async fn handle(&self, request: Request, mut channel: rtdb_identity::network_caps::CellChannel) {
            self.0.lock().push(request);
            let _ = write_frame(&mut channel, &Answer::Verdict(Verdict::Accept { scope: rtdb_cell_records::records::ServingScope {
                r#ref: rtdb_cell_records::records::ScopeRef {
                    database_id: rtdb_store::register::Db(uuid::Uuid::nil()), writer_epoch: 8,
                },
                pool: rtdb_store::register::Pool::new("p"), cell: rtdb_store::register::Cell::new("c"),
            } })).await;
        }
    }

    async fn certified(authority: &Arc<rtdb_identity::local::LocalAuthority>) -> NodeIdentity {
        let subject = rtdb_identity::NodeSubject::member(
            rtdb_domain::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            rtdb_identity::PoolAddress::new("cell", "pool").unwrap(),
        );
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    fn member(identity: &NodeIdentity, addr: String, expires_at_millis: i64) -> MemberRecord {
        MemberRecord {
            node: MemberNode::new(identity.node().to_string()),
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: identity.key().digest(),
                addr,
                client: None,
                serves_cache: false,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        }
    }

    #[tokio::test]
    async fn handoff_releases_the_pinned_frame_only_to_the_authenticated_rank_successor() {
        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let (old, successor, other) = (certified(&authority).await, certified(&authority).await, certified(&authority).await);
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(rtdb_net::NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        let recorded = Arc::new(Recorded::default());
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(crate::peer::serve(listener, network.monotonic().clone(), successor.clone(), Arc::clone(&wall), Arc::clone(&recorded) as Arc<dyn Handler>, cancellation.clone()));

        let database = DatabaseId::from_log_number(0x77);
        let membership = Arc::new(Membership::default());
        let hook = HandToSuccessor::new(network, &old, Arc::clone(&membership), Arc::clone(&wall)).unwrap();
        let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
        let expires = now + 60_000;
        let pool = Pool::new("pool");
        let source = member(&old, "[::1]:1".into(), expires);
        let correct = member(&successor, addr.clone(), expires);
        let last_writer = old.key().digest();
        let mut wrong_key = correct.clone();
        let MemberRole::Node { writer_key, .. } = &mut wrong_key.role else { unreachable!() };
        *writer_key = other.key().digest();
        for (index, wrong) in [member(&other, addr, expires), wrong_key].into_iter().enumerate() {
            let held = membership.pool(&pool);
            let view = rtdb_cell_membership::membership::PoolView::published(index as u64 + 1, now, expires, vec![source.clone(), wrong]);
            membership.install_fixture(&pool, held.as_deref(), view);
            let error = hook.seal_successor(database, 7, last_writer).await.unwrap_err();
            assert_eq!(error.code, rtdb_cell_records::errors::WRITER_MOVING);
            assert!(recorded.0.lock().is_empty());
        }
        let held = membership.pool(&pool);
        let view = rtdb_cell_membership::membership::PoolView::published(3, now, expires, vec![source, correct]);
        membership.install_fixture(&pool, held.as_deref(), view);
        hook.seal_successor(database, 7, last_writer).await.unwrap();
        assert_eq!(*recorded.0.lock(), vec![Request::SealHandoff { db_id: database, handed: 7, last_writer }]);

        cancellation.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn handoff_and_maintenance_frames_require_the_selected_live_writer() {
        use rtdb_cell_due::{due_runner::MaintenanceWork, due_store::DueStore};

        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(wall.clone(), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let (source, target, other) = (certified(&authority).await, certified(&authority).await, certified(&authority).await);
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(rtdb_net::NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        let recorded = Arc::new(Recorded::default());
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(crate::peer::serve(listener, network.monotonic().clone(), target.clone(), wall.clone(), recorded.clone(), cancellation.clone()));

        let cell = Cell::new("cell");
        let pool = Pool::new("pool");
        let membership = Membership::default();
        let records = DueStore::in_memory().control_records();
        let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
        let cutoff = now + 60_000;
        let good = member(&target, addr.clone(), cutoff + 60_000);
        let wrong = member(&other, addr, cutoff + 60_000);
        let wrong_node = wrong.node.clone();
        let db_id = DatabaseId::from_log_number(7);
        let requests = [
            Request::SealHandoff { db_id, handed: 1, last_writer: source.key().digest() },
            Request::Maintain { db: Db(db_id.uuid()), work: MaintenanceWork::Pass },
        ];
        membership.install_fixture(&pool, None, rtdb_cell_membership::membership::PoolView::published(1, now, cutoff, vec![good.clone(), wrong]));
        let wrong = membership.resolve_named_writer(&records, &cell, &pool, &wrong_node, wall.as_ref(), tokio::time::Instant::now() + SEAL_WITHIN).await.unwrap();
        let correct = membership.published_writer_peer(&cell, &pool, good.writer_key().unwrap(), now).unwrap();
        let dialer = Dialer::new(network.clone(), source.clone(), SEAL_WITHIN, wall).unwrap();
        let at_cutoff = rtdb_effects::manual::FixedWall::at_micros(cutoff * 1_000);
        let stale_dialer = Dialer::new(network, source, SEAL_WITHIN, at_cutoff).unwrap();
        let budget = DispatchBudget::until(tokio::time::Instant::now() + SEAL_WITHIN);

        for request in &requests {
            assert_eq!(dialer.request_writer_peer(&wrong, request, budget).await.unwrap_err().code, rtdb_cell_records::errors::WRITER_MOVING);
            assert_eq!(stale_dialer.request_writer_peer(&correct, request, budget).await.unwrap_err().code, rtdb_cell_records::errors::WRITER_MOVING);
        }
        assert!(recorded.0.lock().is_empty());
        for request in &requests {
            assert!(matches!(dialer.request_writer_peer(&correct, request, budget).await.unwrap(), Answer::Verdict(Verdict::Accept { .. })));
        }
        assert_eq!(recorded.0.lock().as_slice(), requests.as_slice());

        cancellation.cancel();
        server.await.unwrap().unwrap();
    }
}
