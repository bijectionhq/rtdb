//! The adapter handoff's placement. Storage's handoff on this node fences and withdraws the writer
//! (`SeatLifecycle::adapter_handoff`); this hook then asks the database's `rank` successor in the pool to seal over it
//! (`Request::SealHandoff`, `CellLifecycle::seal_handoff`), so the adapter client never chooses where it lands.

use std::{sync::Arc, time::Duration};

use rtdb_store::directory::{Db, NodeId as MemberNode, Pool};
use rtdb_effects::WallClock;
use logkeeper_contract::KeyDigest;
use rtdb_identity::NodeIdentity;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::membership::Membership;
use crate::peer::{Answer, Dialer, Request, Verdict};
use rtdb_value::lineage::LineageDbId;

const SEAL_WITHIN: Duration = Duration::from_secs(30);

/// Asks a handed-off database's `rank` successor in this node's pool to seal over it. A successor that does not seal
/// leaves the database to the `awake` timer, as a planned move's target that does not take over does.
pub struct HandToSuccessor {
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    membership: Arc<Membership>,
    pool: Pool,
    member: MemberNode,
    dialer: Dialer,
}

impl HandToSuccessor {
    pub fn new(identity: &NodeIdentity, membership: Arc<Membership>, clock: &'static dyn rtdb_budget::runtime::HostClock) -> Result<Self> {
        Ok(Self {
            membership,
            pool: crate::peer::own_pool(&identity.scope())?,
            member: MemberNode::new(identity.node().to_string()),
            dialer: Dialer::new(identity.clone(), SEAL_WITHIN, Arc::new(crate::HostWall(clock)))?,
            clock,
        })
    }

    pub async fn handed_off(&self, database: [u8; 16], version: u64, last_writer: KeyDigest) {
        let database = LineageDbId(uuid::Uuid::from_bytes(database));
        if let Err(error) = self.seal_successor(database, version, last_writer).await {
            tracing::warn!(code = %error.code, message = ?error.message, "A handoff's successor did not seal over it; the database wakes after q");
        }
    }

    async fn seal_successor(&self, db_id: LineageDbId, handed: u64, last_writer: KeyDigest) -> Result<()> {
        let successor = self.membership.pool(&self.pool).into_iter()
            .flat_map(|snapshot| snapshot.rank(&Db(db_id.0).to_string(), crate::wall_millis(self.clock), None))
            .find(|candidate| candidate.key.node != self.member).ok_or_else(|| {
            Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/handoff-successor", "No other node of the pool ranks for the database")
        })?;
        let request = Request::SealHandoff { db_id, handed, last_writer };
        match self.dialer.request(successor.record.addr(), &request).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            other => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/handoff-seal",
                format!("{} did not seal over {db_id} ({other:?})", successor.record.addr()))),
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
    use crate::records::{MemberRecord, MemberRole};
    use crate::registers::Registers;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_identity::Certified;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::peer::{Handler, Transport, write_frame};

    #[derive(Default)]
    struct Recorded(Mutex<Vec<Request>>);

    #[async_trait::async_trait]
    impl Handler for Recorded {
        async fn handle(&self, _peer: Certified, request: Request, mut stream: Box<dyn Transport>) {
            self.0.lock().push(request);
            let _ = write_frame(&mut stream, &Answer::Verdict(Verdict::Accept { scope: crate::wire::ServingScope {
                r#ref: rtdb_store::directory::registers::suspension::ScopeRef {
                    database_id: rtdb_store::directory::Db(uuid::Uuid::nil()), writer_epoch: 8,
                },
                pool: rtdb_store::directory::Pool::new("p"), cell: rtdb_store::directory::Cell::new("c"),
            } })).await;
        }
    }

    async fn certified(authority: &Arc<rtdb_testkit::identity::FakeAuthority>) -> NodeIdentity {
        let subject = rtdb_identity::NodeSubject {
            node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            scope: rtdb_identity::PoolAddress::new("cell", "pool").unwrap(),
        };
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    async fn advertise(registers: &Registers, identity: &NodeIdentity, addr: String) {
        let node = MemberNode::new(identity.node().to_string());
        let record = MemberRecord {
            node: node.clone(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: identity.key().digest(),
                addr,
                peer_cache: None,
                cache: None,
                reads_up_to: 1,
                draining: false,
                utilization: 0.0,
            },
            expires_at_millis: rtdb_testkit::TestHostClock.now().as_millis().max(0) + 3_600_000,
        };
        let records = registers.control_records();
        let key = records.member_key(&Pool::new("pool"), &node).unwrap();
        records.members().create(&key, &record).await.unwrap();
    }

    #[tokio::test]
    async fn a_handoff_asks_the_rank_successor_to_seal_rather_than_its_own_node() {
        let authority = rtdb_testkit::identity::FakeAuthority::new(Arc::new(rtdb_testkit::TestHostClock), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let (old, successor) = (certified(&authority).await, certified(&authority).await);
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        advertise(&registers, &old, "127.0.0.1:1".into()).await;
        advertise(&registers, &successor, addr).await;
        let recorded = Arc::new(Recorded::default());
        let cancellation = CancellationToken::new();
        tokio::spawn(crate::peer::serve(listener, successor.clone(), Arc::new(rtdb_testkit::TestHostClock), Arc::clone(&recorded) as Arc<dyn Handler>, cancellation.clone()));

        let database = uuid::Uuid::from_u128(0x77);
        let clock = &rtdb_testkit::TestHostClock;
        let membership = Arc::new(Membership::default());
        let client = crate::membership::MembershipClient::new("cell", authority.trust()).unwrap();
        membership.refresh_node(
            &registers, &client, &Pool::new("pool"), &MemberNode::new(old.node().to_string()),
            &rtdb_testkit::TestHostClock, Duration::from_secs(10), false,
        ).await.unwrap();
        let hook = HandToSuccessor::new(&old, membership, clock).unwrap();
        hook.seal_successor(LineageDbId(database), 7, [1; 32]).await.unwrap();
        cancellation.cancel();

        assert_eq!(*recorded.0.lock(), vec![Request::SealHandoff { db_id: LineageDbId(database), handed: 7, last_writer: [1; 32] }],
            "the old writer's node never seals over its own handoff");
    }
}
