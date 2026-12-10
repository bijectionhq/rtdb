//! The adapter handoff's placement. Storage's handoff on this node fences and withdraws the writer
//! (`SeatLifecycle::adapter_handoff`); this hook then asks the database's `rank` successor in the pool to seal over it
//! (`Request::SealHandoff`, `LifecycleActs::handoff`), so the adapter client never chooses where it lands.

use std::{sync::Arc, time::Duration};

use rtdb_store::register::{Db, NodeId as MemberNode, Pool};
use rtdb_effects::WallClock;
use logkeeper_contract::KeyDigest;
use rtdb_identity::NodeIdentity;
use rtdb_value::error::{Anomaly, Result};

use crate::membership::Membership;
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
        let successor = self.membership.pool(&self.pool).into_iter()
            .flat_map(|snapshot| snapshot.rank(&Db(db_id.uuid()).to_string(), crate::wall_millis(self.wall.as_ref()), None))
            .find(|candidate| candidate.key.node != self.member).ok_or_else(|| {
            Anomaly::from_code(crate::errors::HANDOFF_SUCCESSOR, "No other node of the pool ranks for the database")
        })?;
        let request = Request::SealHandoff { db_id, handed, last_writer };
        match self.dialer.request(successor.record.addr(), &request).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            other => Err(Anomaly::from_code(crate::errors::HANDOFF_SEAL, format!("{} did not seal over {db_id} ({other:?})", successor.record.addr()))),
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
    use rtdb_identity::Certified;
    use rtdb_net::Network;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::peer::{Handler, write_frame};

    #[derive(Default)]
    struct Recorded(Mutex<Vec<Request>>);

    #[async_trait::async_trait]
    impl Handler for Recorded {
        async fn handle(&self, _peer: Certified, request: Request, mut stream: rtdb_net::NetStream) {
            self.0.lock().push(request);
            let _ = write_frame(&mut stream, &Answer::Verdict(Verdict::Accept { scope: crate::records::ServingScope {
                r#ref: crate::records::ScopeRef {
                    database_id: rtdb_store::register::Db(uuid::Uuid::nil()), writer_epoch: 8,
                },
                pool: rtdb_store::register::Pool::new("p"), cell: rtdb_store::register::Cell::new("c"),
            } })).await;
        }
    }

    async fn certified(authority: &Arc<rtdb_identity::local::LocalAuthority>) -> NodeIdentity {
        let subject = rtdb_identity::NodeSubject {
            node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(),
            scope: rtdb_identity::PoolAddress::new("cell", "pool").unwrap(),
            role: rtdb_identity::PoolRole::Member,
        };
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), std::time::SystemTime::now()).await.unwrap()
    }

    async fn advertise(registers: &Registers, identity: &NodeIdentity, addr: String) {
        let node = MemberNode::new(identity.node().to_string());
        let record = MemberRecord {
            node: node.clone(),
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: identity.key().digest(),
                addr,
                peer_cache: None,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: rtdb_effects::system::wall().now().as_millis().max(0) + 3_600_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        };
        let records = registers.control_records();
        let key = records.member_key(&Pool::new("pool"), &node).unwrap();
        records.members().create(&key, &record).await.unwrap();
    }

    #[tokio::test]
    async fn a_handoff_asks_the_rank_successor_to_seal_rather_than_its_own_node() {
        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(3600), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let (old, successor) = (certified(&authority).await, certified(&authority).await);
        let registers = Registers::in_memory();
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(rtdb_net::NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        advertise(&registers, &old, "127.0.0.1:1".into()).await;
        advertise(&registers, &successor, addr).await;
        let recorded = Arc::new(Recorded::default());
        let cancellation = CancellationToken::new();
        tokio::spawn(crate::peer::serve(listener, network.monotonic().clone(), successor.clone(), Arc::clone(&wall), Arc::clone(&recorded) as Arc<dyn Handler>, cancellation.clone()));

        let database = uuid::Uuid::from_u128(0x77);
        let membership = Arc::new(Membership::default());
        let client = crate::membership::MembershipClient::new(network.clone(), "cell", authority.trust()).unwrap();
        membership.refresh_node(
            &registers, &client, &Pool::new("pool"), &MemberNode::new(old.node().to_string()),
            wall.as_ref(), Duration::from_secs(10), false,
        ).await.unwrap();
        let hook = HandToSuccessor::new(network, &old, membership, wall).unwrap();
        hook.seal_successor(DatabaseId::from(database), 7, [1; 32]).await.unwrap();
        cancellation.cancel();

        assert_eq!(*recorded.0.lock(), vec![Request::SealHandoff { db_id: DatabaseId::from(database), handed: 7, last_writer: [1; 32] }],
            "the old writer's node never seals over its own handoff");
    }
}
