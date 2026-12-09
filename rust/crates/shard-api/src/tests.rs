//! The service and its client over an in-memory duplex pipe: the codec, the roles, and a refusal that keeps its code.

use std::{io, sync::Arc};

use rtdb_fold_persisted::history::DbHead;
use rtdb_format::log_record::{Record, shard::ShardId};
use rtdb_tx::system_time::TimeReq;
use rtdb_value::{coord::{Version, WriterEpoch}, timestamp::Timestamp};
use rtdb_writer::shard::{
    ATTACH_TTL, Ask, CallKey, CommittedFrame, FrameBatch, GrantAsk, HomeEndpoint, HomeSide, MemoryShardDatabases, ShardDatabases,
    ShardFrame, in_memory_home, is_stale,
};

use crate::{CallerRole, Dial, Duplex, GrpcHome, codec, errors, serve_connection};

struct Pipes {
    endpoint: Arc<HomeEndpoint>,
    role: CallerRole,
}

#[async_trait::async_trait]
impl Dial for Pipes {
    async fn dial(&self) -> io::Result<Box<dyn Duplex>> {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (endpoint, role) = (Arc::clone(&self.endpoint), self.role);
        drop(tokio::spawn(async move { drop(serve_connection(endpoint, role, server).await) }));
        Ok(Box::new(client))
    }
}

fn endpoint() -> Arc<HomeEndpoint> {
    let (home, _log) = in_memory_home(WriterEpoch(1), DbHead::genesis([1; 16]));
    Arc::new(HomeEndpoint::new(home, Arc::new(MemoryShardDatabases::new()) as Arc<dyn ShardDatabases>))
}

fn client(endpoint: &Arc<HomeEndpoint>, role: CallerRole) -> GrpcHome { GrpcHome::new(Arc::new(Pipes { endpoint: Arc::clone(endpoint), role })) }

fn grant_ask(shard: u32) -> GrantAsk {
    GrantAsk {
        shard: ShardId(shard), epoch: 9, home_epoch: WriterEpoch(1), globals_through: Version(0), applied_through: Version(0),
        asks: vec![Ask { floor: Timestamp(5), time: TimeReq::Hint { hint: 7, observed: 5 }, global: true }],
    }
}

#[test]
fn a_grant_ask_and_a_frame_batch_survive_the_wire() {
    let ask = grant_ask(3);
    assert_eq!(codec::grant_ask_from(&codec::grant_ask(&ask)).unwrap(), ask);

    let batch = FrameBatch {
        shard: ShardId(3), epoch: 2, home_epoch: WriterEpoch(1), released: vec![Version(8)],
        terms: rtdb_writer::shard::AppendTerms { admit_before: Some(Timestamp(11)) },
        frames: vec![ShardFrame::record(Version(9), Record::Beacon)],
    };
    assert_eq!(codec::batch_from(&codec::batch(&batch).unwrap()).unwrap(), batch);

    let frame = CommittedFrame::record(Version(9), logkeeper_contract::Lsn(4), Record::Beacon);
    assert_eq!(codec::committed_from(&codec::committed(&frame).unwrap()).unwrap(), frame);
}

#[tokio::test]
async fn a_follower_marks_and_registers_over_the_wire() {
    let endpoint = endpoint();
    let home = client(&endpoint, CallerRole::Follower);
    assert!(home.mark(Version(0)).await.unwrap() >= Version(0));
    let registered = home.register(None).await.unwrap();
    assert_eq!(registered.ttl, ATTACH_TTL);
    assert_eq!(home.register(Some(registered.id)).await.unwrap().id, registered.id, "a renewal keeps the registration");
    assert!(home.completeness(ShardId(0), Version(0)).await.is_ok());
}

#[tokio::test]
async fn a_follower_may_not_grant_and_a_shard_may_not_speak_for_another() {
    let endpoint = endpoint();
    let follower = client(&endpoint, CallerRole::Follower);
    let refused = follower.grant(CallKey { id: 1, after: 1 }, grant_ask(1)).await.unwrap_err();
    assert_eq!(refused.kind, errors::FORBIDDEN.kind);

    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    let refused = writer.owed(ShardId(2)).await.unwrap_err();
    assert_eq!(refused.kind, errors::FORBIDDEN.kind);
    assert!(writer.owed(ShardId(1)).await.is_ok());
}

#[tokio::test]
async fn a_refusal_of_home_keeps_its_code_over_the_wire() {
    let endpoint = endpoint();
    let writer = client(&endpoint, CallerRole::Shard(ShardId(1)));
    let refused = writer.grant(CallKey { id: 1, after: 1 }, grant_ask(1)).await.unwrap_err();
    assert!(is_stale(&refused), "a grant under an epoch home does not hold is Stale, not a lost call");
}
