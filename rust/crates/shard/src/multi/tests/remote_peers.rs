//! A coordinator's reads of participants that run on other machines (SHARD-v2 §4 X2, R4): the participant is read through
//! its database as a follower reads it, and home's answer says whether its durable prefix is complete.

use std::{collections::BTreeMap, sync::Mutex};

use rtdb_fold_persisted::head::HeadState;

use super::stage2b::parts_on;
use super::*;
use crate::{ParticipantHead, ParticipantHeads, RemotePeers};

/// Participants whose durable head a test sets.
struct Heads {
    heads: Mutex<BTreeMap<ShardId, ParticipantHead>>,
}

#[async_trait::async_trait]
impl ParticipantHeads for Heads {
    async fn durable_head(&self, shard: ShardId) -> Result<ParticipantHead> {
        self.heads.lock().unwrap().get(&shard).cloned()
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "No such participant"))
    }
}

fn empty_head(database: &Database, shard: ShardId, port: Arc<dyn ShardPort>) -> HeadState {
    parts_on(database, shard, 1, port).durable.head().clone()
}

/// No participant is read until it was opened; once opened it is read like a running writer's side, and refreshing it
/// moves its applied version on, never back.
#[tokio::test]
async fn a_participant_on_another_machine_is_read_through_its_durable_head() {
    let database = Database::new();
    let port: Arc<dyn ShardPort> = Arc::clone(&database.home) as Arc<dyn ShardPort>;
    let shard = ShardId(1);
    let head = empty_head(&database, shard, Arc::clone(&port));
    let heads = Arc::new(Heads { heads: Mutex::new(BTreeMap::from([(shard, ParticipantHead { head: head.clone(), applied: Version(3), epoch: 1, adoption: Default::default() })])) });
    let peers = RemotePeers::new(HOME_EPOCH, Arc::clone(&port), Arc::clone(&heads) as Arc<dyn ParticipantHeads>);
    assert!(peers.peer(shard).is_none(), "a participant nobody opened has no read side");
    peers.refresh(shard).await.unwrap();
    let reader = peers.peer(shard).expect("an opened participant has its read side");
    assert_eq!((reader.shard(), reader.applied(), reader.epoch()), (shard, Version(3), 1));
    assert!(reader.head().is_some());

    heads.heads.lock().unwrap().insert(shard, ParticipantHead { head, applied: Version(9), epoch: 2, adoption: Default::default() });
    peers.refresh(shard).await.unwrap();
    assert_eq!((reader.applied(), reader.epoch()), (Version(9), 2), "a refresh moves the published read side on");
    assert!(peers.refresh(ShardId(2)).await.is_err(), "a participant the follower path cannot read is refused");
}

/// X2: the answer is home's. A participant owing a grant it has not written is not complete; once it lands, it is.
#[tokio::test]
async fn the_x2_answer_for_a_remote_participant_is_home_s_once_its_prefix_is_durable() {
    let database = Database::new();
    let databases = Arc::new(MemoryShardDatabases::new());
    let shard = ShardId(1);
    database.home.place(vec![quarter(0x40)], shard, 1).await.unwrap();
    let port = crate::multi::own::own_log::stream_to_own(
        &database.home, shard, Arc::clone(&databases) as Arc<dyn ShardDatabases>, uuid::Uuid::from_u128(0xA_0001), 16, None,
    ).await.unwrap();
    let port = Arc::new(port);
    let home_port: Arc<dyn ShardPort> = Arc::clone(&database.home) as Arc<dyn ShardPort>;
    let heads = Arc::new(Heads { heads: Mutex::new(BTreeMap::new()) });
    let peers = RemotePeers::new(HOME_EPOCH, home_port, heads as Arc<dyn ParticipantHeads>);

    let granted = port.grant(ask(shard, 1, HOME_EPOCH)).await.unwrap();
    let v = granted.grants[0].version;
    assert!(!peers.answers(shard, v).await.unwrap(), "a grant not yet written leaves the prefix open");
    port.submit(FrameBatch {
        terms: Default::default(), shard, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(v, Record::Beacon)],
    }).await.unwrap();
    assert!(peers.answers(shard, v).await.unwrap(), "once the frame is durable and reported, home answers complete");
}
