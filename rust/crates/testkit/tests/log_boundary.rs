use futures::TryStreamExt;
use logkeeper_testkit::{Node, TestCluster};
use rtdb_domain::placement::{PoolId, Scope};
use rtdb_log::{Adapter, AppendBatch, AppendOutcome, Frame, RtdbLog, root_digest};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};

fn scope(pool: &str) -> Scope {
    Scope {
        cell: "cell-a".to_owned().try_into().unwrap(),
        pool: PoolId::new("domain-a".to_owned().try_into().unwrap(), pool.to_owned().try_into().unwrap()),
    }
}

#[tokio::test]
async fn hosted_proof_binds_the_database_position_and_every_control() {
    let cluster = TestCluster::builder().cluster("cell-a").scope("domain-a").group("pool-a").build();
    assert!(Adapter::hosted(cluster.log(Node(0)), &scope("pool-b")).is_err());
    let log = Adapter::hosted(cluster.log(Node(1)), &scope("pool-a")).unwrap();
    let db = DatabaseId([4; 16]);
    log.birth(db, root_digest(b"birth")).await.unwrap();
    let writer = log.open_writer(db).await.unwrap();
    let generation = writer.generation();
    let frame = |value: &'static str| Frame {
        cut: Cut::new(db.0, 1), epoch: generation.epoch(), body: value.into(),
    };
    let frames = [frame("decision"), frame("control")];
    let packet = AppendBatch::new(Lsn(1), &frames).unwrap();
    let mut stale = frame("stale");
    stale.epoch.0 ^= 1;
    let rejected = writer.append_on(generation, AppendBatch::new(Lsn(1), &[stale]).unwrap()).await;
    assert!(matches!(rejected, AppendOutcome::Refused(rtdb_log::StorageRefusal::Invalid)));
    assert_eq!(log.tip(db).await.unwrap(), Lsn(0));
    let AppendOutcome::Committed(receipt) = writer.append_on(generation, packet.clone()).await else {
        panic!("a new writer must commit at its first position")
    };
    let proof = receipt.proof();
    assert_eq!(log.verify_commit_proof(db, proof).unwrap(), *receipt.cursor());
    assert_eq!(log.verify_payloads(&packet, proof).unwrap(), *receipt.cursor());
    assert!(log.verify_commit_proof(DatabaseId([5; 16]), proof).is_err());
    assert!(log.verify_loss(db, proof).is_err());
    let shifted = AppendBatch::new(Lsn(2), &frames).unwrap();
    assert!(log.verify_payloads(&shifted, proof).is_err());
    let changed = AppendBatch::new(Lsn(1), &[frame("decision"), frame("substitute")]).unwrap();
    assert!(log.verify_payloads(&changed, proof).is_err());
    let read = log.read(db, Lsn(1), Lsn(2)).unwrap().try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(read, vec![(Lsn(1), frame("decision")), (Lsn(2), frame("control"))]);
    let root = log.admin().trim(receipt.cursor(), root_digest(b"image")).await.unwrap();
    assert_eq!(root.cursor(), receipt.cursor());
    assert!(root.matches(b"image"));
    assert_eq!(log.durable_root(db).await.unwrap(), Some(root));
}

#[tokio::test]
async fn losing_contact_with_every_replica_cannot_confirm_retirement() {
    use rtdb_domain::time::TimeOracle;

    let cluster = TestCluster::builder().build();
    let node = Node(0);
    let backend = Adapter::bind(cluster.log(node));
    let database = DatabaseId([9; 16]);
    backend.birth(database, rtdb_log::root_digest(b"birth")).await.unwrap();
    let writer = backend.open_writer(database).await.unwrap();
    let generation = writer.generation();
    let frame = Frame { cut: Cut::new(database.0, 1), epoch: generation.epoch(), body: "to retire".into() };
    let packet = AppendBatch::new(Lsn(1), std::slice::from_ref(&frame)).unwrap();
    assert!(matches!(writer.append_on(generation, packet).await, AppendOutcome::Committed(_)));
    let before = backend.state(database).await.unwrap().unwrap();
    let admin = Adapter::bind(cluster.log(Node(1))).admin();
    for replica in cluster.replicas() {
        cluster.partition(node, replica);
        cluster.partition(Node(1), replica);
    }
    assert!(backend.trusted_time().await.is_err());
    assert!(admin.retire_log(database).await.is_err());
    cluster.heal_all();
    assert_eq!(backend.state(database).await.unwrap(), Some(before));
    assert!(backend.trusted_time().await.is_ok());
    let records = backend.read(database, Lsn(1), Lsn(1)).unwrap().try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(records, vec![(Lsn(1), frame)]);
    drop(writer);
    admin.retire_log(database).await.unwrap();
    admin.retire_log(database).await.unwrap();
}
