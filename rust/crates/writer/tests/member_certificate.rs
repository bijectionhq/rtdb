use std::time::Duration;

use rtdb_domain::placement::{PoolId, Scope};
use rtdb_effects::system;
use rtdb_log::{
    Adapter, AppendBatch, AppendOutcome, Frame, MutationError, RtdbLog, State, StorageRefusal, root_digest,
    test_support::cluster::{Access, MemoryCluster, MemoryNode},
};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn};

const DATABASE: DatabaseId = DatabaseId([7; 16]);
const REFUSED: Option<MutationError> = Some(MutationError::Refused(StorageRefusal::Unauthorized));

fn scope() -> Scope {
    Scope {
        cell: "cell-a".to_owned().try_into().unwrap(),
        pool: PoolId::new("domain-a".to_owned().try_into().unwrap(), "pool-a".to_owned().try_into().unwrap()),
    }
}

fn process(cluster: &MemoryCluster, id: u8, access: Access) -> Adapter {
    let effects = system::effects();
    let node = MemoryNode {
        id: u128::from(id), key: [id; 32], access,
        monotonic: effects.monotonic().clone(), entropy: effects.entropy().clone(), wall: cluster.wall(),
    };
    cluster.open(&scope(), node).unwrap()
}

fn cluster() -> MemoryCluster {
    MemoryCluster::new("cell-a", "domain-a", 3, Duration::from_secs(1), 1_800_000_000_000_000).unwrap()
}

#[tokio::test]
async fn a_certificate_without_the_writers_access_births_no_log() {
    let cluster = cluster();
    let reader = process(&cluster, 2, Access::Reader);
    assert_eq!(reader.birth(DATABASE, root_digest(b"birth")).await.err(), REFUSED);
    assert_eq!(process(&cluster, 1, Access::Writer).state(DATABASE).await.unwrap(), None);
}

#[tokio::test]
async fn a_certificate_without_the_writers_access_reads_a_log_and_changes_nothing_of_it() {
    let cluster = cluster();
    let member = process(&cluster, 1, Access::Writer);
    member.birth(DATABASE, root_digest(b"birth")).await.unwrap();
    let writer = member.open_writer(DATABASE).await.unwrap();
    let generation = writer.generation();
    let frame = Frame { cut: Cut::new(DATABASE.0, 1), epoch: generation.epoch(), body: "first".into() };
    let batch = AppendBatch::new(Lsn(1), &[frame]).unwrap();
    let AppendOutcome::Committed(first) = writer.append_on(generation, batch).await else { panic!("a member appends") };

    let reader = process(&cluster, 2, Access::Reader);
    assert_eq!(reader.open_writer(DATABASE).await.err(), REFUSED);
    assert_eq!(reader.adopt(DATABASE).await.err(), REFUSED);
    let admin = reader.admin();
    assert_eq!(admin.trim(first.cursor(), root_digest(b"image")).await.err(), REFUSED);
    assert_eq!(admin.retire_log(DATABASE).await.err(), REFUSED);
    assert_eq!(admin.declare_loss(DATABASE).await.err(), REFUSED);
    assert_eq!(admin.erase_scope(&scope().pool.domain).await.err(), REFUSED);

    assert_eq!(reader.state(DATABASE).await.unwrap(), Some(State::Writing(generation)));
    assert_eq!(reader.tip(DATABASE).await.unwrap(), Lsn(1));
    assert!(writer.leads());
}
