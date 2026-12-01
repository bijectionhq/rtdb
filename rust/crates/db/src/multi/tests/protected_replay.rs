use std::{fs, path::{Path, PathBuf}};

use rtdb_crypt::FileKms;
use rtdb_storage::{AppleSync, IoRegion};
use rtdb_store::ProtectedStorage;

use super::*;

struct Media {
    roots: [PathBuf; 3],
    binding: ProtectedStorage,
}

impl Media {
    async fn create(root: &Path) -> Self {
        let roots = std::array::from_fn(|index| root.join(format!("pool-{index}")));
        let mut domains = Vec::new();
        for (index, root) in roots.iter().enumerate() {
            fs::create_dir(root).unwrap();
            let objects = root.join("objects");
            fs::create_dir(&objects).unwrap();
            let vault = root.join("vault");
            FileKms::create_directory(&vault).unwrap();
            domains.push(serde_json::json!({"id": Uuid::from_u128(index as u128 + 1), "replay": objects, "vault": vault}));
        }
        let file = root.join("replicas.json");
        fs::write(&file, serde_json::to_vec(&serde_json::json!({
            "replay_namespace": Uuid::new_v4(), "vault_namespace": Uuid::new_v4(), "domains": domains,
        })).unwrap()).unwrap();
        let binding = ProtectedStorage::read(&file).unwrap();
        binding.commission().await.unwrap();
        Self { roots, binding }
    }

    async fn replay(&self) -> (Arc<dyn ObjectStore>, Arc<IoRegion>) {
        let scope = IoRegion::new();
        let store = self.binding.open_replay(scope.clone(), AppleSync::Full).await.unwrap();
        (store, scope)
    }

    fn database(&self, stream: StreamId, node: u8, journal: Arc<StreamJournal>, store: Arc<dyn ObjectStore>, time: Arc<AtomicI64>) -> MultiDatabase {
        let vault_clock = time.clone();
        let keys = self.binding.vault(move || vault_clock.load(Ordering::SeqCst)).unwrap();
        MultiDatabase::new(
            MultiOptions { database: DATABASE, stream, node: ip(node), lease_micros: LEASE, drift_micros: DRIFT },
            journal.clone(), store, Arc::new(keys), Arc::new(move || Timestamp(time.load(Ordering::SeqCst))),
        ).unwrap().with_history_journal(journal)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protected_replay_recovers_acknowledged_outcomes_cold_after_pool_loss() {
    let (mut keepers, stream) = signed_keepers().await;
    let directory = tempfile::tempdir().unwrap();
    let media = Media::create(directory.path()).await;
    let time = Arc::new(AtomicI64::new(10));
    let (store, io) = media.replay().await;
    let journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let mut writer = media.database(stream, 1, journal.clone(), store, time.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let before = put(1, 1, "captured");
    let captured = writer.transact(&before).await.unwrap();
    let dependency = writer.write_file(b"replay dependency").await.unwrap();
    writer.checkpoint(vec![dependency]).await.unwrap();
    let floor = writer.retained_floor().unwrap();
    assert!(floor > Lsn(1));
    let mut after = put(2, 2, "journal suffix");
    after.window.before = Some(Timestamp(70));
    let retained = writer.transact(&after).await.unwrap();
    assert_eq!(retained.outcome, Outcome::Then);
    assert_ne!(retained.basis, captured.basis);

    let faults = Arc::new(FaultJournal::new(journal.clone()));
    writer.stream.set_test_journal(faults.clone());
    let in_flight = put(3, 3, "lost reply");
    let prior = journal.head(stream).await.unwrap();
    faults.inject(Call::Append, Fault::DropReply);
    assert!(writer.transact(&in_flight).await.is_err());
    assert_eq!(journal.head(stream).await.unwrap(), next(prior).unwrap());

    drop(writer);
    io.close_and_wait().await;
    fs::rename(&media.roots[0], directory.path().join("isolated-pool")).unwrap();
    keepers.shutdown().await.unwrap();
    let keepers_in_order = keepers.keepers();
    fs::rename(keepers.data_directory(keepers_in_order[0]), directory.path().join("isolated-journal")).unwrap();
    for &keeper in &keepers_in_order[1..] { keepers.restart(keeper).await.unwrap(); }

    let (store, io) = media.replay().await;
    let journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap());
    let mut successor = media.database(stream, 2, journal, store, time.clone());
    assert_eq!(successor.tx_status(&before.key).await.unwrap(), Receipt { replayed: true, ..captured });
    assert_eq!(successor.tx_status(&after.key).await.unwrap(), Receipt { replayed: true, ..retained.clone() });
    assert_eq!(successor.retained_floor(), Some(floor));
    let replayed = read_file(successor.store.as_ref(), successor.stream.kms.as_ref(), dependency).await.unwrap();
    assert_eq!(replayed.bytes.as_slice(), b"replay dependency");
    time.store(121, Ordering::SeqCst);
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    assert_eq!(successor.transact(&after).await.unwrap(), Receipt { replayed: true, ..retained });
    let recovered = successor.tx_status(&in_flight.key).await.unwrap();
    assert_eq!(recovered.outcome, Outcome::Then);
    assert_eq!(successor.transact(&in_flight).await.unwrap(), recovered);
    assert_eq!(successor.transact(&put(4, 4, "new writer")).await.unwrap().outcome, Outcome::Then);
    assert_texts(&mut successor, &[(1, "captured"), (2, "journal suffix"), (3, "lost reply"), (4, "new writer")]).await;
    io.close_and_wait().await;
    keepers.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protected_replay_refuses_to_announce_a_missing_dependency() {
    let (mut keepers, stream) = signed_keepers().await;
    let directory = tempfile::tempdir().unwrap();
    let media = Media::create(directory.path()).await;
    let (store, io) = media.replay().await;
    let journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let mut writer = media.database(stream, 1, journal.clone(), store, Arc::new(AtomicI64::new(10)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "captured")).await.unwrap();
    let missing = writer.write_file(b"an incomplete checkpoint dependency").await.unwrap();
    for root in &media.roots {
        fs::remove_file(root.join("objects").join(missing.to_string())).unwrap();
    }
    let prior = journal.head(stream).await.unwrap();
    assert!(writer.checkpoint(vec![missing]).await.is_err());
    assert_eq!(journal.head(stream).await.unwrap(), prior);
    assert_eq!(writer.retained_floor(), Some(Lsn(1)));
    io.close_and_wait().await;
    keepers.shutdown().await.unwrap();
}
