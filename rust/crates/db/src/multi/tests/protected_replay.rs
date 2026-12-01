use std::{fs, path::{Path, PathBuf}};

use rtdb_crypt::FileKms;
use rtdb_storage::{IoRegion, LocalStore, ReplayReplicas};

use super::*;

struct Media {
    roots: [PathBuf; 3],
    vault: Uuid,
}

impl Media {
    async fn create(root: &Path) -> Self {
        let media = Self {
            roots: std::array::from_fn(|index| root.join(format!("pool-{index}"))),
            vault: Uuid::new_v4(),
        };
        for root in &media.roots {
            fs::create_dir(root).unwrap();
            let path = root.join("vault");
            FileKms::create_directory(&path).unwrap();
            FileKms::open(&path, || 0).unwrap().enroll_vault_replica(media.vault).await.unwrap();
        }
        media
    }

    fn replay(&self) -> (Arc<ReplayReplicas>, [Arc<IoRegion>; 3]) {
        let scopes = std::array::from_fn(|_| IoRegion::new());
        let stores = std::array::from_fn(|index| {
            let store: Arc<dyn ObjectStore> = Arc::new(LocalStore::open_in(self.roots[index].join("objects"), scopes[index].clone()).unwrap());
            (domain(index), store)
        });
        (Arc::new(ReplayReplicas::new(stores).unwrap()), scopes)
    }

    fn database(&self, stream: StreamId, node: u8, journal: Arc<StreamJournal>, store: Arc<ReplayReplicas>, time: Arc<AtomicI64>) -> MultiDatabase {
        let vault_clock = time.clone();
        let keys = FileKms::open_replicated(self.vault,
            std::array::from_fn(|index| (domain(index), self.roots[index].join("vault"))),
            move || vault_clock.load(Ordering::SeqCst),
        ).unwrap();
        MultiDatabase::new(
            MultiOptions { database: DATABASE, stream, node: ip(node), lease_micros: LEASE, drift_micros: DRIFT },
            journal.clone(), store, Arc::new(keys), Arc::new(move || Timestamp(time.load(Ordering::SeqCst))),
        ).unwrap().with_history_journal(journal)
    }
}

fn domain(index: usize) -> Uuid { Uuid::from_u128(index as u128 + 1) }

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protected_replay_recovers_acknowledged_outcomes_cold_after_pool_loss() {
    let (mut keepers, stream) = signed_keepers().await;
    let directory = tempfile::tempdir().unwrap();
    let media = Media::create(directory.path()).await;
    let time = Arc::new(AtomicI64::new(10));
    let (store, io) = media.replay();
    let journal = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let mut writer = media.database(stream, 1, journal, store, time.clone());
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

    let lost = writer.write_file(b"an incomplete checkpoint dependency").await.unwrap();
    for root in &media.roots {
        fs::remove_file(root.join("objects").join(lost.to_string())).unwrap();
    }
    let prior = writer.state().head;
    assert!(writer.checkpoint(vec![lost]).await.is_err());
    assert_eq!(writer.state().head, prior, "a missing dependency cannot be announced");
    assert_eq!(writer.retained_floor(), Some(floor));

    drop(writer);
    for scope in io { scope.close_and_wait().await; }
    let (store, io) = media.replay();
    io[0].close_and_wait().await;
    fs::rename(&media.roots[0], directory.path().join("isolated-pool")).unwrap();
    keepers.shutdown().await.unwrap();
    let keepers_in_order = keepers.keepers();
    fs::rename(keepers.data_directory(keepers_in_order[0]), directory.path().join("isolated-journal")).unwrap();
    for &keeper in &keepers_in_order[1..] { keepers.restart(keeper).await.unwrap(); }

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
    assert_eq!(successor.transact(&put(3, 3, "new writer")).await.unwrap().outcome, Outcome::Then);
    assert_texts(&mut successor, &[(1, "captured"), (2, "journal suffix"), (3, "new writer")]).await;
    for scope in io { scope.close_and_wait().await; }
    keepers.shutdown().await.unwrap();
}
