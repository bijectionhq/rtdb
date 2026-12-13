//! A database's first split (SHARD-v2 §5.1 K1, K3, X12, R56): scoped from its first `Place`, with no switch. A database never
//! placed registers nothing; its first split's `Prepare` turns registration on, home's scan registers what its files and staged
//! parts attach, and only then the `Place` appends, from which an erase by unit is a scoped `Xact`. Unrun; guessed fixtures: a
//! one-shard database from the `placed` fixture, a listing ground standing in for home's files, and the staged tests' ground.

use crate::HeadPlacement as _;
use std::sync::Mutex;

use async_trait::async_trait;
use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};
use rtdb_fold_persisted::history::{Registration, registered_place};
use rtdb_value::{cell::Cell, error::Anomaly, unit_digest::UnitAnchorKey};

use super::{executor::{placed, plain}, placed::{name_in, put_with}, *};
use crate::{FileScan, FirstSplitFiles};

/// A listing of home's files, which fails once when asked for the file named `fail_at`: a crash in the middle of the scan.
struct Files {
    files: Vec<FileScan>,
    fail_at: Mutex<Option<String>>,
}

impl Files {
    fn of(files: Vec<FileScan>) -> Self { Self { files, fail_at: Mutex::new(None) } }
}

#[async_trait]
impl FirstSplitFiles for Files {
    async fn next(&self, _: &rtdb_fold_persisted::head::HeadState, after: Option<&str>) -> Result<Option<FileScan>> {
        let next = match after {
            None => self.files.first(),
            Some(after) => self.files.iter().skip_while(|file| file.name != after).nth(1),
        };
        if let Some(file) = next
            && self.fail_at.lock().unwrap().as_deref() == Some(file.name.as_str())
        {
            self.fail_at.lock().unwrap().take();
            return Err(Anomaly::from_code(super::TEST_LOST, "The scan was interrupted"));
        }
        Ok(next.cloned())
    }
}

fn file(name: &str, attaches: impl IntoIterator<Item = (UnitAnchorKey, Cell)>) -> FileScan {
    FileScan { name: name.to_owned(), attaches: attaches.into_iter().collect() }
}

fn key(unit: &[u8]) -> UnitAnchorKey { UnitAnchorKey::of(unit).unwrap() }

fn cell_at(place: u32, coordinate: u32) -> Cell { Cell::At(u64::from(place) << 32 | u64::from(coordinate)) }

/// A database never placed: home's writer alone, its `orders` table declared.
async fn never_placed() -> (Database, ShardWriter) {
    let (database, mut writers) = placed(1, plain, Arc::new(NoClaims)).await;
    (database, writers.remove(0))
}

/// Home appends the first split's `Prepare` for shard 1, as `stream_to_own` does, and its writer folds it.
async fn prepare(database: &Database, home: &mut ShardWriter) {
    database.home.begin_global(Record::Shard(ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(0x51), capacity: 16 }))
        .unwrap().commit().await.unwrap();
    home.catch_up().await.unwrap();
}

fn marked(home: &ShardWriter, unit: &UnitAnchorKey, cell: Cell) -> bool {
    home.head().meta.shard_placement().unit_scopes().is_marked(&unit.digest().0, registered_place(cell))
}

fn anchored(home: &ShardWriter, unit: &UnitAnchorKey, cell: Cell) -> bool {
    home.head().meta.shard_placement().unit_scopes().anchor(unit).is_some_and(|anchor| anchor.places.contains(&registered_place(cell)))
}

/// SHARD-v2 §5.1 K3, X12 (R56): the first split scans, then places. A database never placed registers nothing and refuses the
/// scan; its first split's `Prepare` turns registration on while an erase stays home's own; the scan registers every pair home's
/// files attach at the units' anchors with home's markers; the first `Place` then makes the database scoped, and a scan after it
/// is refused, since every row registered itself from the `Prepare` on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_split_scans_then_places() {
    let (database, mut home) = never_placed().await;
    let (one, two) = (key(b"unit-one"), key(b"unit-two"));
    let (first, second) = (cell_at(0x4000_0000, 1), cell_at(0x8000_0000, 2));
    let files = Files::of(vec![file("f1", [(one, first), (two, second)]), file("f2", [(one, second)])]);
    assert_eq!(home.head().meta.shard_placement().unit_scopes().registration(), Registration::Never, "N = 1 registers nothing");
    let refused = home.register_first_split(&files, None).await;
    assert_eq!(refused.unwrap_err().code, crate::errors::FIRST_SPLIT_UNSCANNED, "no scan before the first split's Prepare");

    prepare(&database, &mut home).await;
    let placement = home.head().meta.shard_placement();
    assert!(placement.registers_units() && !placement.scopes_erasure(), "the scan runs while an erase is still home's own");
    let scanned = home.register_first_split(&files, None).await.unwrap();
    assert_eq!((scanned.registered, scanned.files, scanned.parts), (3, 2, 0));
    home.catch_up().await.unwrap();
    for (unit, cell) in [(one, first), (two, second), (one, second)] {
        assert!(marked(&home, &unit, cell) && anchored(&home, &unit, cell), "home registered ({unit:?}, {cell:?})");
    }

    let place = database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    home.catch_up().await.unwrap();
    let placement = home.head().meta.shard_placement();
    assert_eq!(placement.version(), place.through.0);
    assert_eq!(placement.owner(first).shard, ShardId(1));
    assert_eq!(placement.owner(first).epoch, Some(1));
    assert_eq!(placement.owner(second).shard, ShardId::HOME);
    assert_eq!(home.head().meta.shard_placement().unit_scopes().registration(), Registration::Placed);
    assert!(home.head().meta.shard_placement().scopes_erasure(), "the first Place makes the database scoped, with no switch");
    assert_eq!(home.register_first_split(&files, None).await.unwrap_err().code, crate::errors::FIRST_SPLIT_UNSCANNED,
        "a placed database is never scanned again");
}

/// SHARD-v2 §5.1 X12 (R56): a crash in the middle of the scan resumes. The batches registered before it are durable and marked;
/// the scan run again registers only what is left, covers every file, and a third run registers nothing. Registration stays on
/// across the crash: the `Prepare` that turned it on is home's durable record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_mid_scan_resumes_and_registers_each_pair_once() {
    let (database, mut home) = never_placed().await;
    prepare(&database, &mut home).await;
    let (one, two) = (key(b"unit-one"), key(b"unit-two"));
    let (first, second, third) = (cell_at(0x4000_0000, 1), cell_at(0x8000_0000, 2), cell_at(0xc000_0000, 3));
    let files = Files::of(vec![file("f1", [(one, first)]), file("f2", [(two, second)]), file("f3", [(one, third)])]);
    *files.fail_at.lock().unwrap() = Some("f2".to_owned());

    assert!(home.register_first_split(&files, None).await.is_err(), "the scan stopped at the second file");
    home.catch_up().await.unwrap();
    assert!(marked(&home, &one, first), "the first file's pair is durable");
    assert!(!marked(&home, &two, second), "the second file was not reached");
    assert!(home.head().meta.shard_placement().registers_units() && !home.head().meta.shard_placement().scopes_erasure(),
        "the database stays prepared and unplaced");

    let resumed = home.register_first_split(&files, None).await.unwrap();
    assert_eq!((resumed.registered, resumed.files), (2, 3), "only the pairs not yet marked register, and every file is covered");
    home.catch_up().await.unwrap();
    for (unit, cell) in [(one, first), (two, second), (one, third)] {
        assert!(marked(&home, &unit, cell));
    }
    assert_eq!(home.register_first_split(&files, None).await.unwrap().registered, 0, "a scan run again registers nothing");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_accepts_a_commit_while_the_first_split_scan_waits_on_a_file() {
    use crate::multi::first_split::{HeldScanRoot, RunningScan, ScanWork};
    use crate::{multi::actor::lane::{Job, Lane, Routes, Work}, owner::reply::Reply};
    use std::time::Duration;
    use tokio::sync::{Notify, oneshot};

    struct PausedFile {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl FirstSplitFiles for PausedFile {
        async fn next(&self, _: &HeadState, after: Option<&str>) -> Result<Option<FileScan>> {
            if after.is_some() {
                return Ok(None);
            }
            self.entered.notify_one();
            self.release.notified().await;
            Ok(Some(file("f1", [(key(b"legacy-unit"), Cell::At(0x4000_0000_0000_0001))])))
        }
    }

    let (database, mut home) = never_placed().await;
    prepare(&database, &mut home).await;
    let head = home.head().clone();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let units = rtdb_unit_store::memory::units();
    let records = rtdb_unit_store::reclaim_ledger::CollectionRecords::new(&units);
    let held = HeldScanRoot { database: uuid::Uuid::from_u128(1), epoch: HOME_EPOCH.0, root: (10, [2; 32]) };
    records.hold_first_split_root(held.database, held.epoch, held.root).await.unwrap();
    let routes = Arc::new(Routes::new(Arc::clone(&database.home)));
    let gate = Arc::new(UnpublishedGate::new(database.port(ShardId::HOME).await, 1 << 20));
    let lane = Lane::spawn(home, routes.open(ShardId::HOME), Arc::clone(&routes), gate, Arc::new(Notify::new()), None);
    let scan = RunningScan::spawn(
        head, PausedFile { entered: Arc::clone(&entered), release: Arc::clone(&release) }, units.clone(), None, Arc::clone(&routes), held,
        ScanWork { places: Vec::new(), staged: true }, Arc::new(Notify::new()),
    );
    tokio::time::timeout(Duration::from_secs(2), entered.notified()).await.unwrap();

    let (reply, answer) = oneshot::channel();
    let request = super::executor::put(b"write-during-scan", Place::Home, &[4]);
    routes.dispatch(Job { request: Work::Request(ShardRequest::Plain(request)), hops: 0, reply: Reply::Receipt(reply) });
    tokio::time::timeout(Duration::from_secs(2), answer).await.unwrap().unwrap().unwrap();
    assert!(scan.completion.result().is_none());
    release.notify_one();
    scan.completion.clone().finished().await.unwrap();
    let (home, _) = lane.rest().await.unwrap();
    assert!(marked(&home, &key(b"legacy-unit"), Cell::At(0x4000_0000_0000_0001)));
}

/// SHARD-v2 §5.1 X12 (R56): a staged part from N = 1 is registered. A protected part staged while the database was never placed
/// attached nothing; the first split's scan reads it through home's staging root and registers its unit at its anchor with home's
/// marker at the part's row cell. With no staging ground the scan is refused while home holds a part, so the `Place` cannot
/// append over an unread part.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_staged_part_from_n_1_is_registered_by_the_first_split() {
    use rtdb_tx::publication::{Part, PartCell, PartKey};
    let (database, mut home) = never_placed().await;
    let (ground, id) = (super::staged::ground(), super::staged::publication(&home));
    let place = name_in(home.head().snapshot().lineage_keys(), 0x80);
    let unit = b"staged-unit".to_vec();
    let cell = super::staged::cell_of(&home, &place, b"row");
    let part = Part::new(Vec::new(), vec![put_with(&place, b"row", &[&unit], None)], None).unwrap();
    let root = home.head().meta.staging_root().clone();
    let (_, edit) = ground.directory()
        .stage(&root, &id, PartKey { cell: PartCell::at(cell), name: vec![1] }, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    home.commit_staging_edit(edit.expect("a new part edits the root"), None).await.unwrap();
    assert!(!marked(&home, &key(&unit), cell), "a part staged at N = 1 attached nothing");

    prepare(&database, &mut home).await;
    let files = Files::of(Vec::new());
    assert_eq!(home.register_first_split(&files, None).await.unwrap_err().code, crate::errors::FIRST_SPLIT_UNSCANNED,
        "home holds a part and the scan has no ground to read it through");
    let scanned = home.register_first_split(&files, Some(&ground)).await.unwrap();
    assert_eq!((scanned.registered, scanned.parts), (1, 1), "the staged part's unit registers and the part is covered");
    home.catch_up().await.unwrap();
    assert!(marked(&home, &key(&unit), cell) && anchored(&home, &key(&unit), cell));
    let again = home.register_first_split(&files, Some(&ground)).await.unwrap();
    assert_eq!((again.registered, again.parts), (0, 1), "a second pass registers nothing and covers the part again");
}
