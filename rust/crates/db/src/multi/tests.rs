use std::{
    sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    time::Duration,
};

use bytes::Bytes;
use rtdb_stream_journal::{
    BoxFuture, Genesis, Identity, Page, Result as JournalResult, StreamId, StreamJournal,
    reference::{FileJournal, Limits, MemoryJournal}, testing::{self, Call, Fault, FaultJournal},
};
use rtdb_crypt::LocalKms;
use rtdb_store::{MemoryStore, ObjectStore, read_file};
use rtdb_tx::transact::{
    Cell, Declaration, Guard, Op, Outcome, REQUIREMENT_FAILED, Resolution, Row, Version, Visibility, Window,
};
use rtdb_types::{
    EntityId, StructFields, TableRef, Value,
    rtdb_v1::{At, Basis, LabelScope, Layer, MAIN_BRANCH, ManagedCheckpointReservation, ManagedCheckpointTarget},
};

use super::*;
use tokio::sync::{Mutex, Notify};

mod dst;
mod protected_replay;

fn watch_receiver(seed: u8) -> rtdb_format::journal::StoreWatchReceiver {
    rtdb_format::journal::StoreWatchReceiver { session: [seed; 16], drain_key: [seed; 32] }
}

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
const LEASE: i64 = 100;
const DRIFT: i64 = 5;
const NODE_1_IDENTITY: Identity = Identity::from_static("urn:rtdb:test:1");
const NODE_2_IDENTITY: Identity = Identity::from_static("urn:rtdb:test:2");
const NODE_3_IDENTITY: Identity = Identity::from_static("urn:rtdb:test:3");
const SIGNED_PRINCIPALS: [&str; 3] = [
    "urn:logkeeper:client:rtdb-db-1",
    "urn:logkeeper:client:rtdb-db-2",
    "urn:logkeeper:client:rtdb-db-3",
];

async fn signed_keepers() -> (testing::Cluster, StreamId) {
    let keepers = testing::Cluster::start(testing::Options::new(SIGNED_PRINCIPALS)).await.unwrap();
    let journal = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap();
    let stream = journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    (keepers, stream)
}

async fn restart_keepers(keepers: &mut testing::Cluster) {
    keepers.shutdown().await.unwrap();
    for keeper in keepers.keepers() {
        keepers.restart(keeper).await.unwrap();
    }
}

struct Cluster {
    time: Arc<AtomicI64>,
    kms: Arc<LocalKms>,
    store: Arc<MemoryStore>,
}

impl Cluster {
    fn new() -> Self {
        let time = Arc::new(AtomicI64::new(10));
        let kms = Arc::new(LocalKms::new({
            let time = Arc::clone(&time);
            move || time.load(Ordering::SeqCst)
        }));
        Self {
            time,
            kms,
            store: Arc::new(MemoryStore::default()),
        }
    }

    fn at(&self, now: i64) {
        assert!(self.time.fetch_max(now, Ordering::SeqCst) <= now);
    }

    fn node(&self, n: u8, journal: Arc<dyn Journal>) -> MultiDatabase {
        self.node_for(DATABASE, n, journal)
    }

    fn node_for(&self, database: Uuid, n: u8, journal: Arc<dyn Journal>) -> MultiDatabase {
        let genesis = crate::fixture_genesis(database);
        self.node_on(database, genesis.stream_id(), n, journal)
            .with_stream_genesis(genesis).unwrap()
    }

    fn signed_node(&self, keepers: &testing::Cluster, stream: StreamId, n: u8) -> MultiDatabase {
        let journal = Arc::new(StreamJournal::for_cluster(keepers, SIGNED_PRINCIPALS[usize::from(n - 1)]).unwrap());
        self.node_on(DATABASE, stream, n, journal.clone()).with_history_journal(journal)
    }

    fn node_on(&self, database: Uuid, stream: StreamId, n: u8, journal: Arc<dyn Journal>) -> MultiDatabase {
        let time = Arc::clone(&self.time);
        MultiDatabase::new(
            MultiOptions {
                database,
                stream,
                node: ip(n),
                lease_micros: LEASE,
                drift_micros: DRIFT,
            },
            journal,
            self.store.clone(),
            self.kms.clone(),
            Arc::new(move || Timestamp(time.load(Ordering::SeqCst))),
        )
        .unwrap()
        .with_manifest_budget(rtdb_types::MemoryBudget::new(16 << 20))
    }
}

fn ip(n: u8) -> IpAddr {
    IpAddr::from([192, 0, 2, n])
}

fn live(n: u8) -> BTreeSet<IpAddr> {
    BTreeSet::from([ip(n)])
}

#[test]
fn an_ephemeral_key_vault_cannot_enable_multi_row_custody() {
    let journal = MemoryJournal::default();
    let database = Cluster::new().node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    assert!(!database.write_features().contains(&rtdb_tx::transact::ROW_CUSTODY));
    assert_eq!(database.with_row_custody().err().unwrap().code, "rtdb/row-custody");
}

#[tokio::test]
async fn ranked_catalog_replays_at_the_built_cut_after_later_writes() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let first = writer.transact(&put(1, 1, "first")).await.unwrap();
    let first = rtdb_index::branches::BranchCut { basis: first.basis, system_time: first.system_time };
    let build = writer.ranked_build().unwrap().unwrap();
    let memory = rtdb_types::MemoryBudget::new(16 << 20);
    writer.publish_ranked_catalog(build, vec![1], vec![Bytes::from_static(b"trie")], &memory).await.unwrap();

    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    follower.fresh_index().await.unwrap();
    let publication = follower.ranked_publication(first).unwrap();
    let files = publication.open(&memory).await.unwrap();
    assert_eq!(files.cut, first);
    assert_eq!(files.inventory, [1]);
    assert_eq!(files.files[0].0.as_ref(), b"trie");
    assert!(writer.ranked_build().unwrap().is_none());

    let second = writer.transact(&put(2, 2, "second")).await.unwrap();
    let second = rtdb_index::branches::BranchCut { basis: second.basis, system_time: second.system_time };
    let build = writer.ranked_build().unwrap().unwrap();
    let third = writer.transact(&put(3, 3, "third")).await.unwrap();
    let third = rtdb_index::branches::BranchCut { basis: third.basis, system_time: third.system_time };
    writer.publish_ranked_catalog(build, vec![2], vec![Bytes::from_static(b"second trie")], &memory).await.unwrap();
    follower.fresh_index().await.unwrap();
    assert_eq!(follower.ranked_publication(second).unwrap().open(&memory).await.unwrap().cut, second);
    assert!(follower.ranked_publication(third).is_none());
    assert!(follower.ranked_publication(first).is_some());
    assert!(follower.ranked_publication(rtdb_index::branches::BranchCut {
        system_time: Timestamp(first.system_time.0 + 1), ..first
    }).is_none());
}

/// An assignment an operator can repoint, as a directory would.
struct Repointed(std::sync::Mutex<Option<IpAddr>>);

impl crate::WriterAssignment for Repointed {
    fn preferred(&self, _: uuid::Uuid) -> Option<IpAddr> {
        *self.0.lock().unwrap()
    }
}

#[tokio::test]
async fn an_assignment_change_releases_the_writer_and_the_new_holder_seals_without_waiting() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut first = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut second = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    first.create().await.unwrap();
    let assignment = Repointed(std::sync::Mutex::new(Some(ip(1))));

    let Role::Writer(old) = first.tick(&assignment).await.unwrap() else { panic!("assigned node writes") };
    assert_eq!(second.tick(&assignment).await.unwrap(), Role::Follower);
    first.transact(&put(1, 1, "before")).await.unwrap();

    // The directory moves the deployment. The clock does not advance, so the
    // old lease is live: only `WriterRelease` lets the new holder seal.
    *assignment.0.lock().unwrap() = Some(ip(2));
    assert_eq!(second.tick(&assignment).await.unwrap(), Role::Follower);
    assert_eq!(first.tick(&assignment).await.unwrap(), Role::Follower);
    assert_eq!(first.transact(&put(2, 2, "denied")).await.unwrap_err().code, "rtdb/no-writer");
    let Role::Writer(new) = second.tick(&assignment).await.unwrap() else { panic!("new holder seals") };
    assert!(new > old, "the writer epoch is the sealed journal epoch");
    second.transact(&put(3, 3, "after")).await.unwrap();

    // Parked: no node is assigned, and the holder releases.
    *assignment.0.lock().unwrap() = None;
    assert_eq!(second.tick(&assignment).await.unwrap(), Role::Follower);
}

#[tokio::test]
async fn an_unknown_assignment_keeps_the_current_writer_without_promoting_a_follower() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    writer.create().await.unwrap();
    let role = writer.tick(&live(1)).await.unwrap();
    assert!(matches!(role, Role::Writer(_)));
    let unknown = crate::Assigned { preferred: None, known: false };

    cluster.at(75);
    assert_eq!(writer.tick(&unknown).await.unwrap(), role);
    cluster.at(115);
    writer.transact(&put(1, 1, "after the original lease")).await.unwrap();

    cluster.at(200);
    assert_eq!(follower.tick(&unknown).await.unwrap(), Role::Follower);
    assert!(matches!(follower.tick(&live(2)).await.unwrap(), Role::Writer(_)));
}

#[tokio::test]
async fn basis_reads_replay_the_quorum_confirmed_prefix_when_a_fresh_head_is_unavailable() {
    assert_basis_reads_replay_published_prefix(false).await;
}

#[tokio::test]
async fn ordered_basis_reads_replay_the_signed_prefix_when_a_fresh_head_is_unavailable() {
    assert_basis_reads_replay_published_prefix(true).await;
}

#[tokio::test]
async fn ordered_basis_reads_exclude_a_later_accepted_tail() {
    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    writer.create().await.unwrap();
    assert!(matches!(writer.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    let receipt = writer.transact(&put(1, 1, "published")).await.unwrap();
    let through = writer.state().head;
    let governing = keepers.keepers();
    for keeper in &governing {
        keepers.hold_publication(SIGNED_PRINCIPALS[0], *keeper, stream, through);
    }
    let pending = tokio::spawn(async move { writer.transact(&put(2, 2, "accepted")).await });
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let mut matching = 0;
            for keeper in &governing {
                if keepers.keeper_frontiers(*keeper, stream).await.is_ok_and(|(tail, head)| tail > through && head == through) {
                    matching += 1;
                }
            }
            if matching >= 2 { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();

    let history = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap());
    let faults = Arc::new(FaultJournal::new(history.clone()));
    let mut replica = cluster.node_on(DATABASE, stream, 2, faults.clone()).with_ordered_writer_grants();
    replica.stream.stream_quota_bytes = Some(history.stream_quota_bytes());
    replica.stream.history = Some(history);
    faults.inject(Call::Head, Fault::Unavailable);
    let (index, _) = replica.view_for(At::Exactly(receipt.basis)).await.unwrap();
    assert_eq!(index.head().basis, receipt.basis);
    assert_eq!(index.exact(receipt.basis).unwrap().basis, receipt.basis);
    pending.abort();
}

async fn assert_basis_reads_replay_published_prefix(ordered_writer_grants: bool) {
    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    if ordered_writer_grants {
        writer = writer.with_ordered_writer_grants();
    }
    writer.create().await.unwrap();
    assert!(matches!(writer.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    let first = writer.transact(&put(1, 1, "first")).await.unwrap();

    let history = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap());
    let faults = Arc::new(FaultJournal::new(history.clone()));
    let mut replica = cluster.node_on(DATABASE, stream, 2, faults.clone());
    replica.stream.stream_quota_bytes = Some(history.stream_quota_bytes());
    replica.stream.history = Some(history);
    if ordered_writer_grants {
        replica = replica.with_ordered_writer_grants();
    }
    assert_eq!(replica.fresh_view().await.unwrap().0.head().basis, first.basis);
    cluster.at(50);
    let second = writer.transact(&put(2, 2, "second")).await.unwrap();
    writer.checkpoint_retained_suffix(1).await.unwrap().unwrap();

    faults.inject(Call::Head, Fault::Unavailable);
    assert_eq!(replica.fresh_view().await.err().unwrap().code, "rtdb/journal-unavailable");
    faults.inject(Call::Head, Fault::Unavailable);
    let (index, _) = replica.view_for(At::Exactly(first.basis)).await.unwrap();
    assert_eq!(index.exact(first.basis).unwrap().basis, first.basis);
    assert_eq!(index.head().basis, second.basis);

    faults.inject(Call::Head, Fault::Unavailable);
    let (index, _) = replica.view_for(At::AtLeast(second.basis)).await.unwrap();
    assert_eq!(index.head().basis, second.basis);
    faults.inject(Call::Head, Fault::Unavailable);
    let ahead = Basis::new(second.basis.incarnation(), second.basis.position() + 1);
    let error = replica.view_for(At::Exactly(ahead)).await.err().unwrap();
    assert!(error.is(rtdb_types::AnomalyKind::BasisAhead));
    assert_eq!(replica.role(), Role::Follower);
}

#[tokio::test]
async fn assigned_follower_observes_settled_writer_progress_without_admitting_writes() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    writer.create().await.unwrap();
    assert!(matches!(writer.tick(&live(1)).await.unwrap(), Role::Writer(_)));

    let owner = Arc::new(());
    assert_eq!(writer.assign_follower(&owner).await.unwrap_err().code, "rtdb/follower-unavailable");
    let first = writer.transact(&put(1, 1, "first")).await.unwrap();
    follower.assign_follower(&owner).await.unwrap();
    let replacement = Arc::new(());
    assert_eq!(follower.assign_follower(&replacement).await.unwrap_err().code, "rtdb/follower-unavailable");
    assert_eq!(follower.follower_state(&replacement).err().unwrap().code, "rtdb/follower-unavailable");

    cluster.at(20);
    let second = writer.transact(&put(2, 2, "second")).await.unwrap();
    cluster.at(30);
    writer.renew().await.unwrap();
    let (local, _) = follower.follower_view(&owner).unwrap();
    assert_eq!(local.head().basis, first.basis);
    assert_eq!(local.cut(At::AtLeast(second.basis)).unwrap_err().code, "rtdb/basis-ahead");
    let (head, position) = follower.follower_writer_head(&owner).await.unwrap();
    assert_eq!(head, second.basis);
    assert_eq!(position + 1, writer.stream.head().await.unwrap().0);
    assert_eq!(follower.tick(&live(2)).await.unwrap(), Role::Follower);
    assert_eq!(follower.transact(&put(3, 3, "denied")).await.unwrap_err().code, "rtdb/no-writer");

    cluster.at(200);
    assert_eq!(follower.tick(&live(2)).await.unwrap(), Role::Follower);
    assert_eq!(follower.follower_writer_head(&owner).await.unwrap_err().code, "rtdb/follower-progress-unavailable");
    let (local, generation) = follower.follower_view(&owner).unwrap();
    assert_eq!(local.head().basis, second.basis);
    let retained = local.cut(At::Exactly(first.basis)).unwrap();
    assert_eq!(retained.basis, first.basis);
    assert_eq!(local.applied_position(retained).unwrap(), first.basis.position());
    follower.check_generation(generation).await.unwrap();
    drop(owner);
    assert!(matches!(follower.tick(&live(2)).await.unwrap(), Role::Writer(_)));
}

#[tokio::test]
async fn multi_driver_tokens_reroute_and_verify_the_row_footprint() {
    use rtdb_crypt::tokens::PageToken;
    use rtdb_types::rtdb_v1::{ClaimEvidence, ClaimFootprint, ClaimRegion, ClaimScope};

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let receipt = writer.transact(&put(1, 1, "original")).await.unwrap();
    let evidence = ClaimEvidence {
        scope: ClaimScope { branch: MAIN_BRANCH.into(), basis: receipt.basis, layer: Layer::Merged },
        footprint: ClaimFootprint::from_regions([ClaimRegion::Row {
            table: table(), iid: EntityId::Integer(1).iid(),
        }]),
    };
    let page = PageToken { basis: receipt.basis, clock: receipt.system_time, offset: 1, request: [5; 32] };
    let issuer = writer.token_authority();
    let claim = issuer.seal_claim(&evidence).await.unwrap();
    let after = issuer.seal_page(&page).await.unwrap();

    let follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    let rerouted = follower.token_authority();
    assert_eq!(rerouted.seal_claim(&evidence).await.unwrap(), claim);
    assert_eq!(rerouted.open_page(&after).await.unwrap(), page);

    writer.transact(&put(2, 2, "unrelated")).await.unwrap();
    let mut guarded = put(3, 3, "accepted");
    guarded.guards.push(Guard::Unchanged(claim));
    assert_eq!(writer.transact(&guarded).await.unwrap().outcome, Outcome::Then);
    writer.transact(&put(4, 1, "changed")).await.unwrap();
    guarded.key = vec![5; 16];
    assert_eq!(writer.transact(&guarded).await.unwrap().outcome, Outcome::Otherwise { failed: vec![0] });
}

fn table() -> TableRef {
    TableRef::new("public", "docs")
}

fn request(key: u8, op: Op) -> Transact {
    Transact {
        custody_request_digest: None,
        request_memory: None,
        key: vec![key; 16],
        require: vec![],
        window: Window::default(),
        guards: vec![],
        ops: vec![op],
        otherwise: vec![],
        requires: vec![],
    }
}

fn put(key: u8, id: i64, text: &str) -> Transact {
    request(
        key,
        Op::Put {
            branch: MAIN_BRANCH.into(),
            table: table(),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                custody_group: None,
                protected_columns: Vec::new(),
                custody_payload: None,
                cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(text.into())))]),
            }],
            if_absent: false,
        },
    )
}

fn store_write(request_key: u8, key: &[u8], value: Option<&[u8]>) -> Transact {
    use rtdb_tx::transact::{StoreAppend, StoreWrite};

    request(request_key, Op::Store(StoreAppend { alternative: None,
        writes: vec![StoreWrite { key: key.to_vec(), value: value.map(<[u8]>::to_vec), key_stamp: None, value_stamp: None }],
        bounds: Vec::new(),
        derives: Vec::new(),
        window: Window::default(),
    }))
}

#[tokio::test]
async fn store_purge_preflight_checks_exact_absence_guards_after_checkpoint_trim() {
    use rtdb_index::branches::store::KeyRange;

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let basis = writer.transact(&store_write(1, b"a", Some(b"live"))).await.unwrap().basis;
    let reads = [
        KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) },
        KeyRange { start: b"h".to_vec(), end: Some(b"i".to_vec()) },
    ];
    writer.transact(&store_write(2, b"i", Some(b"outside"))).await.unwrap();
    writer.check_store_purge_floor(basis, basis.position(), 0, &reads, None).await.unwrap();
    assert_eq!(writer.check_store_purge_floor(basis, basis.position(), i64::MAX, &reads, None)
        .await.unwrap_err().code, "rtdb.store/purge-clock");
    writer.transact(&store_write(3, b"held", Some(b"hold"))).await.unwrap();
    writer.transact(&store_write(4, b"held", None)).await.unwrap();
    writer.checkpoint(Vec::new()).await.unwrap();

    let error = writer.check_store_purge_floor(basis, basis.position(), 0, &reads, None).await.unwrap_err();
    assert_eq!(error.code, "rtdb.store/purge-guard");
    assert_eq!(error.context.get("read").and_then(|read| read.as_u64()), Some(1));
    let head = writer.stream.head().await.unwrap();
    assert_eq!(writer.publish_store_purge_floor(basis, basis.position(), 0, &reads, None).await.unwrap_err().code,
        "rtdb.store/purge-guard");
    assert_eq!(writer.stream.head().await.unwrap(), head);
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(follower.check_store_purge_floor(basis, basis.position(), 0, &reads, None).await.unwrap_err().code, "rtdb/no-writer");
    cluster.at(200);
    assert_eq!(writer.check_store_purge_floor(basis, basis.position(), 0, &reads, None).await.unwrap_err().code, "rtdb/no-writer");
    assert!(matches!(follower.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    assert_eq!(follower.check_store_purge_floor(basis, basis.position(), 0, &reads, None).await.unwrap_err().code, "rtdb.store/purge-guard");
}

#[tokio::test]
async fn store_purge_preflight_checks_committed_bases_and_preserves_native_retention() {
    use rtdb_index::branches::store::KeyRange;

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let old = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let current = writer.transact(&store_write(2, b"a", Some(b"new"))).await.unwrap().basis;
    let floor = current.position();
    let reads = [KeyRange { start: b"a".to_vec(), end: None }];
    let foreign = Basis::new([0; 16], floor);
    assert_eq!(writer.check_store_purge_floor(foreign, floor, 0, &reads, None).await.unwrap_err().code, "rtdb/foreign-basis");
    assert_eq!(writer.check_store_purge_floor(current, floor + 1, 0, &reads, None).await.unwrap_err().code, "rtdb.store/purge-floor-ahead");
    let empty = KeyRange { start: b"a".to_vec(), end: Some(b"a".to_vec()) };
    assert_eq!(writer.check_store_purge_floor(current, floor, 0, &[empty], None).await.unwrap_err().code, "rtdb.store/empty-range");

    let checkpoint = writer.checkpoint(Vec::new()).await.unwrap();
    let pin = writer.pin_checkpoint(checkpoint, None).await.unwrap();
    let control = writer.state().coordinates.position(writer.state().head).unwrap();
    let control = Basis::new(current.incarnation(), control);
    assert_eq!(writer.check_store_purge_floor(control, floor, 0, &reads, None).await.unwrap_err().code, "rtdb/unknown-basis");
    assert_eq!(writer.publish_store_purge_floor(current, floor, 0, &reads, None).await.unwrap_err().code, "rtdb.store/purge-pin");
    writer.release_pin(pin.id).await.unwrap();

    writer.transact(&request(3, Op::Fork {
        child: "held".into(), from: (MAIN_BRANCH.into(), old), writable: false, expires_at: None,
    })).await.unwrap();
    assert_eq!(writer.publish_store_purge_floor(current, floor, 0, &reads, None).await.unwrap_err().code, "rtdb.store/purge-retention");
    let dropped = writer.transact(&request(4, Op::DropBranch { branch: "held".into() })).await.unwrap().basis;
    let head = writer.stream.head().await.unwrap();
    writer.check_store_purge_floor(dropped, dropped.position(), 0, &reads, None).await.unwrap();
    assert_eq!(writer.stream.head().await.unwrap(), head);
    assert_eq!(writer.fresh_index().await.unwrap().exact(old).unwrap().basis, old);
    let replay = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap();
    assert_eq!(replay.basis, old);
    assert!(replay.replayed);
}

#[tokio::test]
async fn store_purge_floor_replays_through_deferred_and_classic_checkpoints() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, faults.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let first = writer.transact(&store_write(1, b"a", Some(b"first"))).await.unwrap().basis;
    writer.publish_store_purge_floor(first, first.position(), 0, &[], None).await.unwrap();
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();

    let second = writer.transact(&store_write(2, b"a", Some(b"second"))).await.unwrap().basis;
    let lower_bound_micros = writer.lower();
    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(writer.publish_store_purge_floor(second, second.position(), 0, &[], None).await.unwrap_err().category,
        AnomalyCategory::Interrupted);
    assert!(matches!(writer.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    let publication = writer.state().head;
    assert_eq!(writer.state().transactions.index().head().basis, second);
    assert_eq!(first_record(&writer, publication).await, Record::StorePurgeReclaim {
        since: second, keep_from: second.position(),
        clock: rtdb_format::journal::StorePurgeClock { census_micros: 0, lower_bound_micros },
    });
    writer.publish_store_purge_floor(second, second.position(), 0, &[], None).await.unwrap();
    assert_eq!(writer.publish_store_purge_floor(first, first.position(), 0, &[], None)
        .await.unwrap_err().code, "rtdb/cursor-expired");
    writer.publish_store_purge_floor(second, first.position(), 0, &[], None).await.unwrap();
    assert_eq!(writer.stream.head().await.unwrap(), publication);

    writer.announce_checkpoint(prepared).await.unwrap().manifest().unwrap();
    let mut reader = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    reader.fresh_index().await.unwrap();
    assert_eq!(reader.state().store_purge_floor, second.position());
    assert_eq!(reader.state().checkpointed_store_history_floor, first.position());

    let pin = Uuid::from_u128(9);
    assert_eq!(writer.pin_checkpoint_at(pin, first, None).await.unwrap_err().code, "rtdb/cursor-expired");
    writer.pin_checkpoint_at(pin, second, None).await.unwrap();
    writer.checkpoint(Vec::new()).await.unwrap();
    assert!(writer.retained_floor().unwrap() > publication);
    let mut reader = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(reader.fresh_index().await.unwrap().exact(first).unwrap().basis, first);
    assert_eq!(reader.state().store_purge_floor, second.position());
    assert_eq!(reader.state().checkpointed_store_history_floor, second.position());
    let export = reader.open_export(pin).await.unwrap();
    let destination = Uuid::from_u128(7);
    let mut restored = cluster.node_for(destination, 2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    restored.create().await.unwrap();
    restored.tick(&live(2)).await.unwrap();
    let cut = restored.restore_export(&export).await.unwrap();
    assert_eq!(cut.basis, Basis::new(*destination.as_bytes(), second.position()));
    assert_eq!(restored.state().store_purge_floor, 0);
    assert_eq!(restored.fresh_index().await.unwrap().store_history_floor(), second.position());
}

#[tokio::test]
async fn permission_only_store_floor_can_be_reclaimed_by_an_authorized_retry() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let old = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let current = writer.transact(&store_write(2, b"a", Some(b"current"))).await.unwrap().basis;
    let lease = writer.authority().unwrap();
    writer.append_control(lease, Record::StorePurgeFloor { since: current, keep_from: current.position() }).await.unwrap();
    let pin = writer.pin_checkpoint_at(Uuid::from_u128(5), old, None).await.unwrap();
    writer.checkpoint(Vec::new()).await.unwrap();

    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    cluster.at(200);
    successor.tick(&live(2)).await.unwrap();
    let index = successor.fresh_index().await.unwrap();
    let view = index.view(MAIN_BRANCH, At::Exactly(old), Layer::Merged, Timestamp(200)).unwrap();
    assert_eq!(view.store_value(b"a").unwrap(), Some(b"old".as_slice()));
    successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap();
    assert_eq!(successor.fresh_index().await.unwrap().store_history_floor(), current.position());
    let export = successor.open_export(pin.id).await.unwrap();
    let (cut, captured) = export.exact_checkpoint().await.unwrap();
    assert_eq!(cut.basis, old);
    let view = captured.index().view(MAIN_BRANCH, At::Exactly(old), Layer::Merged, Timestamp(200)).unwrap();
    assert_eq!(view.store_value(b"a").unwrap(), Some(b"old".as_slice()));
}

#[tokio::test]
async fn store_purge_keeps_boundary_values_receipts_and_recovery_roots() {
    use rtdb_index::branches::store::{KeyRange, store_table};

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let old_write = store_write(1, b"key", Some(b"superseded"));
    let old = writer.transact(&old_write).await.unwrap().basis;
    let untouched = writer.transact(&store_write(2, b"untouched", Some(b"anchor"))).await.unwrap().basis;
    let file = writer.write_file(b"unrelated").await.unwrap();
    let obsolete = writer.checkpoint(Vec::new()).await.unwrap();
    let boundary = writer.transact(&store_write(3, b"key", Some(b"replacement"))).await.unwrap().basis;
    let newest = writer.transact(&store_write(4, b"key", None)).await.unwrap().basis;
    let keys = KeyRange { start: b"key".to_vec(), end: Some(b"kez".to_vec()) };
    writer.publish_store_purge_floor(newest, boundary.position(), 0, std::slice::from_ref(&keys), None).await.unwrap();

    let check = |index: &rtdb_index::branches::BranchIndex| {
        let id = EntityId::Binary(b"key".to_vec());
        let latest = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(100)).unwrap();
        assert!(latest.store_value(b"key").unwrap().is_none());
        assert_eq!(latest.store_value(b"untouched").unwrap(), Some(b"anchor".as_slice()));
        assert_eq!(latest.history(&store_table(), &id).iter().map(|event| event.cut.basis).collect::<Vec<_>>(),
            vec![boundary, newest]);
        assert_eq!(latest.store_written_since(&keys, boundary).unwrap().as_deref(), Some(b"key".as_slice()));
        assert_eq!(latest.store_written_since(&keys, old).unwrap_err().code, "rtdb/cursor-expired");
        let at_floor = index.view(MAIN_BRANCH, At::Exactly(boundary), Layer::Merged, Timestamp(100)).unwrap();
        assert_eq!(at_floor.store_value(b"key").unwrap(), Some(b"replacement".as_slice()));
        assert_eq!(index.exact(untouched).unwrap().basis, untouched);
        assert!(index.view(MAIN_BRANCH, At::Exactly(old), Layer::Merged, Timestamp(100)).is_err());
    };
    check(&writer.fresh_index().await.unwrap());
    let mut replica = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    check(&replica.fresh_index().await.unwrap());
    assert_eq!(replica.state().checkpointed_store_history_floor, 0);

    assert_eq!(writer.pin_checkpoint(obsolete, None).await.unwrap_err().code, "rtdb/cursor-expired");
    let pin = writer.pin_checkpoint_at(Uuid::from_u128(9), boundary, None).await.unwrap();
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let orphan = writer.checkpoint_builder().build(capture).await.unwrap().manifest();
    let retained = writer.checkpoint(Vec::new()).await.unwrap();
    writer.pin_checkpoint(retained, None).await.unwrap();
    writer.reclaim_store_checkpoint_manifests().await.unwrap();
    assert!(read_manifest(writer.store.as_ref(), writer.stream.kms.as_ref(), obsolete).await
        .is_err_and(|error| error.is(rtdb_types::AnomalyKind::MissingObject)));
    assert!(read_manifest(writer.store.as_ref(), writer.stream.kms.as_ref(), orphan).await.is_ok());
    cluster.at(200);
    assert!(matches!(replica.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    let database = Arc::new(tokio::sync::Mutex::new(replica));
    let writes = WritePipeline::start(Arc::clone(&database));
    assert!(writes.bound_journal(u64::MAX).await.unwrap().is_none());

    let mut replica = database.lock().await;
    check(&replica.fresh_index().await.unwrap());
    assert!(replica.transact(&old_write).await.unwrap().replayed);
    assert!(read_manifest(replica.store.as_ref(), replica.stream.kms.as_ref(), orphan).await
        .is_err_and(|error| error.is(rtdb_types::AnomalyKind::MissingObject)));
    assert!(read_manifest(replica.store.as_ref(), replica.stream.kms.as_ref(), retained).await.is_ok());
    assert!(replica.open_export(pin.id).await.is_ok());
    assert!(rtdb_store::read_file(replica.store.as_ref(), replica.stream.kms.as_ref(), file).await.is_ok());
}

#[tokio::test]
async fn store_purge_floor_append_is_fenced_after_admission() {
    use rtdb_index::branches::store::KeyRange;

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let basis = writer.transact(&store_write(1, b"a", Some(b"first"))).await.unwrap().basis;
    let reads = [KeyRange { start: b"h".to_vec(), end: Some(b"i".to_vec()) }];

    gate.arm.store(true, Ordering::SeqCst);
    let publish = writer.publish_store_purge_floor(basis, basis.position(), 0, &reads, None);
    tokio::pin!(publish);
    tokio::select! {
        result = &mut publish => panic!("the floor returned before its append: {result:?}"),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    cluster.at(200);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    successor.transact(&store_write(2, b"held", Some(b"hold"))).await.unwrap();
    gate.release.notify_one();
    assert_eq!(publish.await.unwrap_err().code, "rtdb/writer-fenced");
    assert_eq!(successor.publish_store_purge_floor(basis, basis.position(), 0, &reads, None).await.unwrap_err().code,
        "rtdb.store/purge-guard");
    assert_eq!(successor.state().store_purge_floor, 0);
}

#[tokio::test]
async fn store_purge_retry_requires_the_current_journal_seal() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let basis = writer.transact(&store_write(1, b"a", Some(b"value"))).await.unwrap().basis;
    writer.publish_store_purge_floor(basis, basis.position(), 0, &[], None).await.unwrap();

    let head = writer.stream.head().await.unwrap();
    writer.publish_store_purge_floor(basis, basis.position(), 0, &[], None).await.unwrap();
    let successor = journal.handle(NODE_2_IDENTITY);
    let epoch = writer.authority().unwrap().epoch;
    assert_eq!(successor.seal(writer.journal_stream(), Epoch(epoch.0 + 1)).await.unwrap(), head);
    assert_eq!(writer.publish_store_purge_floor(basis, basis.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb/writer-fenced");
    assert_eq!(writer.stream.head().await.unwrap(), head);
}

#[tokio::test]
async fn queued_store_purge_keeps_its_slot_when_the_caller_drops_the_reply() {
    use rtdb_index::branches::store::KeyRange;

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let basis = writer.transact(&store_write(1, b"a", Some(b"value"))).await.unwrap().basis;
    let database = Arc::new(Mutex::new(writer));
    let writes = WritePipeline::start(Arc::clone(&database));
    let memory = rtdb_types::MemoryBudget::new(4096);
    let reservation = memory.try_reserve(4096).unwrap();
    let reads = vec![KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];

    gate.arm.store(true, Ordering::SeqCst);
    let mut publish = Box::pin(writes.publish_store_purge_floor(basis, basis.position(), 0, reads, None, reservation));
    tokio::select! {
        result = &mut publish => panic!("the floor returned before its append: {result:?}"),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    drop(publish);
    assert!(memory.try_reserve(1).is_none());
    gate.release.notify_one();
    let next = writes.transact(store_write(2, b"b", Some(b"next"))).await.unwrap().basis;
    assert_eq!(next.position(), basis.position() + 2);
    assert_eq!(database.lock().await.state().store_purge_floor, basis.position());
    assert!(memory.try_reserve(4096).is_some());
}

#[tokio::test]
async fn store_writer_prefix_distinguishes_unsettled_append_from_absent_lease() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.settled_store_writer().err().unwrap().code, "rtdb/no-writer");

    writer.tick(&live(1)).await.unwrap();
    let lease = writer.settled_store_writer().unwrap();
    let append = writer.reserve_control(lease, writer.state().generation, Record::WriterRelease { lease_until: lease.until }).unwrap();
    let error = writer.settled_store_writer().err().unwrap();
    assert_eq!(error.code, "rtdb.store/writer-prefix-unsettled");
    assert_eq!(error.message.as_deref(), Some("The writer has reserved a journal position beyond the applied prefix"));

    writer.commit_one(lease, append).await.unwrap();
    writer.withdraw_writer();
    assert_eq!(writer.settled_store_writer().err().unwrap().code, "rtdb/no-writer");
}

#[tokio::test]
async fn store_reply_waits_for_a_durable_append_to_apply() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let basis = writer.transact(&store_write(1, b"a", Some(b"first"))).await.unwrap().basis;
    let turn = writer.enter_local_store_read(At::Exactly(basis)).await.unwrap();
    let before = writer.state().head;
    let stream = writer.journal_stream();
    let database = Arc::new(Mutex::new(writer));
    let writes = WritePipeline::start(database.clone());

    gate.block_after_append.store(true, Ordering::SeqCst);
    let mut write = Box::pin(writes.transact(store_write(2, b"b", Some(b"second"))));
    tokio::select! {
        result = &mut write => panic!("write returned before applying: {result:?}"),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    let committed = journal.handle(NODE_2_IDENTITY).head(stream).await.unwrap();
    assert_eq!(committed, next(before).unwrap());
    assert_eq!(database.lock().await.state().head, before);
    let mut confirmation = Box::pin(writes.check_local_store_basis(basis, &[], Some(&turn)));
    tokio::select! {
        biased;
        result = &mut confirmation => panic!("read was certified before applying: {result:?}"),
        () = std::future::ready(()) => {},
    }

    gate.release.notify_one();
    write.await.unwrap();
    confirmation.await.unwrap();
    assert_eq!(database.lock().await.state().head, committed);
    writes.shutdown().await.unwrap();
}

#[tokio::test]
async fn store_version_holds_and_purge_share_the_writer_queue() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let database = Arc::new(Mutex::new(writer));
    let writes = WritePipeline::start(database.clone());
    let old = writes.transact(store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let current = writes.transact(store_write(2, b"a", Some(b"new"))).await.unwrap().basis;
    let reader = [1; 32];
    let retain = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(40), change_history: true };
    let memory = rtdb_types::MemoryBudget::new(4096);
    let purge = || writes.publish_store_purge_floor(current, current.position(), 0, Vec::new(), None, memory.try_reserve(1024).unwrap());

    let StoreVersionHoldReply::Held(first) = writes.store_version_hold(reader, retain).await.unwrap() else { panic!("expected a hold"); };
    assert_eq!(first.key.basis, old);
    assert_eq!(first.expires_at, Timestamp(40));
    assert_eq!(purge().await.unwrap_err().code, "rtdb.store/purge-retention");
    writes.publish_store_purge_floor(current, old.position(), 0, Vec::new(), None, memory.try_reserve(1024).unwrap()).await.unwrap();

    let wrong_version = StoreVersionHoldKey { basis: current, ..first.key };
    assert_eq!(writes.store_version_hold(reader, StoreVersionHoldRequest::Reopen(wrong_version)).await.unwrap_err().code,
        "rtdb.store/hold-unavailable");
    let release = StoreVersionHoldRequest::Release(first.key);
    assert_eq!(writes.store_version_hold([2; 32], release).await.unwrap_err().code, "rtdb.store/hold-unavailable");
    assert_eq!(writes.store_version_hold(reader, StoreVersionHoldRequest::Reopen(first.key)).await.unwrap(),
        StoreVersionHoldReply::Held(first));
    assert_eq!(writes.store_version_hold(reader, release).await.unwrap(), StoreVersionHoldReply::Released(first.key));
    assert_eq!(writes.store_version_hold(reader, release).await.unwrap_err().code, "rtdb.store/hold-unavailable");

    let StoreVersionHoldReply::Held(second) = writes.store_version_hold(reader, retain).await.unwrap() else { panic!("expected a hold"); };
    assert_ne!(first.key.id, second.key.id);
    let turn = database.lock().await.enter_held_store_watch(current, reader, second.key, [9; 16], watch_receiver(8)).await.unwrap();
    cluster.at(35);
    assert_eq!(database.lock().await.check_local_store_basis(current, &[], Some(&turn)).await.unwrap_err().code,
        "rtdb/cursor-expired");
    assert_eq!(writes.store_version_hold(reader, StoreVersionHoldRequest::Reopen(second.key)).await.unwrap_err().code,
        "rtdb.store/hold-unavailable");
    assert_eq!(purge().await.unwrap_err().code, "rtdb.store/purge-retention");
    cluster.at(40 + DRIFT);
    assert_eq!(purge().await.unwrap_err().code, "rtdb.store/purge-retention");
    drop(turn);
    assert_eq!(purge().await.unwrap_err().code, "rtdb.store/purge-retention");
    database.lock().await.finish_held_store_watch(StoreVersionHoldKey { basis: old, id: [9; 16] }, reader, watch_receiver(8)).await.unwrap();
    purge().await.unwrap();
    assert_eq!(writes.store_version_hold(reader, StoreVersionHoldRequest::Reopen(second.key)).await.unwrap_err().code,
        "rtdb/cursor-expired");
    assert_eq!(writes.store_version_hold(reader, retain).await.unwrap_err().code, "rtdb/cursor-expired");
    writes.shutdown().await.unwrap();
}

#[tokio::test]
async fn store_version_hold_survives_checkpoint_and_replacement_writer() {
    use rtdb_index::branches::store::{KeyRange, Projection, StoreRead};

    use super::store_hold::StoreReadPoint;

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let first = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let old = writer.transact(&store_write(2, b"b", Some(b"retained"))).await.unwrap().basis;
    let current = writer.transact(&store_write(3, b"a", Some(b"new"))).await.unwrap().basis;
    let reader = [1; 32];
    let retain = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(1_000), change_history: false };
    let StoreVersionHoldReply::Held(hold) = writer.store_version_hold(reader, retain).await.unwrap() else { panic!("expected a hold"); };
    let reopen = StoreVersionHoldRequest::Reopen(hold.key);
    let exact = StoreReadPoint::Read(At::Exactly(old));
    let receiver = watch_receiver(8);
    let stale_id = [11; 16];
    let stale = writer.enter_held_store_turn(exact, reader, hold.key, stale_id, receiver).await.unwrap();
    let through = writer.state().head;
    writer.checkpoint(Vec::new()).await.unwrap();
    assert!(writer.retained_floor().unwrap() > through);
    let next_journal = Arc::new(journal.handle(NODE_2_IDENTITY));
    let mut successor = cluster.node(2, next_journal.clone());
    assert_eq!(successor.store_version_hold(reader, reopen).await.unwrap_err().code, "rtdb/no-writer");
    let epoch = writer.authority().unwrap().epoch;
    let head = writer.stream.head().await.unwrap();
    assert_eq!(next_journal.seal(writer.journal_stream(), Epoch(epoch.0 + 1)).await.unwrap(), head);
    assert_eq!(writer.store_version_hold(reader, reopen).await.unwrap_err().code, "rtdb/writer-fenced");
    cluster.at(200);
    successor.tick(&live(2)).await.unwrap();
    assert_eq!(writer.store_version_hold(reader, reopen).await.unwrap_err().code, "rtdb/no-writer");
    assert_eq!(successor.store_version_hold([2; 32], reopen).await.unwrap_err().code, "rtdb.store/hold-unavailable");
    assert_eq!(successor.store_version_hold(reader, reopen).await.unwrap(), StoreVersionHoldReply::Held(hold));
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");
    assert_eq!(successor.enter_held_store_watch(current, reader, hold.key, [9; 16], watch_receiver(8)).await.err().unwrap().code,
        "rtdb/cursor-expired");
    assert_eq!(successor.check_local_store_basis(old, &[], Some(&stale)).await.unwrap_err().code,
        "rtdb.store/stale-read-turn");
    drop(stale);
    successor.finish_held_store_watch(StoreVersionHoldKey { basis: old, id: stale_id }, reader, receiver).await.unwrap();
    let id = [9; 16];
    let wrong = StoreReadPoint::Read(At::Exactly(current));
    assert_eq!(successor.enter_held_store_turn(wrong, reader, hold.key, id, receiver).await.err().unwrap().code,
        "rtdb/cursor-expired");
    let earlier = Basis::new(old.incarnation(), old.position() - 1);
    let before_window = StoreReadPoint::ReadWindow(At::Exactly(earlier));
    assert_eq!(successor.enter_held_store_turn(before_window, reader, hold.key, id, receiver).await.err().unwrap().code,
        "rtdb/cursor-expired");
    let window_id = [10; 16];
    let in_window = StoreReadPoint::ReadWindow(At::Exactly(current));
    let window = successor.enter_held_store_turn(in_window, reader, hold.key, window_id, receiver).await.unwrap();
    assert_eq!(window.basis(), current);
    let turn = successor.enter_held_store_turn(exact, reader, hold.key, id, receiver).await.unwrap();
    let (index, _) = successor.fresh_view().await.unwrap();
    for (read_turn, expected, written) in [(&turn, b"old".as_slice(), first), (&window, b"new".as_slice(), current)] {
        let basis = read_turn.basis();
        let view = index.view(MAIN_BRANCH, At::Exactly(basis), Layer::Merged, Timestamp(200)).unwrap();
        let read = StoreRead {
            range: KeyRange { start: b"a".to_vec(), end: Some(b"c".to_vec()) },
            after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false,
        };
        let page = view.store_page(&read).unwrap();
        assert_eq!(page.cut.basis, basis);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].value.as_deref(), Some(expected));
        assert_eq!(page.entries[0].written, written);
        assert_eq!(page.resume.as_deref(), Some(b"a".as_slice()));
        let page = view.store_page(&StoreRead { after: page.resume, ..read }).unwrap();
        assert_eq!(page.cut.basis, basis);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].value.as_deref(), Some(b"retained".as_slice()));
        assert_eq!(page.entries[0].written, old);
        assert!(page.resume.is_none());
        successor.check_local_store_basis(basis, &[], Some(read_turn)).await.unwrap();
    }
    let release = StoreVersionHoldRequest::Release(hold.key);
    assert_eq!(successor.store_version_hold(reader, release).await.unwrap(), StoreVersionHoldReply::Released(hold.key));
    successor.check_local_store_basis(old, &[], Some(&turn)).await.unwrap();
    successor.check_local_store_basis(current, &[], Some(&window)).await.unwrap();
    drop(window);
    drop(turn);
    assert_eq!(successor.enter_held_store_turn(exact, reader, hold.key, id, receiver).await.err().unwrap().code,
        "rtdb/cursor-expired");
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");
    successor.finish_held_store_watch(StoreVersionHoldKey { basis: old, id }, reader, receiver).await.unwrap();
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");
    successor.finish_held_store_watch(StoreVersionHoldKey { basis: old, id: window_id }, reader, receiver).await.unwrap();
    successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap();
    assert_eq!(successor.store_version_hold(reader, retain).await.unwrap_err().code, "rtdb/cursor-expired");
}

#[tokio::test]
async fn store_watch_receipt_fences_journal_trim_through_release_and_drain() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let old = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let current = writer.transact(&store_write(2, b"a", Some(b"new"))).await.unwrap().basis;
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();

    let reader = [1; 32];
    let retain = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(1_000), change_history: true };
    let StoreVersionHoldReply::Held(held) = writer.store_version_hold(reader, retain).await.unwrap()
        else { panic!("expected a watch receipt"); };
    assert!(held.change_history);
    assert!(writer.announce_checkpoint(prepared).await.unwrap().manifest().is_none());
    assert!(writer.checkpoint_retained_suffix(1).await.unwrap().is_none());
    assert!(writer.fresh_history().await.unwrap().after_floor <= old.position());
    let control = Basis::new(current.incarnation(), writer.fresh_history().await.unwrap().through);
    assert!(control > current);
    assert_eq!(writer.enter_local_store_read(At::Exactly(control)).await.err().unwrap().code,
        "rtdb/unknown-basis");
    let ahead = Basis::new(current.incarnation(), control.position() + 1);
    assert_eq!(writer.enter_local_store_watch(ahead).await.err().unwrap().code, "rtdb/change-basis-ahead");
    let ordinary = writer.enter_local_store_watch(control).await.unwrap();
    writer.check_local_store_basis(control, &[], Some(&ordinary)).await.unwrap();
    drop(ordinary);
    assert_eq!(writer.enter_held_store_watch(control, [2; 32], held.key, [9; 16], watch_receiver(8)).await.err().unwrap().code,
        "rtdb/cursor-expired");
    let turn = writer.enter_held_store_watch(control, reader, held.key, [9; 16], watch_receiver(8)).await.unwrap();
    writer.store_version_hold(reader, StoreVersionHoldRequest::Release(held.key)).await.unwrap();
    assert_eq!(writer.enter_held_store_watch(control, reader, held.key, [9; 16], watch_receiver(8)).await.err().unwrap().code,
        "rtdb/cursor-expired");
    writer.check_local_store_basis(control, &[], Some(&turn)).await.unwrap();
    assert!(writer.checkpoint_retained_suffix(1).await.unwrap().is_none());
    drop(turn);
    writer.finish_held_store_watch(StoreVersionHoldKey { basis: old, id: [9; 16] }, reader, watch_receiver(8)).await.unwrap();

    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    let StoreVersionHoldReply::Held(released) = writer.store_version_hold(reader, retain).await.unwrap()
        else { panic!("expected a watch receipt"); };
    writer.store_version_hold(reader, StoreVersionHoldRequest::Release(released.key)).await.unwrap();
    writer.announce_checkpoint(prepared).await.unwrap().manifest().unwrap();
    let mut replacement = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    replacement.fresh_index().await.unwrap();
    assert!(replacement.fresh_history().await.unwrap().after_floor > old.position());
    assert_eq!(writer.enter_local_store_watch(old).await.err().unwrap().code, "rtdb/cursor-expired");
    assert_eq!(writer.store_version_hold(reader, retain).await.unwrap_err().code, "rtdb/cursor-expired");
}

#[tokio::test]
async fn admitted_store_watch_retains_history_after_release_and_writer_replacement() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let old = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let current = writer.transact(&store_write(2, b"a", Some(b"new"))).await.unwrap().basis;
    let reader = [1; 32];
    let acquire = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(40), change_history: true };
    let StoreVersionHoldReply::Held(hold) = writer.store_version_hold(reader, acquire).await.unwrap()
        else { panic!("expected a watch receipt"); };
    let use_key = StoreVersionHoldKey { basis: old, id: [9; 16] };
    let session = [8; 16];
    let original = rtdb_crypt::store_watch_drain::Signer::from_seed(&[7; 32], session).unwrap();
    let receiver = rtdb_format::journal::StoreWatchReceiver { session, drain_key: original.public_key() };
    let body = writer.enter_held_store_watch(current, reader, hold.key, use_key.id, receiver).await.unwrap();
    writer.store_version_hold(reader, StoreVersionHoldRequest::Release(hold.key)).await.unwrap();

    cluster.at(200);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    successor.tick(&live(2)).await.unwrap();
    assert_eq!(successor.store_version_hold(reader, StoreVersionHoldRequest::Reopen(use_key)).await.unwrap_err().code,
        "rtdb.store/hold-unavailable");
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");
    assert!(successor.checkpoint_retained_suffix(1).await.unwrap().is_none());
    assert_eq!(successor.finish_held_store_watch(use_key, [2; 32], receiver).await.unwrap_err().code, "rtdb.store/stale-read-turn");
    assert_eq!(successor.finish_held_store_watch(use_key, reader, watch_receiver(7)).await.unwrap_err().code, "rtdb.store/stale-read-turn");

    let replacement = rtdb_crypt::store_watch_drain::Signer::from_seed(&[6; 32], session).unwrap();
    let drain = |signer: &rtdb_crypt::store_watch_drain::Signer| StoreVersionHoldRequest::DrainWatch {
        key: hold.key, proof: rtdb_crypt::store_watch_drain::Proof::decode(&signer.drained()).unwrap(),
    };
    assert_eq!(successor.store_version_hold(reader, drain(&replacement)).await.unwrap_err().code, "rtdb.store/watch-drain");

    // The original worker signs only after its closed receiver drains.
    drop(body);
    let expected = StoreVersionHoldReply::WatchDrained { key: hold.key, receiver: session };
    successor.store_version_hold([2; 32], drain(&original)).await.unwrap();
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");
    assert_eq!(successor.store_version_hold(reader, drain(&original)).await.unwrap(), expected);
    assert_eq!(successor.store_version_hold(reader, drain(&original)).await.unwrap(), expected);
    successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap();
}

#[tokio::test]
async fn store_watch_receipt_survives_trim_of_controls_after_its_cut() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let old = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let current = writer.transact(&store_write(2, b"a", Some(b"new"))).await.unwrap().basis;
    let watched = [rtdb_index::branches::store::KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];
    let history = writer.fresh_history().await.unwrap();
    assert_eq!(history.store_touches.first_touch(&watched, old.position()).unwrap().map(|touch| touch.position), Some(current.position()));

    let reader = [1; 32];
    let acquire = StoreVersionHoldRequest::Retain { basis: current, expires_at: Timestamp(1_000), change_history: true };
    let StoreVersionHoldReply::Held(hold) = writer.store_version_hold(reader, acquire).await.unwrap()
        else { panic!("expected a watch receipt"); };
    let control = writer.fresh_history().await.unwrap().through;
    assert!(control > current.position());
    let active = writer.enter_held_store_watch(current, reader, hold.key, [9; 16], watch_receiver(8)).await.unwrap();
    writer.checkpoint(Vec::new()).await.unwrap();
    let history = writer.fresh_history().await.unwrap();
    assert_eq!(history.after_floor, current.position());
    assert_eq!(history.store_touches.first_touch(&watched, 0).unwrap(), None);
    writer.check_local_store_basis(current, &[], Some(&active)).await.unwrap();
    drop(active);
    writer.finish_held_store_watch(StoreVersionHoldKey { basis: current, id: [9; 16] }, reader, watch_receiver(8)).await.unwrap();
    assert_eq!(writer.enter_local_store_watch(old).await.err().unwrap().code, "rtdb/cursor-expired");

    cluster.at(200);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    successor.tick(&live(2)).await.unwrap();
    assert_eq!(successor.fresh_history().await.unwrap().after_floor, current.position());
    assert_eq!(successor.store_version_hold(reader, StoreVersionHoldRequest::Reopen(hold.key)).await.unwrap(),
        StoreVersionHoldReply::Held(hold));
    let new = successor.transact(&store_write(3, b"a", Some(b"third"))).await.unwrap().basis;
    let history = successor.fresh_history().await.unwrap();
    assert_eq!(history.groups.len(), 1);
    assert_eq!(history.groups[0].cut.basis, new);
    assert_eq!(history.store_touches.first_touch(&watched, current.position()).unwrap().map(|touch| touch.position), Some(new.position()));
    let _turn = successor.enter_held_store_watch(current, reader, hold.key, [9; 16], watch_receiver(8)).await.unwrap();
    assert!(successor.checkpoint_retained_suffix(1).await.unwrap().is_none());
}

async fn text_at(node: &mut MultiDatabase, branch: &str, id: i64) -> Option<Value> {
    let time = (node.clock)();
    let index = node.fresh_index().await.unwrap();
    let view = index.view(branch, At::Latest, Layer::Merged, time).unwrap();
    view.row(&table(), &EntityId::Integer(id), time)
        .and_then(|row| row.image_at(time))
        .and_then(|image| image.cells.get("text").cloned())
}

#[tokio::test]
async fn multi_driver_requires_refuses_a_displaced_owner_and_recovers_the_receipt() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let writes = WritePipeline::start(Arc::new(Mutex::new(writer)));
    let original = writes.transact(put(1, 1, "original owner")).await.unwrap();
    let successor = writes.transact(put(2, 1, "new owner")).await.unwrap();

    let version = |id, expect| Guard::Version {
        branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(id), valid_at: None, expect,
    };
    let mut stale = put(3, 2, "then");
    stale.requires = vec![version(1, Version::Written(original.basis))];
    stale.guards = vec![version(2, Version::Present)];
    stale.otherwise = put(3, 3, "otherwise").ops;
    let refused = writes.transact(stale.clone()).await.unwrap();
    assert_eq!(refused.outcome, Outcome::Refused {
        error: Anomaly::new(AnomalyCategory::Conflict, REQUIREMENT_FAILED, "Requirement 0 failed"),
    });

    cluster.at(30);
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    let replayed = Receipt { replayed: true, ..refused };
    assert_eq!(follower.tx_status(&stale.key).await.unwrap(), replayed);
    assert_eq!(writes.transact(stale.clone()).await.unwrap(), replayed);
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 1).await, Some(Value::Utf8("new owner".into())));
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 2).await, None);
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 3).await, None);

    stale.key = vec![4; 16];
    stale.requires = vec![version(1, Version::Written(successor.basis))];
    let receipt = writes.transact(stale).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Otherwise { failed: vec![0] });
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 2).await, None);
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 3).await, Some(Value::Utf8("otherwise".into())));
}

#[tokio::test]
async fn multi_driver_replays_genesis_settlement_and_a_file_checkpoint() {
    let files = tempfile::tempdir().unwrap();
    let path = files.path().join("journal");
    let journal = FileJournal::open(&path, Limits::default()).unwrap();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let before = writer.transact(&put(2, 2, "earlier transaction")).await.unwrap();
    let mut timed = put(1, 1, "published");
    timed.window.before = Some(Timestamp(30));
    let receipt = writer.transact(&timed).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    assert_eq!(receipt.basis.position(), 4);
    assert!(receipt.system_time > before.system_time);
    let original = Lsn(receipt.basis.position() - 1);
    let page = writer.stream.read(original).await.unwrap();
    let (position, bytes) = &page.records[0];
    assert_eq!(*position, original);
    let entry = writer.stream.decode(*position, bytes).await.unwrap();
    let Record::Tx { payload, .. } = entry.record else { panic!("expected the original Tx"); };
    let TransactionRecord::Tx(record) = TransactionRecord::decode(&payload).unwrap()
        else { panic!("expected a resolved Tx"); };
    assert_eq!(record.admission(), (timed.key.as_slice(), Timestamp(10), timed.logical_sha256().unwrap()));
    assert_eq!(record.canonical_request().unwrap().as_bytes(), timed.canonical_request().unwrap().as_bytes());
    assert!(record.admission().1 < receipt.system_time);
    assert_eq!(record.effects().len(), 1);
    writer.checkpoint(vec![]).await.unwrap();
    assert_eq!(writer.retained_floor(), Some(Lsn(5)));
    drop(writer);
    drop(journal);

    let journal = FileJournal::open(path, Limits::default()).unwrap();
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Follower);
    assert_eq!(
        successor.tx_status(&timed.key).await.unwrap().basis,
        receipt.basis
    );
    cluster.at(receipt.system_time.0);
    assert_eq!(
        text_at(&mut successor, MAIN_BRANCH, 1).await,
        Some(Value::Utf8("published".into()))
    );
    cluster.at(116);
    assert_eq!(
        successor.tick(&live(2)).await.unwrap(),
        Role::Writer(Epoch(2))
    );
    assert!(successor.transact(&timed).await.unwrap().replayed);
    timed.window.before = Some(Timestamp(31));
    assert_eq!(successor.transact(&timed).await.unwrap_err().code, "rtdb/idempotency-key");
}

#[tokio::test]
async fn managed_checkpoint_pin_is_exclusive_and_restores_after_a_lost_reply() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut source = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    source.create().await.unwrap();
    source.tick(&live(1)).await.unwrap();
    let selected = source.transact(&put(1, 1, "at the reserved cut")).await.unwrap().basis;
    let pin = Uuid::from_u128(3);
    let destination = Uuid::from_u128(7);
    let target = ManagedCheckpointTarget { incarnation: *destination.as_bytes(), request: [8; 32] };
    let source_identity = source.pin_managed_checkpoint(pin, selected, target).await.unwrap();
    let reservation = ManagedCheckpointReservation { source: source_identity, target, reserved_at: Basis::new([6; 16], 4) };

    assert_eq!(source.pin_managed_checkpoint(pin, selected, target).await.unwrap(), source_identity);
    assert_eq!(source.pin_checkpoint_at(pin, selected, None).await.unwrap_err().code, "rtdb/pin-id");
    assert_eq!(source.open_pin(pin).await.err().unwrap().code, "rtdb/managed-checkpoint-custody");
    assert_eq!(source.open_export(pin).await.err().unwrap().code, "rtdb/managed-checkpoint-custody");
    assert_eq!(source.release_pin(pin).await.unwrap_err().code, "rtdb/managed-checkpoint-custody");
    let changed = ManagedCheckpointReservation { target: ManagedCheckpointTarget { request: [9; 32], ..target }, ..reservation };
    assert!(source.open_managed_checkpoint(changed).await.is_err());
    source.checkpoint(Vec::new()).await.unwrap();
    let mut follower = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    let export = follower.open_managed_checkpoint(reservation).await.unwrap();

    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_2_IDENTITY))));
    let mut child = cluster.node_for(destination, 2, faults.clone());
    child.create().await.unwrap();
    child.tick(&live(2)).await.unwrap();
    child.require_managed_checkpoint_destination(reservation).await.unwrap();
    assert!(child.restore_export(&export).await.is_err());
    assert!(child.restore_managed_checkpoint(&export, changed).await.is_err());
    assert!(child.require_managed_checkpoint_restore(reservation).await.is_err());

    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(child.restore_managed_checkpoint(&export, reservation).await.unwrap_err().category, AnomalyCategory::Interrupted);
    let mut reopened = cluster.node_for(destination, 3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    let (basis, view, _) = reopened.require_managed_checkpoint_restore(reservation).await.unwrap();
    assert_eq!(basis, Basis::new(target.incarnation, selected.position()));
    assert_eq!(view.head().basis, basis);
    assert_eq!(text_at(&mut reopened, MAIN_BRANCH, 1).await, Some(Value::Utf8("at the reserved cut".into())));
    assert!(source.release_managed_checkpoint(changed).await.is_err());
    source.release_managed_checkpoint(reservation).await.unwrap();
    source.release_managed_checkpoint(reservation).await.unwrap();
    assert_eq!(follower.open_managed_checkpoint(reservation).await.err().unwrap().code, "rtdb/unknown-pin");
    assert_eq!(reopened.require_managed_checkpoint_restore(reservation).await.unwrap().0, basis);
}

#[tokio::test]
async fn native_checkpoint_keeps_original_occurrences_and_fences_reads_until_the_reciprocal_drain() {
    use rtdb_index::branches::{BranchCut, BranchEvent, WrittenVersion};
    use rtdb_tx::transact::{CustodyPayload, CustodyPlacement, CustodyPlacementCommitments, CustodyWriterFence, DerivedCustodyReservation};
    use rtdb_types::Interval;
    use rtdb_types::rtdb_v1::{
        DependentApplicationKey, DependentCustodyReceipt, DependentKeyCustody, DependentKeyDisposition,
        DependentKeyTerminal, NativeCustodyFence, NativeDependentCustodyDisposition, NativeDependentCustodyEnrollment,
        NativeDependentCustodyMember, NativeDependentCustodyOrder, NativeDependentCustodyScope, NativeDependentPoint, NativeDependentRead,
    };
    use sha2::{Digest, Sha256};

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut source = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    source.create().await.unwrap();
    source.tick(&live(1)).await.unwrap();
    let fork_at = source.fresh_index().await.unwrap().head().basis;
    let fork = request(50, Op::Fork {
        child: "copied-point".into(), from: (MAIN_BRANCH.into(), fork_at), writable: true, expires_at: None,
    });
    let forked = append_custody_fixture(&mut source, &fork).await;
    assert_eq!(forked.outcome, Outcome::Then);
    let linked_valid = Interval::from_micros(0, 10_000).unwrap();
    let registry = TableRef::new("public", "custody_registry");
    let mut placements = Vec::new();
    for n in [1, 2] {
        let group = [n; 16];
        let binding = [n; 32];
        let carrier = vec![n; 12];
        let vault = source.token_authority().custody_vault();
        vault.create(group).await.unwrap();
        let clear = serde_json::to_vec(&StructFields::from([("carrier".into(), Value::Binary(carrier.clone()))])).unwrap();
        let envelope = vault.seal(group, binding, &clear).await.unwrap();
        let occurrence = Op::PlaceCustodyRow {
            branch: MAIN_BRANCH.into(), table: table(),
            row: Row {
                id: EntityId::Integer(i64::from(n)), valid: None, cells: StructFields::new(),
                custody_group: Some(group), protected_columns: vec!["carrier".into()],
                custody_payload: Some(CustodyPayload { binding, envelope: envelope.clone() }),
            },
            placement: CustodyPlacement {
                placement_id: group, reservation: None, derived: None, carrier_column: "carrier".into(), link_column: None,
                commitments: Some(CustodyPlacementCommitments { carrier_sha256: Sha256::digest(carrier).into(), link_sha256: None }),
            },
        };
        let mut write = request(n, Op::CreateCustodyGroup { group });
        write.ops.push(occurrence);
        if n == 1 {
            let carrier = vec![3; 12];
            let link = vec![4; 12];
            let carrier_sha256 = Sha256::digest(&carrier).into();
            let link_sha256 = Sha256::digest(&link).into();
            let clear = serde_json::to_vec(&StructFields::from([
                ("carrier".into(), Value::Binary(carrier)), ("link".into(), Value::Binary(link)),
            ])).unwrap();
            let binding = [3; 32];
            let payload = vault.seal(group, binding, &clear).await.unwrap();
            write.ops.push(Op::PlaceCustodyRow {
                branch: "copied-point".into(), table: table(),
                row: Row {
                    id: EntityId::Integer(3), valid: Some(linked_valid.into()), cells: StructFields::new(),
                    custody_group: Some(group), protected_columns: vec!["carrier".into(), "link".into()],
                    custody_payload: Some(CustodyPayload { binding, envelope: payload }),
                },
                placement: CustodyPlacement {
                    placement_id: [3; 16], reservation: None, carrier_column: "carrier".into(), link_column: Some("link".into()),
                    commitments: Some(CustodyPlacementCommitments { carrier_sha256, link_sha256: Some(link_sha256) }),
                    derived: Some(DerivedCustodyReservation {
                        original_placement_id: group, link: [4; 16], review_sha256: [5; 32], carrier_sha256, link_sha256,
                    }),
                },
            });
        }
        write.ops.push(Op::Put {
            branch: MAIN_BRANCH.into(), table: registry.clone(), if_absent: true,
            rows: vec![Row {
                id: EntityId::String(format!("{:032x}:member", u128::from_be_bytes(group))),
                valid: None, cells: StructFields::from([("body".into(), Cell::Value(Value::Binary(br#"{"member":true}"#.to_vec())))]),
                custody_group: None, protected_columns: Vec::new(), custody_payload: None,
            }],
        });
        let receipt = append_custody_fixture(&mut source, &write).await;
        assert_eq!(receipt.outcome, Outcome::Then);
        placements.push((group, receipt, envelope));
    }
    let (group, original, envelope) = &placements[0];
    let (other_group, selected, _) = &placements[1];
    let other_inventory = source.fresh_index().await.unwrap().custody_inventory(*other_group).unwrap().sha256;
    let target_id = Uuid::from_u128(7);
    let target = ManagedCheckpointTarget { incarnation: *target_id.as_bytes(), request: [8; 32] };
    let pin = Uuid::from_u128(3);
    assert_eq!(source.pin_checkpoint_at(pin, selected.basis, None).await.unwrap_err().code, "rtdb/export-custody");
    assert_eq!(source.pin_managed_checkpoint(pin, original.basis, target).await.unwrap_err().code, "rtdb/native-checkpoint-cut");
    let identity = source.pin_managed_checkpoint(pin, selected.basis, target).await.unwrap();
    let reservation = ManagedCheckpointReservation { source: identity, target, reserved_at: Basis::new([6; 16], 4) };
    assert_eq!(source.release_managed_checkpoint(reservation).await.unwrap_err().code, "rtdb/native-checkpoint-terminal");
    let claim = source.claim_native_checkpoint_copy(reservation).await.unwrap();
    assert_eq!(source.claim_native_checkpoint_copy(reservation).await.unwrap_err().code, "rtdb/native-checkpoint-copy-claimed");
    assert_ne!(source.fresh_index().await.unwrap().custody_inventory(*other_group).unwrap().sha256, other_inventory);
    let mut revoked_while_copying = source.fresh_index().await.unwrap().clone();
    let head = revoked_while_copying.head();
    revoked_while_copying.advance(rtdb_index::branches::BranchCut {
        basis: Basis::new(head.basis.incarnation(), head.basis.position() + 1),
        system_time: head.system_time.next().unwrap(),
    }).unwrap();
    revoked_while_copying.apply(BranchEffect::RevokeCustodyGroup { group: *other_group }).unwrap();
    assert!(!revoked_while_copying.custody_releases_drained(*other_group));

    let export = source.open_managed_checkpoint(reservation).await.unwrap();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_2_IDENTITY))));
    let mut target = cluster.node_for(target_id, 2, faults.clone());
    target.create().await.unwrap();
    target.tick(&live(2)).await.unwrap();
    assert_eq!(target.restore_managed_checkpoint(&export, reservation).await.unwrap_err().code, "rtdb/restore-custody");
    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(target.restore_native_checkpoint(&export, &claim).await.unwrap_err().category, AnomalyCategory::Interrupted);
    drop(export);

    let mut follower = cluster.node_for(target_id, 3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    let installation = follower.native_checkpoint_installation(reservation).await.unwrap();
    let installed = installation.basis();
    assert_eq!(installation.custody(), &claim);
    let (_, view, destination_generation) = follower.require_managed_checkpoint_restore(reservation).await.unwrap();
    assert_eq!(view.require_local_custody().unwrap_err().code, "rtdb/inherited-custody");
    assert!(view.custody_inventory(*group).is_none());
    let scope = NativeDependentCustodyScope {
        reservation, destination: installed, source_enrolled_at: claim.enrolled_at, group: *group,
        checkpoint_group_sha256: claim.groups[0].1,
    };
    let metadata = view.native_dependent_checkpoint_metadata(scope, &registry, "body", 1024).unwrap();
    assert_eq!(metadata.scope, scope);
    assert_eq!(metadata.members.len(), 2);
    assert_eq!(metadata.members[0].source_basis, original.basis);
    assert_eq!(metadata.members[0].enrolled, original.basis);
    assert_eq!(metadata.members[0].target, EntityId::Integer(1));
    assert_eq!(metadata.rows.len(), 1);
    assert_eq!(metadata.rows[0].body.as_slice(), br#"{"member":true}"#);
    assert_eq!(metadata.rows[0].written, Basis::new(reservation.target.incarnation, original.basis.position()));
    assert!(view.native_dependent_checkpoint_metadata(scope, &registry, "body", 1).is_err());
    let mut wrong = scope;
    wrong.checkpoint_group_sha256 = [0; 32];
    assert!(view.native_dependent_checkpoint_metadata(wrong, &registry, "body", 1024).is_err());
    let (inherited, occurrence) = view.native_inherited_carrier(MAIN_BRANCH, &table(), &EntityId::Integer(1), envelope).unwrap();
    assert_eq!(inherited, *group);
    assert_eq!(view.native_inherited_carrier(MAIN_BRANCH, &table(), &EntityId::Integer(2), envelope).unwrap_err().code, "rtdb/native-checkpoint-binding");
    assert_eq!(source.fresh_index().await.unwrap().check_native_export_read(&claim, installed, inherited, occurrence).unwrap_err().code, "rtdb/native-checkpoint-binding");

    let read = NativeDependentRead {
        scope,
        destination_generation,
        branch: MAIN_BRANCH.into(),
        branch_created: view.lineage_at(MAIN_BRANCH, installed).unwrap().created,
        table: table(),
        id: EntityId::Integer(1),
        valid_at: original.system_time,
        placement: *group,
        occurrence,
        application_key: [14; 32],
    };
    let (copy, binding) = view.native_dependent_destination(&read, original.system_time).unwrap();
    assert_eq!(copy, &claim);
    let derived = NativeDependentRead {
        placement: [3; 16], occurrence: metadata.members[1].native.occurrence.unwrap(),
        branch: "copied-point".into(), branch_created: Basis::new(installed.incarnation(), forked.basis.position()),
        id: EntityId::Integer(3), ..read.clone()
    };
    let (_, derived_binding) = view.native_dependent_destination(&derived, original.system_time).unwrap();
    let point = NativeDependentPoint {
        scope, branch: derived.branch.clone(), table: derived.table.clone(), id: derived.id.clone(),
        valid_at: derived.valid_at, placement: derived.placement,
    };
    let (created, valid, member) = view.native_dependent_point_selector(&point, original.system_time).unwrap();
    assert_eq!((created, valid), (derived.branch_created, linked_valid));
    assert_eq!(member, metadata.members[1]);
    let outside = NativeDependentPoint { valid_at: linked_valid.upper(), ..point.clone() };
    assert!(view.native_dependent_point_selector(&outside, original.system_time).is_err());
    let other_id = NativeDependentPoint { id: EntityId::String("3".into()), ..point.clone() };
    assert!(view.native_dependent_point_selector(&other_id, original.system_time).is_err());
    let other_placement = NativeDependentPoint { placement: *group, ..point.clone() };
    assert!(view.native_dependent_point_selector(&other_placement, original.system_time).is_err());
    let mut shadowed = view.clone();
    let head = shadowed.head();
    let cut = BranchCut { basis: Basis::new(head.basis.incarnation(), head.basis.position() + 1), system_time: head.system_time.next().unwrap() };
    shadowed.advance(cut).unwrap();
    shadowed.apply(BranchEffect::Write {
        branch: point.branch.clone(), table: point.table.clone(),
        event: BranchEvent { id: point.id.clone(), valid: linked_valid, cut, image: None, written: WrittenVersion::Branch },
    }).unwrap();
    assert!(shadowed.native_dependent_point_selector(&point, cut.system_time).is_err());
    let mut substituted = read.clone();
    substituted.placement = *other_group;
    assert!(view.check_native_dependent_destination(&substituted, original.system_time).is_err());
    substituted = read.clone();
    substituted.branch_created = installed;
    assert!(view.check_native_dependent_destination(&substituted, original.system_time).is_err());
    let writer = CustodyWriterFence {
        table: table(), id: read.id.clone(), valid_at: read.valid_at, written: original.basis,
    };

    source.record_native_checkpoint_drain(installation).await.unwrap();
    assert!(source.fresh_index().await.unwrap().require_native_dependent_publication(reservation, installed).is_err());
    assert!(source.native_dependent_original(&claim, &read, &writer).await.is_err());
    let witness = source.native_dependent_source_generation(read.scope).await.unwrap();
    source.release_managed_checkpoint(reservation).await.unwrap();
    let mut enrollments = Vec::new();
    for &(group, checkpoint_group_sha256) in &claim.groups {
        let scope = NativeDependentCustodyScope {
            reservation, destination: installed, source_enrolled_at: claim.enrolled_at, group, checkpoint_group_sha256,
        };
        let roster = source.fresh_index().await.unwrap().native_dependent_custody_roster(scope).unwrap();
        assert_eq!(roster.len(), if group == *other_group { 1 } else { 2 });
        let mut enrollment = NativeDependentCustodyEnrollment {
            scope, owner: [11; 32], application_scope: [12; 32],
            receipt: DependentCustodyReceipt { key: checkpoint_group_sha256, evidence_sha256: [13; 32] },
            members: Vec::new(),
        };
        assert!(source.record_native_dependent_custody(NativeDependentCustodyOrder::Enroll(enrollment.clone())).await.is_err());
        enrollment.members = roster.into_iter().map(|native| {
            let mut carriers = vec![native.carrier_sha256];
            carriers.extend(native.link_sha256);
            carriers.sort_unstable();
            NativeDependentCustodyMember {
                native,
                application_keys: vec![DependentApplicationKey {
                    key: [14; 32], custody: DependentKeyCustody::OriginalReference, carriers,
                }],
            }
        }).collect();
        let generation = source.native_dependent_source_generation(scope).await.unwrap();
        let mut stale_generation = generation;
        stale_generation.writer_epoch += 1;
        let order = NativeDependentCustodyOrder::Enroll(enrollment.clone());
        assert!(source.record_native_dependent_in_generation(order.clone(), Some(stale_generation)).await.is_err());
        source.record_native_dependent_in_generation(order, Some(generation)).await.unwrap();
        enrollments.push(enrollment);
    }
    source.fresh_index().await.unwrap().require_native_dependent_publication(reservation, installed).unwrap();
    assert_eq!(source.pin_managed_checkpoint(pin, selected.basis, reservation.target).await.unwrap_err().code, "rtdb/native-checkpoint-pin-used");
    source.checkpoint(Vec::new()).await.unwrap();
    let mut original_follower = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    let original_view = original_follower.fresh_index().await.unwrap();
    original_view.check_native_export_read(&claim, installed, inherited, occurrence).unwrap();
    let (_, retained) = original_view.custody_read_occurrence(selected.basis, inherited, occurrence).unwrap();
    assert_eq!(retained.written, original.basis);
    assert_eq!(retained.receipt_key, original.key);
    let checked = source.native_dependent_original(&claim, &read, &writer).await.unwrap();
    assert_eq!(checked.receipt.key, original.key);
    assert_eq!(checked.source_generation, witness);
    let evidence = source.native_dependent_carrier(&claim, &read, &writer, binding).await.unwrap();
    assert_eq!(evidence.payload.envelope, *envelope);
    let [(contributor, receipt)] = evidence.contributors.as_slice() else { panic!("one original contributor"); };
    assert_eq!(contributor.placement_id, *group);
    assert_eq!(contributor.commitment(*group), occurrence);
    assert_eq!(receipt.basis, original.basis);
    assert!(source.native_dependent_carrier(&claim, &read, &writer, [0; 32]).await.is_err());
    let linked = source.native_dependent_carrier(&claim, &derived, &writer, derived_binding).await.unwrap();
    let mut expected = vec![read.occurrence, derived.occurrence];
    expected.sort_unstable();
    assert_eq!(linked.contributors.iter().map(|(member, _)| member.commitment(*group)).collect::<Vec<_>>(), expected);
    assert!(linked.contributors.iter().all(|(_, receipt)| receipt.basis == original.basis));
    let mut wrong_reader = read.clone();
    wrong_reader.application_key = [20; 32];
    assert!(source.native_dependent_original(&claim, &wrong_reader, &writer).await.is_err());
    assert!(original_follower.native_dependent_original(&claim, &read, &writer).await.is_err());
    assert_eq!(source.tick(&live(3)).await.unwrap(), Role::Follower);
    assert_eq!(original_follower.tick(&live(3)).await.unwrap(), Role::Writer(Epoch(2)));
    assert!(source.native_dependent_original(&claim, &read, &writer).await.is_err());
    let mut source = original_follower;
    let successor = source.native_dependent_original(&claim, &read, &writer).await.unwrap();
    assert_eq!(successor.receipt.basis, checked.receipt.basis);
    assert_ne!(successor.source_generation, checked.source_generation);

    let stale = request(3, Op::RevokeCustodyGroup { group: *other_group, inventory_sha256: other_inventory });
    let stale = append_custody_fixture(&mut source, &stale).await;
    assert!(matches!(stale.outcome, Outcome::Refused { error } if error.code == "rtdb/custody-inventory-changed"));
    let inventory = source.fresh_index().await.unwrap().custody_inventory(*other_group).unwrap().sha256;
    let revoke = request(4, Op::RevokeCustodyGroup { group: *other_group, inventory_sha256: inventory });
    let revoked = append_custody_fixture(&mut source, &revoke).await;
    assert_eq!(revoked.outcome, Outcome::Then);
    assert_eq!(source.fresh_index().await.unwrap().check_native_export_read(&claim, installed, inherited, occurrence).unwrap_err().code, "rtdb/erased-under-view");
    assert!(source.native_dependent_original(&claim, &read, &writer).await.is_err());
    assert!(source.native_dependent_carrier(&claim, &read, &writer, binding).await.is_err());
    assert!(!source.fresh_index().await.unwrap().custody_releases_drained(*other_group));

    let enrollment = enrollments.iter().find(|enrollment| enrollment.scope.group == *other_group).unwrap();
    let mut disposition = NativeDependentCustodyDisposition {
        scope: enrollment.scope,
        fence: NativeCustodyFence { revoke_key: revoked.key, revoked_at: revoked.basis, inventory_sha256: inventory },
        enrollment: enrollment.receipt,
        receipt: DependentCustodyReceipt { key: [15; 32], evidence_sha256: [16; 32] },
        keys: Vec::new(),
    };
    assert!(source.native_dependent_custody_status(disposition.scope, &disposition.fence).await.unwrap().is_none());
    assert!(source.record_native_dependent_custody(NativeDependentCustodyOrder::Dispose(disposition.clone())).await.is_err());
    disposition.keys.push(DependentKeyDisposition {
        key: [14; 32], reader_drain_sha256: [17; 32], part_disposition_sha256: [18; 32],
        terminal: DependentKeyTerminal::Destroyed([19; 32]),
    });
    assert!(source.record_native_dependent_custody(NativeDependentCustodyOrder::Dispose(disposition.clone())).await.is_err());
    disposition.keys[0].terminal = DependentKeyTerminal::ReleasedOriginalReference([19; 32]);
    let mut wrong_fence = disposition.clone();
    wrong_fence.fence.revoke_key = original.key.clone();
    assert!(source.record_native_dependent_custody(NativeDependentCustodyOrder::Dispose(wrong_fence)).await.is_err());
    let order = NativeDependentCustodyOrder::Dispose(disposition);
    let terminal = source.record_native_dependent_custody(order.clone()).await.unwrap();
    assert!(source.fresh_index().await.unwrap().custody_releases_drained(*other_group));
    source.checkpoint(Vec::new()).await.unwrap();
    let NativeDependentCustodyOrder::Dispose(disposition) = &order else { unreachable!() };
    let status = source.native_dependent_custody_status(disposition.scope, &disposition.fence).await.unwrap().unwrap();
    assert_eq!(status.key, terminal.key);
    assert_eq!(status.basis, terminal.basis);
    let recovered = source.record_native_dependent_custody(order).await.unwrap();
    assert_eq!(recovered.key, terminal.key);
    assert_eq!(recovered.basis, terminal.basis);
    assert!(recovered.replayed);
}

async fn append_custody_fixture(database: &mut MultiDatabase, request: &Transact) -> Receipt {
    use rtdb_tx::transact::ROW_CUSTODY;
    let lsn = next(database.state().head).unwrap();
    let position = database.state().coordinates.position(lsn).unwrap();
    let claims = database.tokens.verify_claims(request.claims()).await;
    let Resolution::Append(prepared) = database.state().transactions
        .resolve(request, position, (database.clock)(), &[ROW_CUSTODY], &claims).unwrap()
    else { panic!("expected an ordered custody fixture"); };
    let lease = database.authority().unwrap();
    let record = Record::Tx { payload: prepared.record().encode().unwrap().to_vec(), objects: vec![] };
    let receipt = database.append(lease, record).await.unwrap().unwrap();
    let pipeline = database.new_pipeline().unwrap();
    let writer = database.writer.as_mut().unwrap();
    writer.pipeline = pipeline;
    writer.acknowledged = lsn;
    receipt
}

const BACKUP_PRINCIPAL: &str = "urn:logkeeper:client:portable-backup";

async fn backup_journal() -> (rtdb_stream_journal::testing::Cluster, Arc<rtdb_stream_journal::StreamJournal>) {
    use rtdb_stream_journal::{StreamJournal, testing::{Cluster, Options}};

    let cluster = Cluster::in_memory(Options::new([BACKUP_PRINCIPAL])).await.unwrap();
    let journal = StreamJournal::for_cluster(&cluster, BACKUP_PRINCIPAL).unwrap();
    (cluster, Arc::new(journal))
}

async fn backup_stream(
    cluster: &rtdb_stream_journal::testing::Cluster, journal: &rtdb_stream_journal::StreamJournal, nonce: u128,
) -> rtdb_stream_journal::StreamId {
    use rtdb_stream_journal::{Journal as _, testing};
    journal.create(testing::genesis(cluster, nonce)).await.unwrap()
}

fn backup_database(
    options: MultiOptions,
    journal: &Arc<rtdb_stream_journal::StreamJournal>,
    store: Arc<dyn rtdb_store::ObjectStore>,
    keys: Arc<dyn rtdb_crypt::Kms>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
) -> MultiDatabase {
    MultiDatabase::new(options, journal.clone(), store, keys, clock).unwrap()
        .with_history_journal(journal.clone())
}

fn backup_options(database: Uuid, stream: rtdb_stream_journal::StreamId, node: u8) -> MultiOptions {
    MultiOptions { database, stream, node: ip(node), lease_micros: LEASE, drift_micros: DRIFT }
}

async fn reopen_backup(
    bytes: &[u8], journal: &rtdb_stream_journal::StreamJournal, stream: rtdb_stream_journal::StreamId, keys: Arc<dyn rtdb_crypt::Kms>,
) -> Result<crate::VerifiedBackup> {
    let source = rtdb_lineage::ApplicationStream { stream, anchor: journal.anchor() };
    crate::PortableBackup::verify_history_for(bytes, DATABASE, source, keys).await.map(crate::RecoveryBackup::into_backup)
}

#[tokio::test]
async fn portable_backup_restores_a_fresh_stream_without_source_data() {
    use rtdb_crypt::{FileKms, Kms, tokens::{PORTABLE_PAGE_LIFETIME, PageToken}};
    use rtdb_store::{LocalStore, StoredPageKeys};

    const PAGE_KEYS_UNREADABLE_BY: i64 = 60;
    const STORE_KEY: &[u8] = b"\x00kernel-record\xff";
    const AT_BACKUP: &[u8] = b"\xfforiginal\x00";
    const AT_SUCCESSOR_HEAD: &[u8] = b"\x00successor\xff";

    let source_vault = tempfile::tempdir().unwrap();
    let destination_vault = tempfile::tempdir().unwrap();
    let source_path = source_vault.path().join("keys");
    let destination_path = destination_vault.path().join("keys");
    FileKms::create_directory(&source_path).unwrap();
    FileKms::create_directory(&destination_path).unwrap();
    let source_keys = Arc::new(FileKms::open(&source_path, || 10).unwrap());
    let destination_time = Arc::new(AtomicI64::new(10));
    let vault_clock = Arc::clone(&destination_time);
    let destination_keys = Arc::new(FileKms::open(&destination_path, move || vault_clock.load(Ordering::SeqCst)).unwrap());
    let (mut source_cluster, source_journal) = backup_journal().await;
    let source_stream = backup_stream(&source_cluster, &source_journal, 1).await;
    let request = put(1, 1, "portable row");
    let history = HistoryId::starting_at(DATABASE);
    let (archive, receipt, after, branch_cut, source_lsn) = {
        let mut writer = backup_database(
            backup_options(DATABASE, source_stream, 1), &source_journal, Arc::new(MemoryStore::default()),
            source_keys.clone(), Arc::new(|| Timestamp(10)),
        ).with_portable_pages(history, PORTABLE_PAGE_LIFETIME).unwrap();
        writer = writer.with_sql_checkpoints(MemoryBudget::new(64 << 20));
        writer.create().await.unwrap();
        writer.tick(&live(1)).await.unwrap();
        let receipt = writer.transact(&request).await.unwrap();
        let after = writer.token_authority().seal_page(&PageToken {
            basis: receipt.basis, clock: receipt.system_time, offset: 1, request: [5; 32],
        }).await.unwrap();
        writer.transact(&store_write(5, STORE_KEY, Some(AT_BACKUP))).await.unwrap();
        let checkpoint = writer.checkpoint_retained_suffix(1).await.unwrap().unwrap();
        let image = read_manifest(writer.store.as_ref(), source_keys.as_ref(), checkpoint).await.unwrap();
        assert!(image.contents().sql.is_some());
        let branch_cut = writer.transact(&self::request(2, Op::Fork {
            child: "backup-report".into(), from: (MAIN_BRANCH.into(), receipt.basis), writable: true, expires_at: None,
        })).await.unwrap();
        let source_lsn = writer.stream.head().await.unwrap();
        let archive = writer.portable_backup().await.unwrap().into_bytes();
        writer.transact(&put(3, 1, "after backup")).await.unwrap();
        writer.transact(&store_write(6, STORE_KEY, Some(b"lost source tail"))).await.unwrap();
        (archive, receipt, after, branch_cut, source_lsn)
    };
    source_cluster.shutdown().await.unwrap();
    assert!(reopen_backup(&archive, &source_journal, source_stream, destination_keys.clone()).await.is_err());
    for byte in [8, archive.len() - 1] {
        let mut changed = archive.clone();
        changed[byte] ^= 1;
        assert!(reopen_backup(&changed, &source_journal, source_stream, source_keys.clone()).await.is_err());
    }
    let mut backup = reopen_backup(&archive, &source_journal, source_stream, source_keys.clone()).await.unwrap();
    assert_eq!(backup.source_receipt(&request.key).await.unwrap(), Receipt { replayed: true, ..receipt.clone() });
    assert_eq!(backup.source_basis(), branch_cut.basis);
    assert_eq!(backup.source_lsn(), source_lsn);
    assert_eq!(backup.source_receipt(&[3; 16]).await.unwrap_err().code, "rtdb/unknown-transaction");

    let destination = Uuid::from_u128(999);
    let (destination_cluster, destination_journal) = backup_journal().await;
    let destination_stream = backup_stream(&destination_cluster, &destination_journal, 1).await;
    let store = Arc::new(LocalStore::open(destination_vault.path().join("objects")).unwrap());
    let custody = StoredPageKeys::custody_generation(destination);
    destination_keys.create(custody).await.unwrap();
    let page_keys = backup.transfer_archived_page_keys(
        destination_keys.as_ref(), custody, history.uuid(), Timestamp(10), Timestamp(PAGE_KEYS_UNREADABLE_BY),
    ).await.unwrap().unwrap();
    assert_eq!(page_keys.len(), 1);
    backup.bind_page_custody([9; 32], Some(PAGE_KEYS_UNREADABLE_BY));
    StoredPageKeys::new(store.clone(), destination, history.uuid())
        .install(page_keys, destination_keys.as_ref()).await.unwrap();
    let open = |node| {
        let clock = Arc::clone(&destination_time);
        backup_database(
            backup_options(destination, destination_stream, node), &destination_journal, store.clone(),
            destination_keys.clone(), Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))),
        ).with_portable_pages(history, PORTABLE_PAGE_LIFETIME).unwrap()
    };
    let mut successor = open(2);
    successor.create().await.unwrap();
    successor.tick(&live(2)).await.unwrap();
    let install = successor.install_portable_backup(backup).await.unwrap();
    assert_eq!(install.source_incarnation(), DATABASE);
    assert_eq!(install.signed_source_cut().stream, source_stream);
    assert_eq!(install.signed_installation_anchor().unwrap().stream, destination_stream);
    assert_eq!(install.source_lsn(), source_lsn);
    assert_eq!(install.page_keys_unreadable_by(), Some(PAGE_KEYS_UNREADABLE_BY));
    let rebase = |basis: Basis| Basis::new(*destination.as_bytes(), basis.position());
    assert_eq!(successor.token_authority().open_page(&after).await.unwrap(), PageToken {
        basis: rebase(receipt.basis), clock: receipt.system_time, offset: 1, request: [5; 32],
    });
    assert_eq!(install.destination_basis(), rebase(branch_cut.basis));
    let restored = Receipt { replayed: true, basis: rebase(receipt.basis), ..receipt };
    assert_eq!(successor.transact(&request).await.unwrap(), restored);
    assert_eq!(text_at(&mut successor, "backup-report", 1).await, Some(Value::Utf8("portable row".into())));
    let mut retry = reopen_backup(&archive, &source_journal, source_stream, source_keys.clone()).await.unwrap();
    retry.bind_page_custody([9; 32], Some(PAGE_KEYS_UNREADABLE_BY));
    assert_eq!(successor.install_portable_backup(retry).await.unwrap(), install);
    let new = successor.transact(&put(4, 2, "new history")).await.unwrap();
    assert!(new.basis > install.destination_basis());
    let advanced = successor.transact(&store_write(7, STORE_KEY, Some(AT_SUCCESSOR_HEAD))).await.unwrap();
    destination_time.store(advanced.system_time.0, Ordering::SeqCst);
    let checkpoint = successor.checkpoint(Vec::new()).await.unwrap();
    destination_time.store(PAGE_KEYS_UNREADABLE_BY + DRIFT - 1, Ordering::SeqCst);
    assert!(successor.expired_page_key_custody().await.unwrap().is_none());
    assert!(!destination_keys.generation_destroyed(custody).await.unwrap());
    destination_time.store(PAGE_KEYS_UNREADABLE_BY + DRIFT, Ordering::SeqCst);
    successor.expired_page_key_custody().await.unwrap().unwrap().reclaim().await.unwrap();
    successor.expired_page_key_custody().await.unwrap().unwrap().reclaim().await.unwrap();
    assert!(destination_keys.generation_destroyed(custody).await.unwrap());
    assert_eq!(successor.token_authority().open_page(&after).await.unwrap_err().code, "rtdb/cursor-expired");
    drop(successor);
    drop(source_keys);
    drop(source_vault);
    let mut reopened = open(3);
    assert_eq!(reopened.installed_backup().await.unwrap(), Some(install));
    assert_eq!(reopened.tx_status(&request.key).await.unwrap(), restored);
    assert_eq!(text_at(&mut reopened, MAIN_BRANCH, 2).await, Some(Value::Utf8("new history".into())));

    let index = reopened.fresh_index().await.unwrap();
    assert_eq!(index.exact(branch_cut.basis).unwrap_err().code, "rtdb/foreign-basis");
    let selected = index.view(MAIN_BRANCH, At::Exactly(install.destination_basis()), Layer::Merged, advanced.system_time).unwrap();
    assert_eq!(index.exact(install.destination_basis()).unwrap().system_time, install.source_system_time());
    assert_eq!(selected.store_value(STORE_KEY).unwrap(), Some(AT_BACKUP));
    let current = index.view(MAIN_BRANCH, At::Latest, Layer::Merged, advanced.system_time).unwrap();
    assert_eq!(current.store_value(STORE_KEY).unwrap(), Some(AT_SUCCESSOR_HEAD));

    let key = ObjectKey::new(checkpoint.to_string()).unwrap();
    let ciphertext = store.get_fresh(&key).await.unwrap();
    store.delete(&key).await.unwrap();
    assert!(reopened.installed_backup().await.is_err());
    store.put(&key, Bytes::from(vec![0; ciphertext.len()])).await.unwrap();
    assert_eq!(reopened.installed_backup().await.unwrap_err().code, "rtdb.store/object-digest");
    store.delete(&key).await.unwrap();
    store.put(&key, ciphertext).await.unwrap();
    assert_eq!(reopened.installed_backup().await.unwrap(), Some(install));
}

#[tokio::test]
async fn a_restore_holds_its_checkpoint_until_the_hold_is_released_and_a_newer_base_replaces_it() {
    use rtdb_crypt::FileKms;
    use sha2::{Digest, Sha256};

    let vaults = tempfile::tempdir().unwrap();
    let vault = |name: &str| {
        let path = vaults.path().join(name);
        FileKms::create_directory(&path).unwrap();
        Arc::new(FileKms::open(&path, || 10).unwrap())
    };
    let (source_keys, destination_keys) = (vault("source"), vault("destination"));
    let (cluster, source_journal) = backup_journal().await;
    let source_stream = backup_stream(&cluster, &source_journal, 1).await;
    let archive = {
        let mut writer = backup_database(
            backup_options(DATABASE, source_stream, 1), &source_journal, Arc::new(MemoryStore::default()),
            source_keys.clone(), Arc::new(|| Timestamp(10)),
        );
        writer.create().await.unwrap();
        writer.tick(&live(1)).await.unwrap();
        writer.transact(&put(1, 1, "held row")).await.unwrap();
        writer.portable_backup().await.unwrap().into_bytes()
    };
    let verify = || reopen_backup(&archive, &source_journal, source_stream, source_keys.clone());
    let operation = Uuid::from_u128(77);
    let store = Arc::new(MemoryStore::default());
    let open = |destination, stream, node| backup_database(
        backup_options(destination, stream, node), &source_journal, store.clone(), destination_keys.clone(),
        Arc::new(|| Timestamp(10)),
    );
    let hold_id = *operation.as_bytes();

    let held = Uuid::from_u128(1001);
    let held_stream = backup_stream(&cluster, &source_journal, 2).await;
    let mut successor = open(held, held_stream, 2);
    successor.create().await.unwrap();
    successor.tick(&live(2)).await.unwrap();
    successor.install_portable_backup_holding_journal(verify().await.unwrap(), operation).await.unwrap();
    let hold = successor.installed_hold().await.unwrap().unwrap();
    assert_eq!(hold.id, operation);
    assert_eq!(successor.state().head, hold.checkpoint.at);
    assert_eq!(successor.state().floor, hold.checkpoint.at);
    assert_eq!(successor.journal_holds(), vec![hold_id]);
    let page = successor.stream.read(hold.checkpoint.at).await.unwrap();
    let digest: [u8; 32] = Sha256::digest(&page.records[0].1).into();
    assert_eq!(hold.checkpoint.record_sha256, digest);
    assert!(hold.checkpoint.through < hold.checkpoint.at);

    // A retry installs nothing more, and a hold kept by a reader that only reads is the same hold.
    let head = successor.stream.head().await.unwrap();
    successor.install_portable_backup_holding_journal(verify().await.unwrap(), operation).await.unwrap();
    assert!(successor.install_portable_backup_holding_journal(verify().await.unwrap(), Uuid::from_u128(78)).await.is_err());
    assert_eq!(successor.stream.head().await.unwrap(), head);
    let mut reader = open(held, held_stream, 3);
    assert_eq!(reader.installed_hold().await.unwrap(), Some(hold));
    assert_eq!(successor.stream.head().await.unwrap(), head, "reading a hold writes nothing");

    // The hold keeps the restored checkpoint: no trim reaches it until the serving writer releases it.
    assert_eq!(successor.checkpoint(Vec::new()).await.unwrap_err().code, "rtdb/journal-held");
    assert!(!successor.hold_released(&hold).await.unwrap());
    assert!(successor.release_journal_hold(hold_id).await.unwrap());
    assert!(!successor.release_journal_hold(hold_id).await.unwrap(), "a second release finds nothing");
    assert!(successor.journal_holds().is_empty());
    assert!(!successor.hold_released(&hold).await.unwrap(), "released, but the restored checkpoint is still the base");
    successor.checkpoint(Vec::new()).await.unwrap();
    assert!(successor.hold_released(&hold).await.unwrap());
    assert!(hold.released(successor.state().floor));
    assert_eq!(successor.installed_hold().await.unwrap(), None);
    assert!(reader.hold_released(&hold).await.unwrap());

    for (nonce, before_trim) in [(3, true), (4, false)] {
        let destination = Uuid::from_u128(1000 + nonce);
        let stream = backup_stream(&cluster, &source_journal, nonce).await;
        let clock = Arc::new(AtomicI64::new(10));
        let time = {
            let clock = clock.clone();
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        };
        let gate = Arc::new(GateJournal::new(source_journal.clone()));
        let mut installer = backup_database(backup_options(destination, stream, 2), &source_journal,
            store.clone(), destination_keys.clone(), time.clone());
        installer.stream.set_test_journal(gate.clone());
        installer.create().await.unwrap();
        assert_eq!(installer.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(1)));
        let backup = verify().await.unwrap();
        if before_trim {
            gate.block_after_append.store(true, Ordering::SeqCst);
            tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    result = installer.install_portable_backup_holding_journal(backup, operation) => {
                        panic!("expected an interrupted restore, got {result:?}");
                    }
                    () = gate.entered.notified() => {}
                }
            }).await.unwrap();
        } else {
            installer.install_portable_backup_holding_journal(backup, operation).await.unwrap();
        }
        drop(installer);
        let retained = source_journal.retained_prefix(stream).await.unwrap();
        let checkpoint = retained.head;
        assert_eq!(retained.floor, if before_trim { Lsn(1) } else { checkpoint });

        clock.store(10 + LEASE + 2 * DRIFT + 1, Ordering::SeqCst);
        let mut replacement = backup_database(backup_options(destination, stream, 3), &source_journal,
            store.clone(), destination_keys.clone(), time.clone());
        assert_eq!(replacement.installed_hold().await.unwrap().unwrap().checkpoint.at, checkpoint);
        let restored = replacement.install_portable_backup_holding_journal(verify().await.unwrap(), operation).await.unwrap();
        let finished = replacement.installed_hold().await.unwrap().unwrap();
        assert_eq!(restored.signed_installation_anchor().unwrap().position, checkpoint);
        assert_eq!(finished.checkpoint.at, checkpoint);
        assert_eq!(finished.id, operation);
        assert_eq!(replacement.retained_floor(), Some(checkpoint));
        assert_eq!(replacement.journal_holds(), vec![hold_id]);

        assert_eq!(replacement.install_portable_backup_holding_journal(verify().await.unwrap(), operation).await.unwrap(), restored);
        assert!(replacement.install_portable_backup_holding_journal(verify().await.unwrap(), Uuid::from_u128(78)).await.is_err());
        assert_eq!(source_journal.head(stream).await.unwrap(), checkpoint);
        drop(replacement);

        clock.fetch_add(LEASE + 2 * DRIFT + 1, Ordering::SeqCst);
        let mut staging_retry = backup_database(backup_options(destination, stream, 4), &source_journal,
            store.clone(), destination_keys.clone(), time).with_staged_prepared_restore();
        assert_eq!(staging_retry.tick(&live(4)).await.unwrap(), Role::Follower);
        assert_eq!(source_journal.head(stream).await.unwrap(), checkpoint);
    }
}

#[tokio::test]
async fn portable_backup_refuses_pins_and_revoked_keys() {
    use rtdb_crypt::FileKms;

    let vault = tempfile::tempdir().unwrap();
    let path = vault.path().join("keys");
    FileKms::create_directory(&path).unwrap();
    let keys = Arc::new(FileKms::open(&path, || 10).unwrap());
    let (cluster, source_journal) = backup_journal().await;
    let source_stream = backup_stream(&cluster, &source_journal, 1).await;
    let mut writer = backup_database(
        backup_options(DATABASE, source_stream, 1), &source_journal, Arc::new(MemoryStore::default()),
        keys.clone(), Arc::new(|| Timestamp(10)),
    );
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let archive = writer.portable_backup().await.unwrap().into_bytes();
    let file = writer.write_file(b"external checkpoint dependency").await.unwrap();
    let manifest = writer.checkpoint(vec![file]).await.unwrap();
    writer.pin_checkpoint(manifest, None).await.unwrap();
    assert_eq!(writer.portable_backup().await.err().unwrap().code, "rtdb/backup-dependencies");
    let verified = reopen_backup(&archive, &source_journal, source_stream, keys.clone()).await.unwrap();
    let destination = Uuid::from_u128(999);
    let store = Arc::new(MemoryStore::default());
    let target_stream = backup_stream(&cluster, &source_journal, 2).await;
    let mut successor = backup_database(
        backup_options(destination, target_stream, 2), &source_journal, store.clone(), keys.clone(),
        Arc::new(|| Timestamp(10)),
    );
    successor.create().await.unwrap();
    successor.tick(&live(2)).await.unwrap();
    let objects_before_restore = store.list(None).await.unwrap();
    let head_before_restore = successor.stream.head().await.unwrap();

    let generation = Generation { database: DATABASE, number: 1 };
    keys.retire(generation, 10).await.unwrap();
    assert_eq!(reopen_backup(&archive, &source_journal, source_stream, keys).await.err().unwrap().code, "rtdb/erased-under-view");
    assert_eq!(successor.install_portable_backup(verified).await.unwrap_err().code, "rtdb/erased-under-view");
    assert_eq!(successor.stream.head().await.unwrap(), head_before_restore);
    assert_eq!(store.list(None).await.unwrap(), objects_before_restore);
    assert_eq!(successor.installed_backup().await.unwrap(), None);
}

#[tokio::test]
async fn portable_backup_relocates_verified_files_without_source_storage() {
    use rtdb_crypt::FileKms;

    let vaults = tempfile::tempdir().unwrap();
    let open_vault = |name| {
        let path = vaults.path().join(name);
        FileKms::create_directory(&path).unwrap();
        Arc::new(FileKms::open(&path, || 10).unwrap())
    };
    let source_keys = open_vault("source");
    let target_keys = open_vault("target");
    let (mut source_cluster, source_journal) = backup_journal().await;
    let source_stream = backup_stream(&source_cluster, &source_journal, 1).await;
    let (archive, first, second, receipt) = {
        let store = Arc::new(MemoryStore::default());
        let mut source = backup_database(
            backup_options(DATABASE, source_stream, 1), &source_journal, store.clone(),
            source_keys.clone(), Arc::new(|| Timestamp(10)),
        );
        source.create().await.unwrap();
        source.tick(&live(1)).await.unwrap();
        let receipt = source.transact(&put(1, 1, "retained receipt")).await.unwrap();
        let first = source.write_file(b"first external body").await.unwrap();
        let second = source.write_file(b"second external body").await.unwrap();
        source.checkpoint(vec![second, first]).await.unwrap();
        let archive = source.portable_backup().await.unwrap().into_bytes();

        let key = ObjectKey::new(first.to_string()).unwrap();
        store.delete(&key).await.unwrap();
        assert!(source.portable_backup().await.is_err());
        store.put(&key, Bytes::from_static(b"substitute ciphertext")).await.unwrap();
        assert_eq!(source.portable_backup().await.err().unwrap().code, "rtdb.store/object-digest");
        (archive, first, second, receipt)
    };
    source_cluster.shutdown().await.unwrap();
    let mut changed = archive.clone();
    *changed.last_mut().unwrap() ^= 1;
    assert!(reopen_backup(&changed, &source_journal, source_stream, source_keys.clone()).await.is_err());
    let verified = reopen_backup(&archive, &source_journal, source_stream, source_keys.clone()).await.unwrap();
    assert_eq!(verified.source_receipt(&receipt.key).await.unwrap(), Receipt { replayed: true, ..receipt });

    let target_id = Uuid::from_u128(2);
    let (target_cluster, target_journal) = backup_journal().await;
    let target_stream = backup_stream(&target_cluster, &target_journal, 1).await;
    let target_store = Arc::new(MemoryStore::default());
    let open = |node| backup_database(
        backup_options(target_id, target_stream, node), &target_journal, target_store.clone(), target_keys.clone(),
        Arc::new(|| Timestamp(10)),
    );
    let mut target = open(2);
    target.create().await.unwrap();
    target.tick(&live(2)).await.unwrap();
    let installed = target.install_portable_backup(verified).await.unwrap();
    let files = target.installed_backup_file_relocations().await.unwrap();
    assert_eq!(files.len(), 2);
    for (relocation, (source, bytes)) in files.iter().zip([(first, b"first external body".as_slice()), (second, b"second external body".as_slice())]) {
        assert_eq!(relocation.source_file, source);
        assert_eq!(relocation.destination_file.database, target_id);
        let relocated = read_file(target_store.as_ref(), target_keys.as_ref(), relocation.destination_file).await.unwrap();
        assert_eq!(relocated.bytes.as_slice(), bytes);
    }

    target.checkpoint(Vec::new()).await.unwrap();
    target.checkpoint_retained_suffix(1).await.unwrap().unwrap();
    let before_retry = target_store.list(None).await.unwrap();
    let retry = reopen_backup(&archive, &source_journal, source_stream, source_keys.clone()).await.unwrap();
    assert_eq!(target.install_portable_backup(retry).await.unwrap(), installed);
    assert_eq!(target_store.list(None).await.unwrap(), before_retry);
    drop(target);
    drop(source_keys);
    std::fs::remove_dir_all(vaults.path().join("source")).unwrap();

    let mut reopened = open(3);
    assert_eq!(reopened.installed_backup().await.unwrap(), Some(installed));
    assert_eq!(reopened.installed_backup_file_relocations().await.unwrap(), files);
    let missing = ObjectKey::new(files[0].destination_file.to_string()).unwrap();
    target_store.delete(&missing).await.unwrap();
    assert!(reopened.installed_backup().await.is_err());
}

#[tokio::test]
async fn exact_export_pins_the_selected_branch_ancestry_after_trim() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let original = writer.transact(&put(1, 1, "parent row")).await.unwrap();
    let selected = writer.transact(&request(2, Op::Fork {
        child: "report".into(), from: (MAIN_BRANCH.into(), original.basis), writable: true, expires_at: None,
    })).await.unwrap();
    let future = writer.transact(&put(3, 1, "later row")).await.unwrap();
    writer.transact(&request(4, Op::DropBranch { branch: "report".into() })).await.unwrap();
    writer.checkpoint(Vec::new()).await.unwrap();

    let id = Uuid::from_u128(7);
    let pin = writer.pin_checkpoint_at(id, selected.basis, None).await.unwrap();
    assert_eq!(writer.pin_checkpoint_at(id, selected.basis, None).await.unwrap(), pin);
    assert_eq!(writer.pin_checkpoint_at(id, future.basis, None).await.unwrap_err().code, "rtdb/pin-id");
    writer.checkpoint(Vec::new()).await.unwrap();

    let ticket = writer.export_ticket(id, selected.basis, None).await.unwrap();
    assert_eq!(writer.export_ticket(id, selected.basis, None).await.unwrap(), ticket);
    let mut changed = ticket.clone();
    *changed.last_mut().unwrap() ^= 1;
    assert_eq!(writer.open_export_ticket(&changed).await.err().unwrap().code, "rtdb/invalid-export");
    let export = writer.open_export_ticket(&ticket).await.unwrap();
    let identity = export.checkpoint_identity().unwrap();
    let mut source_follower = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(source_follower.role(), Role::Follower);
    assert_eq!(
        source_follower.open_export_ticket(&ticket).await.unwrap().checkpoint_identity().unwrap(),
        identity,
    );
    assert_eq!(identity.pin, *id.as_bytes());
    assert_eq!(identity.basis, selected.basis);
    assert_eq!(identity.until, None);
    assert_eq!(writer.open_export_ticket(&ticket).await.unwrap().checkpoint_identity().unwrap(), identity);
    let (cut, checkpoint) = export.exact_checkpoint().await.unwrap();
    assert_eq!(cut.basis, selected.basis);
    let view = checkpoint.index().view("report", At::Exactly(cut.basis), Layer::Merged, cut.system_time).unwrap();
    assert_eq!(view.base(), Some(&(MAIN_BRANCH.into(), original.basis)));
    assert_eq!(view.row(&table(), &EntityId::Integer(1), cut.system_time)
        .and_then(|row| row.image_at(cut.system_time)).and_then(|image| image.cells.get("text")),
        Some(&Value::Utf8("parent row".into())));
    assert_eq!(checkpoint.tx_status(&[1; 16]).unwrap().basis, original.basis);
    assert_eq!(checkpoint.tx_status(&[3; 16]).unwrap_err().code, "rtdb/unknown-transaction");
    assert_eq!(checkpoint.index().exact(future.basis).unwrap_err().code, "rtdb/unknown-basis");

    let destination = Uuid::from_u128(7);
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_2_IDENTITY))));
    let mut child = cluster.node_for(destination, 2, faults.clone());
    child.create().await.unwrap();
    child.tick(&live(2)).await.unwrap();
    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(child.restore_export(&export).await.unwrap_err().category, AnomalyCategory::Interrupted);
    child.tick(&live(2)).await.unwrap();
    let restored = child.restore_export(&export).await.unwrap();
    let local = |basis: Basis| Basis::new(*destination.as_bytes(), basis.position());
    assert_eq!(restored.basis, local(selected.basis));
    let source = Some(crate::CheckpointSource { cut, pin: id });
    assert_eq!(child.checkpoint_source().await.unwrap(), source);
    assert_eq!(child.tx_status(&original.key).await.unwrap().basis, local(original.basis));
    let index = child.fresh_index().await.unwrap();
    assert_eq!(index.exact(selected.basis).unwrap_err().code, "rtdb/foreign-basis");
    assert_eq!(index.view("report", At::Latest, Layer::Merged, restored.system_time).unwrap().base(),
        Some(&(MAIN_BRANCH.into(), local(original.basis))));
    assert_eq!(text_at(&mut child, "report", 1).await, Some(Value::Utf8("parent row".into())));
    assert_eq!(child.fresh_history().await.unwrap().after_floor, restored.basis.position());

    let mut timed = put(5, 2, "new deployment");
    timed.window.before = Some(Timestamp(50));
    let written = child.transact(&timed).await.unwrap();
    assert!(written.basis > restored.basis);
    assert_eq!(written.outcome, Outcome::Then);
    writer.release_export_ticket(&ticket).await.unwrap();
    writer.release_export_ticket(&ticket).await.unwrap();
    assert_eq!(writer.open_export_ticket(&ticket).await.err().unwrap().code, "rtdb/unknown-pin");
    assert_eq!(source_follower.open_export_ticket(&ticket).await.err().unwrap().code, "rtdb/unknown-pin");
    let replacement = writer.export_ticket(id, selected.basis, None).await.unwrap();
    assert_ne!(replacement, ticket);
    assert_eq!(writer.open_export_ticket(&ticket).await.err().unwrap().code, "rtdb/invalid-export");
    assert_eq!(writer.release_export_ticket(&ticket).await.unwrap_err().code, "rtdb/invalid-export");
    writer.release_export_ticket(&replacement).await.unwrap();
    child.checkpoint(Vec::new()).await.unwrap();
    let mut follower = cluster.node_for(destination, 3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(follower.tx_status(&timed.key).await.unwrap().basis, written.basis);
    assert_eq!(follower.checkpoint_source().await.unwrap(), source);
    assert_eq!(text_at(&mut follower, "report", 1).await, Some(Value::Utf8("parent row".into())));
}

/// A journal that moves backwards, as no journal does: `head()` falls by
/// `behind` positions, and the record at `rewrite` reads back as other bytes.
struct Regressing {
    inner: Arc<dyn Journal>,
    behind: AtomicU64,
    rewrite: AtomicU64,
}

impl Regressing {
    fn new(inner: Arc<dyn Journal>) -> Arc<Self> {
        Arc::new(Self { inner, behind: AtomicU64::new(0), rewrite: AtomicU64::new(0) })
    }
}

impl Journal for Regressing {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, JournalResult<StreamId>> {
        self.inner.create(genesis)
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.inner.seal(stream, epoch)
    }

    fn append(&self, stream: StreamId, epoch: Epoch, at: Lsn, records: Vec<Bytes>) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.inner.append(stream, epoch, at, records)
    }

    fn read(&self, stream: StreamId, from: Lsn, max: usize, wait: Duration) -> BoxFuture<'_, JournalResult<Page>> {
        Box::pin(async move {
            let mut page = self.inner.read(stream, from, max, wait).await?;
            let rewrite = self.rewrite.load(Ordering::SeqCst);
            for (lsn, bytes) in &mut page.records {
                if lsn.0 == rewrite {
                    let mut other = bytes.to_vec();
                    *other.last_mut().unwrap() ^= 1;
                    *bytes = other.into();
                }
            }
            Ok(page)
        })
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<Lsn>> {
        Box::pin(async move {
            let head = self.inner.head(stream).await?;
            Ok(Lsn(head.0.saturating_sub(self.behind.load(Ordering::SeqCst))))
        })
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, JournalResult<()>> {
        self.inner.trim(stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<()>> {
        self.inner.delete(stream)
    }
}

#[tokio::test]
async fn multi_driver_refuses_a_journal_whose_head_moves_below_the_applied_head() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let regressing = Regressing::new(Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut writer = cluster.node(1, regressing.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "kept")).await.unwrap();

    regressing.behind.store(1, Ordering::SeqCst);
    let refused = writer.tick(&live(1)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb/journal-regressed");
    assert_eq!(writer.role(), Role::Follower);
    // Nothing repairs a rewound journal: the fault stays even when the head returns.
    regressing.behind.store(0, Ordering::SeqCst);
    assert_eq!(writer.tick(&live(1)).await.unwrap_err().code, "rtdb/journal-regressed");
    assert_eq!(writer.transact(&put(2, 2, "after")).await.unwrap_err().code, "rtdb/journal-regressed");
}

#[tokio::test]
async fn multi_driver_refuses_a_journal_rewriting_the_current_writer_head() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let regressing = Regressing::new(Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut writer = cluster.node(1, regressing.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "kept")).await.unwrap();
    let head = writer.state().head;

    regressing.rewrite.store(head.0, Ordering::SeqCst);
    assert_eq!(writer.stream.head().await.unwrap(), head);
    assert_eq!(writer.refresh().await.unwrap_err().code, "rtdb/journal-regressed");
    assert_eq!(writer.role(), Role::Follower);
}

#[tokio::test]
async fn multi_driver_refuses_a_journal_that_holds_another_record_at_an_applied_position() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let regressing = Regressing::new(Arc::new(journal.handle(NODE_2_IDENTITY)));
    let mut follower = cluster.node(2, regressing.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "kept")).await.unwrap();
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 1).await, Some(Value::Utf8("kept".into())));

    let head = writer.stream.head().await.unwrap();
    regressing.rewrite.store(follower.stream.head().await.unwrap().0, Ordering::SeqCst);
    writer.transact(&put(2, 2, "next")).await.unwrap();
    assert!(writer.stream.head().await.unwrap() > head);
    let refused = follower.refresh().await.unwrap_err();
    assert_eq!(refused.code, "rtdb/journal-regressed");
}

#[tokio::test]
async fn multi_driver_takes_over_a_stream_a_keeper_sealed_through_the_lease_rule() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "kept")).await.unwrap();

    // A repairer seals the quiet stream above the writer's epoch: one `Fenced`.
    let sealed = journal.handle(NODE_3_IDENTITY).seal(writer.journal_stream(), Epoch(5)).await.unwrap();
    assert!(sealed > Lsn(0));
    assert_eq!(writer.transact(&put(2, 2, "fenced")).await.unwrap_err().code, "rtdb/writer-fenced");
    assert_eq!(writer.role(), Role::Follower);
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 1).await, Some(Value::Utf8("kept".into())));

    // The successor waits out the sealed epoch's lease, then seals above it.
    let mut role = Role::Follower;
    for step in 1..=6 {
        cluster.at(10 + step * (LEASE + DRIFT + 1));
        role = successor.tick(&live(2)).await.unwrap();
        if matches!(role, Role::Writer(_)) {
            break;
        }
    }
    assert_eq!(role, Role::Writer(Epoch(6)));
    successor.transact(&put(3, 3, "after")).await.unwrap();
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 1).await, Some(Value::Utf8("kept".into())));
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 2).await, None);
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 3).await, Some(Value::Utf8("after".into())));
}

#[tokio::test]
async fn multi_driver_replacement_refuses_a_timed_tx_after_its_reply_is_lost() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let gate = Arc::new(GateJournal::new(faults.clone()));
    let mut writer = cluster.node(1, gate.clone());
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();

    let mut timed = put(1, 1, "pending");
    timed.window.before = Some(Timestamp(90));
    gate.block_seal.store(true, Ordering::SeqCst);
    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(
        writer.transact(&timed).await.unwrap_err().code,
        "rtdb/journal-unavailable"
    );
    assert_eq!(writer.role(), Role::Follower);
    assert_eq!(
        successor.tx_status(&timed.key).await.unwrap_err().code,
        "rtdb/transaction-pending"
    );
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 1).await, None);
    cluster.at(115);
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Follower);
    cluster.at(116);
    assert_eq!(
        successor.tick(&live(2)).await.unwrap(),
        Role::Writer(Epoch(2))
    );
    let receipt = successor.tx_status(&timed.key).await.unwrap();
    assert!(matches!(receipt.outcome, Outcome::Refused { .. }));
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 1).await, None);
}

#[tokio::test]
async fn multi_driver_dueling_dns_views_keep_one_epoch_until_the_winner_lapses() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let first = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut left = cluster.node(1, first.clone());
    let mut right = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    left.create().await.unwrap();
    left.refresh().await.unwrap();
    right.refresh().await.unwrap();
    first.inject(Call::Seal, Fault::Unavailable);
    assert_eq!(
        left.promote().await.unwrap_err().code,
        "rtdb/journal-unavailable"
    );
    right.promote().await.unwrap();
    left.promote().await.unwrap();
    assert_eq!(left.role(), Role::Follower);
    assert_eq!(right.role(), Role::Writer(Epoch(1)));
    for now in [30, 60, 100, 140, 180] {
        cluster.at(now);
        assert_eq!(left.tick(&live(1)).await.unwrap(), Role::Follower);
        assert_eq!(right.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(1)));
    }
    cluster.at(276);
    assert_eq!(right.role(), Role::Follower);
    assert_eq!(left.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(right.tick(&live(2)).await.unwrap(), Role::Follower);
}

#[tokio::test]
async fn multi_driver_hands_off_a_settled_writer_after_a_lost_release_reply() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut first = cluster.node(1, faults.clone());
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    first.create().await.unwrap();
    first.tick(&live(1)).await.unwrap();
    let prior = first.transact(&put(1, 1, "released writer")).await.unwrap();
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Follower);

    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(first.tick(&live(2)).await.unwrap_err().category, AnomalyCategory::Interrupted);
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(successor.tx_status(&prior.key).await.unwrap().basis, prior.basis);
    assert_eq!(first.transact(&put(2, 2, "no prior authority")).await.unwrap_err().code, "rtdb/no-writer");
}

#[tokio::test]
async fn multi_driver_shutdown_releases_the_writer_and_closes_the_pipeline() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let writes = WritePipeline::start(Arc::new(Mutex::new(writer)));
    let before_shutdown = writes.transact(put(1, 1, "before shutdown")).await.unwrap();

    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Follower);
    writes.shutdown().await.unwrap();
    assert_eq!(
        writes.tick(crate::Assigned::resolve(&live(1), uuid::Uuid::nil())).await.unwrap_err().code,
        "rtdb/write-pipeline-closed"
    );
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(
        successor.tx_status(&before_shutdown.key).await.unwrap().basis,
        before_shutdown.basis
    );
}

#[tokio::test]
async fn deployment_retirement_closes_admission_after_a_lost_reply() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, faults.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    writer.transact(&put(1, 1, "before retirement")).await.unwrap();
    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(writer.retire_deployment().await.unwrap_err().category, AnomalyCategory::Interrupted);

    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    let terminal = follower.deployment_retirement().await.unwrap().unwrap();
    assert_eq!(terminal.incarnation, DATABASE);
    assert_eq!(terminal.generation, 1);
    assert_eq!(follower.retire_deployment().await.unwrap(), terminal);
    assert_eq!(follower.tick(&live(2)).await.unwrap(), Role::Follower);
    assert_eq!(follower.fresh_view().await.unwrap_err().code, "rtdb/deployment-retired");
    assert_eq!(writer.transact(&put(2, 2, "after retirement")).await.unwrap_err().code, "rtdb/deployment-retired");
}

#[tokio::test]
async fn signed_retirement_requires_the_exact_drained_unheld_cut() {
    use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
    use rtdb_crypt::Generation;

    let cluster = Cluster::new();
    let (mut keepers, stream) = signed_keepers().await;
    let scope = crate::ActivationScope::for_cell(Uuid::new_v4(), "example", Some(Uuid::new_v4())).unwrap();
    let mut writer = cluster.signed_node(&keepers, stream, 1).with_activation_scope(scope).unwrap();
    writer.create().await.unwrap();
    let Role::Writer(epoch) = writer.tick(&live(1)).await.unwrap() else { panic!("the application must acquire its lease") };
    writer.hold_journal([7; 16], Lsn(1), Some(Timestamp(4 * LEASE))).await.unwrap();

    let journal = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap();
    let seal = Epoch(epoch.0 + 1);
    let through = journal.seal(stream, seal).await.unwrap();
    let application = ApplicationStream { stream, anchor: journal.anchor() };
    let cut = SignedApplicationCut::verify(&journal.cut(stream, through).await.unwrap(), application).unwrap();
    let inspector = cluster.signed_node(&keepers, stream, 3).with_activation_scope(scope).unwrap();

    assert_eq!(inspector.inspect_retirement_cut(cut).await.unwrap_err().code, "rtdb/deployment-lease");
    cluster.at(2 * LEASE);
    assert_eq!(inspector.inspect_retirement_cut(cut).await.unwrap_err().code, "rtdb/deployment-held");
    cluster.at(5 * LEASE);
    assert!(inspector.inspect_retirement_cut(SignedApplicationCut { root: [9; 32], ..cut }).await.is_err());

    let readback = inspector.inspect_retirement_cut(cut).await.unwrap();
    assert_eq!(readback.cut(), cut);
    assert_eq!(readback.generation(), Generation { database: DATABASE, number: 1 });
    assert_eq!(journal.head(stream).await.unwrap(), through);
    assert_eq!(inspector.role(), Role::Follower);
    let at = Lsn(through.0 + 1);
    journal.append(stream, seal, at, vec![Bytes::from_static(b"a newer committed cut")]).await.unwrap();
    assert_eq!(inspector.inspect_retirement_cut(cut).await.unwrap_err().code, "rtdb/deployment-retirement-cut");
    keepers.shutdown().await.unwrap();
}

#[tokio::test]
async fn multi_driver_abandoned_seal_allows_one_replacement_after_its_grace_period() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let abandoned = journal.handle(NODE_1_IDENTITY);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    successor.create().await.unwrap();
    let stream = crate::fixture_genesis(DATABASE).stream_id();
    assert_eq!(abandoned.seal(stream, Epoch(1)).await.unwrap(), Lsn(0));
    for now in [10, 30, 60, 110, 115] {
        cluster.at(now);
        assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Follower);
        assert_eq!(abandoned.head(stream).await.unwrap(), Lsn(0));
    }
    cluster.at(116);
    assert_eq!(
        successor.tick(&live(2)).await.unwrap(),
        Role::Writer(Epoch(2))
    );
    let page = abandoned
        .read(stream, Lsn(1), 1, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(page.head, Lsn(1));
    assert!(!page.records[0].1.starts_with(b"RTDBR"));
}

#[tokio::test]
async fn multi_driver_storage_reclaims_only_unreachable_epochs_and_keeps_old_branch_bases() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut first = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut second = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    first.create().await.unwrap();
    first.tick(&live(1)).await.unwrap();
    let original = first.transact(&put(1, 1, "old")).await.unwrap();
    let pinned_file = first.write_file(b"export").await.unwrap();
    let orphan = first.write_file(b"orphan").await.unwrap();
    let saved = first.checkpoint(vec![pinned_file]).await.unwrap();
    let pin = first
        .pin_checkpoint(saved, Some(Timestamp(150)))
        .await
        .unwrap();
    first.transact(&put(2, 1, "new")).await.unwrap();
    first.checkpoint(vec![]).await.unwrap();

    cluster.at(116);
    assert_eq!(second.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(first.collect().await.unwrap_err().code, "rtdb/no-writer");
    second.collect().await.unwrap();
    assert!(
        read_file(cluster.store.as_ref(), cluster.kms.as_ref(), orphan)
            .await
            .is_err()
    );
    assert_eq!(
        second.open_pin(pin.id).await.unwrap().contents().files,
        [pinned_file]
    );
    assert!(second.checkpoint(vec![orphan]).await.is_err());
    second
        .transact(&request(
            3,
            Op::Fork {
                child: "branch".into(),
                from: (MAIN_BRANCH.into(), original.basis),
                writable: false,
                expires_at: None,
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        text_at(&mut second, "branch", 1).await,
        Some(Value::Utf8("old".into()))
    );

    cluster.at(152);
    assert_eq!(
        second.open_pin(pin.id).await.err().unwrap().code,
        "rtdb/unknown-pin"
    );
    second.collect().await.unwrap();
    assert!(
        read_file(cluster.store.as_ref(), cluster.kms.as_ref(), pinned_file)
            .await
            .is_ok()
    );
    second.release_pin(pin.id).await.unwrap();
    second.checkpoint(vec![]).await.unwrap();
    second.collect().await.unwrap();
    assert!(
        read_file(cluster.store.as_ref(), cluster.kms.as_ref(), pinned_file)
            .await
            .is_err()
    );
    assert_eq!(
        text_at(&mut second, "branch", 1).await,
        Some(Value::Utf8("old".into()))
    );
}

#[tokio::test]
async fn multi_driver_fences_an_append_delayed_until_after_the_next_seal() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut first = cluster.node(1, faults.clone());
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    first.create().await.unwrap();
    first.tick(&live(1)).await.unwrap();

    let request = put(1, 1, "deposed");
    let claims = first.tokens.verify_claims(request.claims()).await;
    let at = next(first.state().head).unwrap();
    let Resolution::Append(prepared) = first
        .state()
        .transactions
        .resolve(&request, at.0, (first.clock)(), &[], &claims)
        .unwrap()
    else {
        panic!("expected a new write");
    };
    let record = Record::Tx {
        payload: prepared.record().encode().unwrap().to_vec(),
        objects: vec![],
    };
    let authority = first.authority().unwrap();
    faults.inject(Call::Append, Fault::Delay(Duration::from_millis(20)));
    {
        let append = first.append(authority, record);
        tokio::pin!(append);
        tokio::select! {
            biased;
            result = &mut append => panic!("append completed before the fence: {result:?}"),
            _ = tokio::task::yield_now() => (),
        }
        cluster.at(116);
        assert_eq!(
            successor.tick(&live(2)).await.unwrap(),
            Role::Writer(Epoch(2))
        );
        assert_eq!(append.await.unwrap_err().code, "rtdb/writer-fenced");
    }
    assert_eq!(first.role(), Role::Follower);
    assert!(first.writer.is_none());
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 1).await, None);
    assert_eq!(
        successor.transact(&request).await.unwrap().outcome,
        Outcome::Then
    );
}

#[tokio::test]
async fn multi_driver_never_retargets_a_recovery_cut_overtaken_by_trim() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut reader = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "first")).await.unwrap();
    let requested = reader.stream.head().await.unwrap();
    cluster.at(11);
    writer.transact(&put(2, 1, "second")).await.unwrap();
    writer.checkpoint(vec![]).await.unwrap();

    assert_eq!(
        reader.catch_up(requested).await.unwrap_err().code,
        "rtdb/cursor-expired"
    );
    assert_eq!(
        text_at(&mut reader, MAIN_BRANCH, 1).await,
        Some(Value::Utf8("second".into()))
    );
}

#[tokio::test]
async fn failed_journal_read_keeps_the_replayed_prefix() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_2_IDENTITY))));
    let mut reader = cluster.node(2, faults.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "first")).await.unwrap();
    reader.refresh().await.unwrap();
    let replayed = reader.state().head;
    cluster.at(11);
    writer.transact(&put(2, 1, "second")).await.unwrap();
    let end = reader.stream.head().await.unwrap();
    assert!(end > replayed);

    faults.inject(Call::Read, Fault::Unavailable);
    assert_eq!(reader.catch_up(end).await.unwrap_err().code, "rtdb/journal-unavailable");
    assert_eq!(reader.committed.as_ref().map(|state| state.head), Some(replayed));

    reader.catch_up(end).await.unwrap();
    assert_eq!(reader.state().head, end);
    assert_eq!(text_at(&mut reader, MAIN_BRANCH, 1).await, Some(Value::Utf8("second".into())));
}

#[tokio::test]
async fn failed_journal_read_without_a_prefix_withdraws_writer_before_shutdown() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let head = writer.state().head;
    let error = writer.keep_replayed(ReplayError::Failed { error: journal_error(JournalError::Unavailable), resume: None });
    assert_eq!(error.code, "rtdb/journal-unavailable");
    assert_eq!(writer.role(), Role::Follower);
    writer.shutdown_writer().await.unwrap();
    assert_eq!(writer.stream.head().await.unwrap(), head);
}

#[tokio::test]
async fn cancelled_store_head_verification_keeps_the_applied_writer() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let receipt = writer.transact(&put(1, 1, "committed")).await.unwrap();
    let basis = receipt.basis;
    let head = writer.state().head;

    gate.block_read.store(true, Ordering::SeqCst);
    let mut read = Box::pin(writer.enter_local_store_read(At::Exactly(basis)));
    tokio::select! {
        result = &mut read => panic!("Store read completed before cancellation: {:?}", result.err()),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    drop(read);

    assert_eq!(writer.role(), Role::Writer(Epoch(1)));
    assert_eq!(writer.state().head, head);
    let turn = writer.enter_local_store_read(At::Exactly(basis)).await.unwrap();
    writer.check_local_store_basis(basis, &[], Some(&turn)).await.unwrap();
}

#[tokio::test]
async fn cancelled_journal_replay_withdraws_writer_before_shutdown() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer.transact(&put(1, 1, "committed")).await.unwrap();
    let head = writer.state().head;

    gate.block_read.store(true, Ordering::SeqCst);
    let mut replay = Box::pin(writer.catch_up(head));
    tokio::select! {
        result = &mut replay => panic!("replay completed before cancellation: {result:?}"),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    drop(replay);

    assert_eq!(writer.role(), Role::Follower);
    writer.shutdown_writer().await.unwrap();
    assert_eq!(writer.stream.head().await.unwrap(), head);
    cluster.at(LEASE + 2 * DRIFT + 11);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2))));
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 1).await, Some(Value::Utf8("committed".into())));
}

#[tokio::test]
async fn multi_driver_late_upload_cannot_reenter_reachability() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut first = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut second = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    first.create().await.unwrap();
    first.tick(&live(1)).await.unwrap();
    let delayed = first
        .writer
        .as_mut()
        .unwrap()
        .objects
        .file(cluster.kms.as_ref(), 1, b"unpublished bytes")
        .await
        .unwrap();

    cluster.at(116);
    assert_eq!(second.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(second.collect().await.unwrap(), 0);
    delayed.put(cluster.store.as_ref()).await.unwrap();
    assert_eq!(
        second
            .checkpoint(vec![delayed.id()])
            .await
            .unwrap_err()
            .code,
        "rtdb.store/unreachable-publication"
    );
    assert_eq!(second.collect().await.unwrap(), 1);
    assert!(
        read_file(cluster.store.as_ref(), cluster.kms.as_ref(), delayed.id())
            .await
            .is_err()
    );
}

struct GateJournal {
    inner: Arc<dyn Journal>,
    arm: AtomicBool,
    block_read: AtomicBool,
    block_after_append: AtomicBool,
    block_seal: AtomicBool,
    block_trim: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl GateJournal {
    fn new(inner: Arc<dyn Journal>) -> Self {
        Self {
            inner,
            arm: AtomicBool::new(false),
            block_read: AtomicBool::new(false),
            block_after_append: AtomicBool::new(false),
            block_seal: AtomicBool::new(false),
            block_trim: AtomicBool::new(false),
            entered: Notify::new(),
            release: Notify::new(),
        }
    }
}

impl Journal for GateJournal {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, JournalResult<StreamId>> {
        self.inner.create(genesis)
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, JournalResult<Lsn>> {
        if self.block_seal.load(Ordering::SeqCst) {
            Box::pin(async { Err(JournalError::Unavailable) })
        } else {
            self.inner.seal(stream, epoch)
        }
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, JournalResult<Lsn>> {
        Box::pin(async move {
            if self.arm.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            let head = self.inner.append(stream, epoch, at, records).await?;
            if self.block_after_append.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(head)
        })
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, JournalResult<Page>> {
        Box::pin(async move {
            if self.block_read.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.read(stream, from, max, wait).await
        })
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.inner.head(stream)
    }

    fn trim(
        &self,
        stream: StreamId,
        epoch: Epoch,
        through: Lsn,
    ) -> BoxFuture<'_, JournalResult<()>> {
        if self.block_trim.load(Ordering::SeqCst) {
            Box::pin(async { Err(JournalError::Unavailable) })
        } else {
            self.inner.trim(stream, epoch, through)
        }
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<()>> {
        self.inner.delete(stream)
    }
}

struct FixedServingGrant(Arc<AtomicU64>);

impl crate::ServingAuthority for FixedServingGrant {
    fn acquire(&self) -> BoxFuture<'_, Result<crate::ServingPermit>> {
        Box::pin(async {
            let elapsed = self.0.clone();
            crate::ServingPermit::bounded(Duration::ZERO, Duration::from_secs(1), Arc::new(move || {
                Some(Duration::from_secs(elapsed.load(Ordering::SeqCst)))
            }))
        })
    }
}

#[tokio::test]
async fn a_writer_does_not_acknowledge_a_commit_after_its_serving_grant_expires() {
    let journal = MemoryJournal::default();
    let elapsed = Arc::new(AtomicU64::new(0));
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, gate.clone()).with_serving_authority(Arc::new(FixedServingGrant(elapsed.clone())));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let pipeline = WritePipeline::start(Arc::new(Mutex::new(writer)));
    let observer = journal.handle(NODE_2_IDENTITY);
    let stream = crate::fixture_genesis(DATABASE).stream_id();
    let before = observer.head(stream).await.unwrap();

    gate.arm.store(true, Ordering::SeqCst);
    let write = pipeline.transact(put(1, 1, "first"));
    tokio::pin!(write);
    tokio::select! {
        result = &mut write => panic!("write returned before durability: {result:?}"),
        entered = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => entered.unwrap(),
    }
    elapsed.store(1, Ordering::SeqCst);
    gate.release.notify_one();
    let error = tokio::time::timeout(Duration::from_secs(2), write).await.unwrap().unwrap_err();

    assert_eq!(error.category, AnomalyCategory::Interrupted);
    assert_eq!(error.code, "rtdb/activation-fenced");
    assert_eq!(observer.head(stream).await.unwrap(), next(before).unwrap());
}

#[tokio::test]
async fn a_quiet_successor_seal_fences_a_linearizable_read_at_the_same_head() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let before = writer.confirm_linearizable().await.unwrap();

    let successor = journal.handle(NODE_2_IDENTITY);
    let stream = crate::fixture_genesis(DATABASE).stream_id();
    assert_eq!(successor.seal(stream, Epoch(2)).await, Ok(before));
    assert_eq!(successor.head(stream).await, Ok(before));
    assert_eq!(writer.confirm_linearizable().await.unwrap_err().code, no_writer().code);
    assert_eq!(writer.confirm_linearizable().await.unwrap_err().code, no_writer().code);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_signed_linearizable_read_confirms_the_registered_writer_at_an_unchanged_head() {
    use rtdb_stream_journal::{Journal as _, StreamJournal, testing};

    const WRITER: &str = "urn:logkeeper:client:read-fence-writer";
    const SUCCESSOR: &str = "urn:logkeeper:client:read-fence-successor";
    let keepers = testing::Cluster::in_memory(testing::Options::new([WRITER, SUCCESSOR]))
        .await
        .unwrap();
    let history = Arc::new(StreamJournal::for_cluster(&keepers, WRITER).unwrap());
    let stream = history.create(testing::genesis(&keepers, 42)).await.unwrap();
    let cluster = Cluster::new();
    let mut writer = MultiDatabase::new(
        MultiOptions { database: DATABASE, stream, node: ip(1), lease_micros: LEASE, drift_micros: DRIFT },
        history.clone(),
        cluster.store,
        cluster.kms,
        Arc::new(|| Timestamp(10)),
    ).unwrap().with_history_journal(history.clone());
    writer.create().await.unwrap();
    let Role::Writer(epoch) = writer.tick(&live(1)).await.unwrap() else {
        panic!("the residence did not take the writer lease");
    };
    let before = writer.confirm_linearizable().await.unwrap();

    let successor = StreamJournal::for_cluster(&keepers, SUCCESSOR).unwrap();
    assert_eq!(successor.seal(stream, Epoch(epoch.0 + 1)).await, Ok(before));
    assert_eq!(history.head(stream).await, Ok(before));
    assert_eq!(writer.confirm_linearizable().await.unwrap_err().code, no_writer().code);
}

#[tokio::test]
async fn multi_driver_resolves_a_dependent_write_before_its_predecessor_is_durable() {
    exercise_pipeline(PipelineOutcome::Commit).await;
}

#[tokio::test]
async fn multi_driver_withdraws_the_staged_suffix_on_append_failure() {
    exercise_pipeline(PipelineOutcome::Unavailable).await;
}

#[tokio::test]
async fn multi_driver_withdraws_the_staged_suffix_when_fenced() {
    exercise_pipeline(PipelineOutcome::Fenced).await;
}

#[tokio::test]
async fn multi_driver_recovers_a_committed_append_before_resuming_after_a_lost_reply() {
    exercise_pipeline(PipelineOutcome::LostReply).await;
}

#[derive(Clone, Copy)]
enum PipelineOutcome {
    Commit,
    Unavailable,
    LostReply,
    Fenced,
}

async fn exercise_pipeline(outcome: PipelineOutcome) {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let gate = Arc::new(GateJournal::new(faults.clone()));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();

    let preparing = Arc::new(Notify::new());
    writer.clock = Arc::new({
        let preparing = Arc::clone(&preparing);
        move || {
            preparing.notify_one();
            Timestamp(10)
        }
    });
    let database = Arc::new(Mutex::new(writer));
    let pipeline = WritePipeline::start(database.clone());
    gate.arm.store(true, Ordering::SeqCst);
    let first = pipeline.transact(put(1, 1, "first"));
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("write returned before durability: {result:?}"),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    tokio::time::timeout(Duration::from_secs(2), preparing.notified())
        .await
        .unwrap();

    let mut dependent = put(2, 2, "second");
    dependent.guards.push(Guard::Version {
        branch: MAIN_BRANCH.into(),
        table: table(),
        id: EntityId::Integer(1),
        valid_at: None,
        expect: Version::Present,
    });
    let second = pipeline.transact(dependent);
    tokio::pin!(second);
    tokio::select! {
        result = &mut second => panic!("dependent write returned before durability: {result:?}"),
        observed = tokio::time::timeout(Duration::from_secs(2), preparing.notified()) => observed.unwrap(),
    }
    let observer = journal.handle(NODE_2_IDENTITY);
    let stream = crate::fixture_genesis(DATABASE).stream_id();
    assert_eq!(observer.head(stream).await.unwrap(), Lsn(1));
    assert_eq!(
        database
            .lock()
            .await
            .tx_status(&[2; 16])
            .await
            .unwrap_err()
            .code,
        "rtdb/transaction-pending"
    );
    let expected_error = match outcome {
        PipelineOutcome::Commit => None,
        PipelineOutcome::Unavailable => {
            faults.inject(Call::Append, Fault::Unavailable);
            Some(("rtdb/journal-unavailable", Lsn(1)))
        }
        PipelineOutcome::LostReply => {
            faults.inject(Call::Append, Fault::DropReply);
            Some(("rtdb/journal-unavailable", Lsn(2)))
        }
        PipelineOutcome::Fenced => {
            cluster.at(116);
            let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
            assert_eq!(
                successor.tick(&live(2)).await.unwrap(),
                Role::Writer(Epoch(2))
            );
            Some(("rtdb/writer-fenced", Lsn(2)))
        }
    };
    gate.release.notify_one();
    let (first, second) = tokio::join!(first, second);
    if let Some((error, head)) = expected_error {
        let first = first.unwrap_err();
        assert_eq!(first.code, error);
        assert_eq!(first.category, AnomalyCategory::Interrupted);
        assert_eq!(second.unwrap_err().code, "rtdb/speculative-write-withdrawn");
        assert_eq!(observer.head(stream).await.unwrap(), head);
        if matches!(outcome, PipelineOutcome::Fenced) {
            assert_eq!(database.lock().await.role(), Role::Follower);
        } else {
            let next = pipeline.transact(put(3, 3, "resumed")).await.unwrap();
            assert_eq!(next.basis.position(), head.0 + 1);
            let mut database = database.lock().await;
            assert_eq!(database.role(), Role::Writer(Epoch(1)));
            if matches!(outcome, PipelineOutcome::LostReply) {
                assert_eq!(
                    database.tx_status(&[1; 16]).await.unwrap().basis.position(),
                    2
                );
            }
            assert_eq!(
                database.tx_status(&[2; 16]).await.unwrap_err().code,
                "rtdb/unknown-transaction"
            );
        }
    } else {
        assert_eq!(first.unwrap().basis.position(), 2);
        let second = second.unwrap();
        assert_eq!(second.basis.position(), 3);
        assert_eq!(second.outcome, Outcome::Then);
        assert_eq!(observer.head(stream).await.unwrap(), Lsn(3));
    }
}

#[tokio::test]
async fn managed_workload_expired_while_waiting_for_the_original_acknowledgement() {
    use rtdb_tx::transact::workload::{Applied, Authority, Family, Fence, Holder, Operation, Placement, Point, Previous, Reply, Request};

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let database = Arc::new(Mutex::new(writer));
    let writes = WritePipeline::start(database.clone());

    let point = Point::new("public.installation_authority", "authority".into(), Timestamp(0)).unwrap();
    let command = |namespace, expires_at, operation| Request { point: point.clone(), namespace, expires_at, operation };
    let submit = |key, authority, transaction| Operation::Submit {
        key: vec![key; 16], authority, transaction, digest: [key; 32],
    };
    let applied = |reply: Reply, namespace| {
        let Reply::Receipt(receipt) = reply else { panic!("expected receipt") };
        assert_eq!(receipt.outcome, Outcome::Then);
        Applied { namespace, key: receipt.key, basis: receipt.basis.to_bytes(), system_time_micros: receipt.system_time.0 }
    };
    let placement = Placement {
        epoch: 1, assignment: Some(Holder { assignment_id: [7; 16], holder: "conductor".into() }),
    };
    let advance = Authority::AdvancePlacement {
        installation_intent: [6; 16], previous: Previous::Empty, next: placement.clone(),
    };
    let fence = Fence { placement, applied: applied(
        writes.workload(command([1; 32], Timestamp(80), submit(1, advance, None))).await.unwrap(), [1; 32],
    ) };
    let claim = Authority::ClaimWriter { fence: fence.clone() };
    let writer = applied(
        writes.workload(command([2; 32], Timestamp(80), submit(2, claim, None))).await.unwrap(), [2; 32],
    );

    let write = Authority::Write { fence, writer };
    gate.arm.store(true, Ordering::SeqCst);
    let pending = writes.workload(command([3; 32], Timestamp(25), submit(3, write, Some(put(3, 1, "expired")))));
    tokio::pin!(pending);
    tokio::select! {
        _ = &mut pending => panic!("the workload returned before the original acknowledgement"),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    cluster.at(30);
    gate.release.notify_one();
    let Reply::Receipt(refused) = pending.await.unwrap() else { panic!("expected refusal") };
    assert!(matches!(refused.outcome, Outcome::Refused { .. }));
    let key = vec![3; 16];
    let status = command([3; 32], Timestamp(80), Operation::Status { key: key.clone(), family: Family::Write });
    let Reply::Receipt(recovered) = writes.workload(status).await.unwrap() else { panic!("expected retained refusal") };
    assert_eq!(recovered, Receipt { replayed: true, ..refused });
    let mut database = database.lock().await;
    assert_eq!(database.tx_status(&key).await.unwrap_err().code, "rtdb/unknown-transaction");
    assert_eq!(text_at(&mut database, MAIN_BRANCH, 1).await, None);
}

#[tokio::test]
async fn multi_driver_admits_a_dependent_write_behind_a_timed_terminal_slot() {
    exercise_timed_suffix(false).await;
}

#[tokio::test]
async fn multi_driver_redecides_the_unsent_suffix_after_timed_refusal() {
    exercise_timed_suffix(true).await;
}

async fn exercise_timed_suffix(refuse: bool) {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let preparing = Arc::new(Notify::new());
    writer.clock = Arc::new({
        let preparing = preparing.clone();
        let time = cluster.time.clone();
        move || {
            preparing.notify_one();
            Timestamp(time.load(Ordering::SeqCst))
        }
    });
    let database = Arc::new(Mutex::new(writer));
    let pipeline = WritePipeline::start(database.clone());
    gate.arm.store(true, Ordering::SeqCst);
    let mut timed = put(1, 1, "tentative");
    timed.window.before = Some(Timestamp(25));
    let first = pipeline.transact(timed);
    tokio::pin!(first);
    tokio::select! {
        result = &mut first => panic!("timed write returned before durability: {result:?}"),
        reached = tokio::time::timeout(Duration::from_secs(2), gate.entered.notified()) => reached.unwrap(),
    }
    preparing.notified().await;
    let mut later = put(2, 2, "later");
    later.guards.push(Guard::Version {
        branch: MAIN_BRANCH.into(),
        table: table(),
        id: EntityId::Integer(1),
        valid_at: None,
        expect: Version::Absent,
    });
    let dependent = pipeline.transact(later);
    tokio::pin!(dependent);
    tokio::select! {
        result = &mut dependent => panic!("the dependent write passed the terminal slot: {result:?}"),
        ready = tokio::time::timeout(Duration::from_secs(2), preparing.notified()) => ready.unwrap(),
    }
    assert_eq!(
        database
            .lock()
            .await
            .tx_status(&[2; 16])
            .await
            .unwrap_err()
            .code,
        "rtdb/transaction-pending"
    );
    assert_eq!(
        journal
            .handle(NODE_2_IDENTITY)
            .head(crate::fixture_genesis(DATABASE).stream_id())
            .await
            .unwrap(),
        Lsn(1)
    );
    if refuse {
        cluster.at(30);
    }
    gate.release.notify_one();
    let (first, dependent) = tokio::join!(first, dependent);
    let first = first.unwrap();
    let dependent = dependent.unwrap();
    assert_eq!((first.basis.position(), dependent.basis.position()), (3, 4));
    if refuse {
        assert!(matches!(first.outcome, Outcome::Refused { .. }));
        assert_eq!(dependent.outcome, Outcome::Then);
    } else {
        assert_eq!(first.outcome, Outcome::Then);
        assert_eq!(dependent.outcome, Outcome::Otherwise { failed: vec![0] });
    }
}

/// A journal that records the positions of every group `append` it serves.
struct RecordingJournal {
    journal: Arc<dyn Journal>,
    groups: Mutex<Vec<Vec<Lsn>>>,
    lose_append_reply: AtomicBool,
}

impl Journal for RecordingJournal {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, JournalResult<StreamId>> {
        self.journal.create(genesis)
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.journal.seal(stream, epoch)
    }

    fn append(
        &self, stream: StreamId, epoch: Epoch, at: Lsn, records: Vec<Bytes>,
    ) -> BoxFuture<'_, JournalResult<Lsn>> {
        Box::pin(async move {
            self.groups.lock().await.push((0..records.len() as u64).map(|offset| Lsn(at.0 + offset)).collect());
            let result = self.journal.append(stream, epoch, at, records).await?;
            if self.lose_append_reply.swap(false, Ordering::SeqCst) { return Err(JournalError::Unavailable); }
            Ok(result)
        })
    }

    fn read(&self, stream: StreamId, from: Lsn, max: usize, wait: Duration) -> BoxFuture<'_, JournalResult<Page>> {
        self.journal.read(stream, from, max, wait)
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.journal.head(stream)
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, JournalResult<()>> {
        self.journal.trim(stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<()>> {
        self.journal.delete(stream)
    }
}

#[tokio::test]
async fn multi_driver_dispatches_the_decided_batch_in_one_journal_request() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let journal: Arc<dyn Journal> = Arc::new(journal.handle(NODE_1_IDENTITY));
    let recording = Arc::new(RecordingJournal {
        journal,
        groups: Mutex::new(Vec::new()),
        lose_append_reply: AtomicBool::new(false),
    });
    let mut database = cluster.node(1, recording.clone());
    database.create().await.unwrap();
    database.tick(&live(1)).await.unwrap();
    let pipeline = WritePipeline::start(Arc::new(Mutex::new(database)));
    let (first, second) = tokio::join!(
        pipeline.transact(put(1, 1, "first")),
        pipeline.transact(put(2, 2, "second")),
    );
    assert_eq!(
        (
            first.unwrap().basis.position(),
            second.unwrap().basis.position()
        ),
        (2, 3)
    );
    assert_eq!(
        *recording.groups.lock().await,
        vec![vec![Lsn(1)], vec![Lsn(2), Lsn(3)]]
    );
}

#[tokio::test]
async fn multi_driver_routes_the_same_idempotency_key_in_two_receipt_namespaces() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut database = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    database.create().await.unwrap();
    database.tick(&live(1)).await.unwrap();
    let declaration = request(
        1,
        Op::Declare {
            table: table(),
            change: Declaration::Visibility(Visibility {
                column: "label".into(),
            }),
        },
    );
    assert_eq!(
        database.transact(&declaration).await.unwrap().outcome,
        Outcome::Then
    );
    let labelled = |id, value| {
        let mut request = put(2, id, value);
        let Op::Put { rows, .. } = &mut request.ops[0] else {
            unreachable!()
        };
        rows[0].valid = Some(rtdb_types::Interval::ALL.into());
        rows[0]
            .cells
            .insert("label".into(), Cell::Value(Value::Binary(vec![1])));
        request
    };
    let scope = LabelScope {
        read: BTreeSet::from([vec![1]]),
        write: BTreeSet::from([vec![1]]),
    };
    let database = Arc::new(Mutex::new(database));
    let pipeline = WritePipeline::start(database.clone());
    let (left, right) = tokio::join!(
        pipeline.transact_scoped(labelled(1, "left"), scope.clone(), [7; 32]),
        pipeline.transact_scoped(labelled(2, "right"), scope.clone(), [8; 32]),
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!(left.outcome, Outcome::Then);
    assert_eq!(right.outcome, Outcome::Then);
    assert_ne!(left.basis, right.basis);
    let mut database = database.lock().await;
    for (namespace, receipt) in [([7; 32], left), ([8; 32], right)] {
        let authority = ScopedTransact {
            receipt_namespace: namespace,
            labels: &scope,
        };
        let status = database
            .tx_status_scoped(&[2; 16], authority)
            .await
            .unwrap();
        assert_eq!(status.basis, receipt.basis);
        assert!(status.replayed);
    }
    assert_eq!(
        database.tx_status(&[2; 16]).await.unwrap_err().code,
        "rtdb/unknown-transaction"
    );
}

#[tokio::test]
async fn interrupted_erase_recovers_the_retirement_proof_and_atomic_floor() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let faults = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, faults.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let original = writer.transact(&put(1, 1, "old row")).await.unwrap();

    let mut erase = put(2, 2, "retained floor");
    erase.ops.insert(0, Op::Erase { branch: None, table: table(), ids: vec![EntityId::Integer(1)] });
    let pin = Uuid::from_u128(42);
    writer.pin_checkpoint_at(pin, original.basis, None).await.unwrap();
    assert_eq!(writer.transact(&erase).await.unwrap_err().code, "rtdb/key-rotation-pending");
    writer.release_pin(pin).await.unwrap();

    faults.inject(Call::Append, Fault::DropReply);
    assert_eq!(writer.transact(&erase).await.unwrap_err().category, AnomalyCategory::Interrupted);
    assert_eq!(writer.tx_status(&erase.key).await.unwrap_err().code, "rtdb/erasure-pending");
    writer.tick(&live(1)).await.unwrap();
    let receipt = writer.tx_status(&erase.key).await.unwrap();
    assert_eq!(receipt.erasure, Some(Erasure::Armed { unreadable_by: Timestamp(120) }));
    assert_eq!(writer.transact(&erase).await.unwrap(), receipt);

    cluster.at(120);
    assert_eq!(writer.check_generation(1).await.unwrap_err().code, "rtdb/erased-under-view");
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    successor.tick(&live(2)).await.unwrap();
    assert_eq!(successor.tx_status(&erase.key).await.unwrap(), receipt);
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 1).await, None);
    assert_eq!(text_at(&mut successor, MAIN_BRANCH, 2).await, Some(Value::Utf8("retained floor".into())));
    successor.checkpoint(Vec::new()).await.unwrap();
    let mut follower = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(follower.tx_status(&erase.key).await.unwrap(), receipt);
}

#[tokio::test]
async fn multi_driver_recovers_rotation_after_key_retirement_overtakes_trim() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let receipt = writer.transact(&put(1, 1, "retained")).await.unwrap();
    let old = writer.write_file(b"old ciphertext").await.unwrap();
    writer.checkpoint(vec![old]).await.unwrap();
    gate.block_trim.store(true, Ordering::SeqCst);
    assert!(
        writer
            .rotate_clean_checkpoint(&[Bytes::from_static(b"clean")])
            .await
            .is_err()
    );
    assert!(
        read_file(cluster.store.as_ref(), cluster.kms.as_ref(), old)
            .await
            .is_ok()
    );

    cluster.at(120);
    assert_eq!(
        read_file(cluster.store.as_ref(), cluster.kms.as_ref(), old)
            .await
            .err()
            .unwrap()
            .code,
        "rtdb/erased-under-view"
    );
    cluster.at(121);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(
        successor.tick(&live(2)).await.unwrap(),
        Role::Writer(Epoch(2))
    );
    assert_eq!(successor.retained_floor(), Some(Lsn(4)));
    assert_eq!(successor.generation(), Some(2));
    assert_eq!(
        successor.tx_status(&receipt.key).await.unwrap().basis,
        receipt.basis
    );
    assert_eq!(
        text_at(&mut successor, MAIN_BRANCH, 1).await,
        Some(Value::Utf8("retained".into()))
    );
    assert_eq!(
        successor.check_generation(1).await.unwrap_err().code,
        "rtdb/erased-under-view"
    );
    assert_eq!(
        successor
            .rotate_clean_checkpoint(&[])
            .await
            .unwrap()
            .unreadable_by,
        Timestamp(120)
    );
}

#[tokio::test]
async fn multi_driver_releases_a_fork_pin_after_independent_destination_publication() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut source = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    source.create().await.unwrap();
    source.tick(&live(1)).await.unwrap();
    let source_file = source.write_file(b"fork data").await.unwrap();
    let image = source.checkpoint(vec![source_file]).await.unwrap();
    let pin = source.pin_checkpoint(image, None).await.unwrap();
    let failed = source
        .transfer_fork(pin.id, async |_| {
            Err::<(), _>(Anomaly::fault(
                "rtdb/test-publish",
                "Destination publication failed",
            ))
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(
        source.open_export(pin.id).await.unwrap().manifest().files,
        [source_file]
    );

    let destination_id = Uuid::from_u128(2);
    let destination_genesis = crate::fixture_genesis(destination_id);
    let mut child = MultiDatabase::new(
        MultiOptions {
            database: destination_id,
            stream: destination_genesis.stream_id(),
            node: ip(2),
            lease_micros: LEASE,
            drift_micros: DRIFT,
        },
        Arc::new(journal.handle(NODE_2_IDENTITY)),
        cluster.store.clone(),
        cluster.kms.clone(),
        Arc::new(|| Timestamp(10)),
    )
    .unwrap()
    .with_stream_genesis(destination_genesis)
    .unwrap();
    child.create().await.unwrap();
    child.tick(&live(2)).await.unwrap();
    let destination = source
        .transfer_fork(pin.id, async |export| {
            let data = export.file(export.manifest().files[0]).await?;
            let file = child.write_file(&data.bytes).await?;
            child.checkpoint(vec![file]).await
        })
        .await
        .unwrap();
    assert_eq!(
        source.open_export(pin.id).await.err().unwrap().code,
        "rtdb/unknown-pin"
    );
    let destination = read_manifest(cluster.store.as_ref(), cluster.kms.as_ref(), destination)
        .await
        .unwrap();
    let file = destination.contents().files[0];
    assert_eq!(file.database, destination_id);
    let restored = read_file(cluster.store.as_ref(), cluster.kms.as_ref(), file)
        .await
        .unwrap();
    assert_eq!(restored.bytes.as_slice(), b"fork data");
}

#[tokio::test]
async fn checked_workload_custody_retains_its_namespaced_receipt_across_checkpoint() {
    use rtdb_tx::transact::{CustodyPlacement, workload::{Applied, Authority, Family, Fence, Holder, Operation, Placement, Point, Previous, Reply, Request}};

    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    let database = Arc::new(Mutex::new(writer));
    let writes = WritePipeline::start(database.clone());

    let point = Point::new("public.installation_authority", "authority".into(), Timestamp(0)).unwrap();
    let command = |namespace, operation| Request { point: point.clone(), namespace, expires_at: Timestamp(200), operation };
    let submit = |key, authority, transaction| Operation::Submit {
        key: vec![key; 16], authority, transaction, digest: [key; 32],
    };
    let receipt = |answer| {
        let Reply::Receipt(receipt) = answer else { panic!("expected receipt") };
        assert_eq!(receipt.outcome, Outcome::Then);
        receipt
    };
    let applied = |receipt: Receipt, namespace| Applied {
        namespace, key: receipt.key, basis: receipt.basis.to_bytes(), system_time_micros: receipt.system_time.0,
    };
    let placement = Placement { epoch: 1, assignment: Some(Holder { assignment_id: [7; 16], holder: "conductor".into() }) };
    let advance = Authority::AdvancePlacement { installation_intent: [6; 16], previous: Previous::Empty, next: placement.clone() };
    let placed = receipt(writes.workload(command([1; 32], submit(1, advance, None))).await.unwrap());
    let fence = Fence { placement, applied: applied(placed, [1; 32]) };
    let claim = Authority::ClaimWriter { fence: fence.clone() };
    let original = receipt(writes.workload(command([2; 32], submit(2, claim, None))).await.unwrap());
    let writer_key = original.key.clone();
    let writer_basis = original.basis;
    let writer = applied(original, [2; 32]);
    let group = [4; 16];
    let mut transaction = request(3, Op::CreateCustodyGroup { group });
    transaction.ops.push(Op::PlaceCustodyRow {
        branch: MAIN_BRANCH.into(), table: table(),
        row: Row {
            id: EntityId::Integer(1), valid: Some(rtdb_types::Interval::ALL.into()),
            cells: StructFields::from([("carrier".into(), Cell::Value(Value::Binary(vec![5])))]),
            custody_group: Some(group), protected_columns: vec!["carrier".into()], custody_payload: None,
        },
        placement: CustodyPlacement {
            placement_id: [6; 16], reservation: None, derived: None, carrier_column: "carrier".into(),
            link_column: None, commitments: None,
        },
    });
    let ordinary = Authority::Write { fence: fence.clone(), writer: writer.clone() };
    assert_eq!(writes.workload(command([3; 32], submit(3, ordinary, Some(transaction.clone()))))
        .await.err().unwrap().code, "rtdb/managed-workload-authority");
    let custody = Authority::CustodyWrite { fence: fence.clone(), writer: writer.clone(), request_digest: [3; 32] };
    let retained = receipt(writes.workload(command([3; 32], submit(3, custody, Some(transaction)))).await.unwrap());
    let overwrite = submit(4, Authority::Write { fence, writer }, Some(put(4, 1, "unprotected overwrite")));
    assert_eq!(writes.workload(command([3; 32], overwrite)).await.err().unwrap().code, "rtdb/managed-workload-authority");

    database.lock().await.checkpoint(Vec::new()).await.unwrap();
    drop(writes);
    cluster.at(116);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    let recovered = successor.original_custody_receipt(&retained.key, retained.basis).await.unwrap();
    assert_eq!(recovered, Receipt { replayed: true, ..retained.clone() });
    assert!(successor.original_custody_receipt(&writer_key, writer_basis).await.is_err());
    assert_eq!(successor.original_writer_receipt(&writer_key, writer_basis).await.unwrap().basis, writer_basis);
    assert!(successor.original_writer_receipt(&writer_key, retained.basis).await.is_err());
    let writes = WritePipeline::start(Arc::new(Mutex::new(successor)));
    let status = |family| Operation::Status { key: retained.key.clone(), family };
    assert_eq!(writes.workload(command([3; 32], status(Family::Write))).await.err().unwrap().code, "rtdb/unknown-transaction");
    let Reply::Receipt(scoped) = writes.workload(command([3; 32], status(Family::CustodyWrite))).await.unwrap()
        else { panic!("expected recovered custody receipt") };
    assert_eq!(scoped, recovered);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_history_moves_the_rtdb_writer_without_changing_committed_receipts() {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let before = put(1, 1, "first writer");
    let receipt = writer.transact(&before).await.unwrap();

    let mut successor = cluster.signed_node(&keepers, stream, 2);
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Follower);
    assert_eq!(successor.tx_status(&before.key).await.unwrap().basis, receipt.basis);
    cluster.at(125);
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert!(writer.transact(&put(2, 2, "expired writer")).await.is_err());
    let after = put(3, 3, "second writer");
    let after_receipt = successor.transact(&after).await.unwrap();

    let mut reopened = cluster.signed_node(&keepers, stream, 3);
    assert_eq!(reopened.tick(&live(2)).await.unwrap(), Role::Follower);
    assert_eq!(reopened.tx_status(&before.key).await.unwrap().basis, receipt.basis);
    assert_eq!(reopened.tx_status(&after.key).await.unwrap().basis, after_receipt.basis);

    keepers.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn portable_backup_reads_an_immutable_cut_without_acquiring_the_writer() {
    use rtdb_crypt::FileKms;
    use rtdb_stream_journal::Journal as _;

    let (mut keepers, journal) = backup_journal().await;
    let stream = backup_stream(&keepers, &journal, 1).await;
    let vault = tempfile::tempdir().unwrap();
    let path = vault.path().join("keys");
    FileKms::create_directory(&path).unwrap();
    let keys = Arc::new(FileKms::open(&path, || 10).unwrap());
    let store = Arc::new(MemoryStore::default());
    let open = |node| backup_database(
        backup_options(DATABASE, stream, node), &journal, store.clone(), keys.clone(),
        Arc::new(|| Timestamp(10)),
    );
    let mut writer = open(1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let request = put(1, 1, "read-only archive");
    let receipt = writer.transact(&request).await.unwrap();
    let head = journal.head(writer.journal_stream()).await.unwrap();

    let mut reader = open(2);
    let bytes = reader.portable_backup().await.unwrap().into_bytes();
    assert!(reader.writer.is_none());
    assert_eq!(journal.head(writer.journal_stream()).await.unwrap(), head);
    let archive = reopen_backup(&bytes, &journal, stream, keys.clone()).await.unwrap();
    assert_eq!(archive.source_lsn(), head);
    assert_eq!(archive.source_receipt(&request.key).await.unwrap(), Receipt { replayed: true, ..receipt });
    assert_eq!(writer.transact(&put(2, 2, "still the writer")).await.unwrap().outcome, Outcome::Then);
    keepers.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_trim_requires_the_exact_committed_checkpoint() {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let before_cut = put(1, 1, "before the cut");
    let before_receipt = writer.transact(&before_cut).await.unwrap();
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let through = capture.through();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    let after_cut = put(2, 2, "after the cut");
    let after_receipt = writer.transact(&after_cut).await.unwrap();

    let lease = writer.authority().unwrap();
    let generation = writer.state().generation;
    writer.append_control(lease, Record::Checkpoint(Checkpoint {
        manifest: prepared.manifest(),
        through: through.0,
        key_generation: generation,
        restore: false,
        recovery_operation: None,
    })).await.unwrap();
    let announced = writer.state().head;
    let base = writer.state().checkpoint_at(announced).unwrap();
    let mut other_manifest = base.clone();
    other_manifest.checkpoint.manifest.digest[0] ^= 1;
    let rejected = writer.stream.certify_checkpoint(&other_manifest, announced).await.err().unwrap();
    assert_eq!(rejected.code, "rtdb/checkpoint-trim-proof");
    let rejected = writer.trim_committed_checkpoint(lease, announced, next(through).unwrap()).await.unwrap_err();
    assert_eq!(rejected.code, "rtdb/checkpoint-trim-proof");
    let mut reopened = cluster.signed_node(&keepers, stream, 2);
    let proof = writer.stream.certify_checkpoint(&base, announced).await.unwrap();
    assert!(reopened.stream.trim(lease.epoch, proof).await.is_err());
    assert_eq!(writer.stream.read(Lsn(1)).await.unwrap().floor, Lsn(1));

    writer.append_control(lease, Record::Checkpoint(base.checkpoint)).await.unwrap();
    let duplicate = writer.state().head;
    writer.finish_checkpoint(lease, duplicate, lease.until, 0).await.unwrap();
    assert_eq!(writer.state().floor, next(through).unwrap());
    let prefix = writer.stream.retained_prefix().await.unwrap().unwrap();
    assert_eq!((prefix.head, prefix.floor, prefix.checkpoint), (duplicate, next(through).unwrap(), Some(announced)));
    assert_eq!(reopened.tx_status(&before_cut.key).await.unwrap().basis, before_receipt.basis);
    assert_eq!(reopened.tx_status(&after_cut.key).await.unwrap().basis, after_receipt.basis);
    keepers.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_checkpoint_replays_the_exact_cut_after_keeper_restart() {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let before = put(1, 1, "captured");
    let captured = writer.transact(&before).await.unwrap();
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let covered = capture.through();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    let after = put(2, 2, "retained");
    let retained = writer.transact(&after).await.unwrap();
    assert!(matches!(writer.announce_checkpoint(prepared).await.unwrap(), deferred::Announcement::Announced(_)));

    let floor = next(covered).unwrap();
    assert_eq!(writer.retained_floor(), Some(floor));
    let announced = writer.state().base.as_ref().unwrap().announced;
    let head = writer.state().head;
    assert!(announced > floor);
    drop(writer);
    restart_keepers(&mut keepers).await;
    let mut reopened = cluster.signed_node(&keepers, stream, 2);
    let prefix = reopened.stream.retained_prefix().await.unwrap().unwrap();
    assert_eq!((prefix.head, prefix.floor, prefix.checkpoint), (head, floor, Some(announced)));
    assert_eq!(reopened.tx_status(&before.key).await.unwrap().basis, captured.basis);
    assert_eq!(reopened.tx_status(&after.key).await.unwrap().basis, retained.basis);
    assert_eq!(reopened.retained_floor(), Some(floor));
    assert_eq!(reopened.state().head, head);

    cluster.at(121);
    assert!(matches!(reopened.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    let rotation = reopened.rotate_clean_checkpoint(&[]).await.unwrap();
    assert_eq!(reopened.state().base.as_ref().unwrap().announced, rotation.checkpoint);
    assert_eq!(reopened.retained_floor(), Some(rotation.checkpoint));
    assert_eq!(reopened.tx_status(&after.key).await.unwrap().basis, retained.basis);
    keepers.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_store_version_hold_replays_pages_and_drains_after_keeper_restart() {
    use rtdb_index::branches::store::{KeyRange, Projection, StoreRead};

    use super::store_hold::StoreReadPoint;

    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let first = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    let old = writer.transact(&store_write(2, b"b", Some(b"retained"))).await.unwrap().basis;
    let current = writer.transact(&store_write(3, b"a", Some(b"new"))).await.unwrap().basis;

    let reader = [1; 32];
    let retain = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(1_000), change_history: false };
    let StoreVersionHoldReply::Held(hold) = writer.store_version_hold(reader, retain).await.unwrap()
        else { panic!("expected a hold"); };
    let reopen = StoreVersionHoldRequest::Reopen(hold.key);
    let exact = StoreReadPoint::Read(At::Exactly(old));
    let session = [8; 16];
    let original = rtdb_crypt::store_watch_drain::Signer::from_seed(&[7; 32], session).unwrap();
    let receiver = rtdb_format::journal::StoreWatchReceiver { session, drain_key: original.public_key() };
    let stale_id = [11; 16];
    let stale = writer.enter_held_store_turn(exact, reader, hold.key, stale_id, receiver).await.unwrap();

    let through = writer.state().head;
    writer.checkpoint(Vec::new()).await.unwrap();
    let floor = writer.retained_floor().unwrap();
    assert!(floor > through);
    let announced = writer.state().base.as_ref().unwrap().announced;
    let head = writer.state().head;
    let epoch = writer.authority().unwrap().epoch;

    restart_keepers(&mut keepers).await;

    let mut successor = cluster.signed_node(&keepers, stream, 2);
    let prefix = successor.stream.retained_prefix().await.unwrap().unwrap();
    assert_eq!((prefix.head, prefix.floor, prefix.checkpoint), (head, floor, Some(announced)));
    assert_eq!(successor.store_version_hold(reader, reopen).await.unwrap_err().code, "rtdb/no-writer");
    let next_journal = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap();
    assert_eq!(next_journal.seal(stream, Epoch(epoch.0 + 1)).await.unwrap(), head);
    assert_eq!(writer.store_version_hold(reader, reopen).await.unwrap_err().code, "rtdb/writer-fenced");

    cluster.at(200);
    if successor.tick(&live(2)).await.unwrap() == Role::Follower {
        cluster.at(320);
        assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(epoch.0 + 2)));
    }
    assert_eq!(writer.store_version_hold(reader, reopen).await.unwrap_err().code, "rtdb/no-writer");
    assert_eq!(successor.store_version_hold([2; 32], reopen).await.unwrap_err().code, "rtdb.store/hold-unavailable");
    assert_eq!(successor.store_version_hold(reader, reopen).await.unwrap(), StoreVersionHoldReply::Held(hold));
    assert_eq!(successor.check_local_store_basis(old, &[], Some(&stale)).await.unwrap_err().code,
        "rtdb.store/stale-read-turn");
    drop(stale);
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");

    let id = [9; 16];
    let wrong = StoreReadPoint::Read(At::Exactly(current));
    assert_eq!(successor.enter_held_store_turn(wrong, reader, hold.key, id, receiver).await.err().unwrap().code,
        "rtdb/cursor-expired");
    let earlier = Basis::new(old.incarnation(), old.position() - 1);
    let before_window = StoreReadPoint::ReadWindow(At::Exactly(earlier));
    assert_eq!(successor.enter_held_store_turn(before_window, reader, hold.key, id, receiver).await.err().unwrap().code,
        "rtdb/cursor-expired");
    let window_id = [10; 16];
    let in_window = StoreReadPoint::ReadWindow(At::Exactly(current));
    let window = successor.enter_held_store_turn(in_window, reader, hold.key, window_id, receiver).await.unwrap();
    assert_eq!(window.basis(), current);
    let turn = successor.enter_held_store_turn(exact, reader, hold.key, id, receiver).await.unwrap();
    let (index, _) = successor.fresh_view().await.unwrap();
    for (read_turn, expected, written) in [(&turn, b"old".as_slice(), first), (&window, b"new".as_slice(), current)] {
        let basis = read_turn.basis();
        let view = index.view(MAIN_BRANCH, At::Exactly(basis), Layer::Merged, Timestamp(200)).unwrap();
        let read = StoreRead {
            range: KeyRange { start: b"a".to_vec(), end: Some(b"c".to_vec()) },
            after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false,
        };
        let page = view.store_page(&read).unwrap();
        assert_eq!(page.cut.basis, basis);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].value.as_deref(), Some(expected));
        assert_eq!(page.entries[0].written, written);
        assert_eq!(page.resume.as_deref(), Some(b"a".as_slice()));
        let page = view.store_page(&StoreRead { after: page.resume, ..read }).unwrap();
        assert_eq!(page.cut.basis, basis);
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].value.as_deref(), Some(b"retained".as_slice()));
        assert_eq!(page.entries[0].written, old);
        assert!(page.resume.is_none());
        successor.check_local_store_basis(basis, &[], Some(read_turn)).await.unwrap();
    }

    let release = StoreVersionHoldRequest::Release(hold.key);
    assert_eq!(successor.store_version_hold(reader, release).await.unwrap(), StoreVersionHoldReply::Released(hold.key));
    successor.check_local_store_basis(old, &[], Some(&turn)).await.unwrap();
    successor.check_local_store_basis(current, &[], Some(&window)).await.unwrap();
    drop(window);
    drop(turn);
    successor.finish_held_store_watch(StoreVersionHoldKey { basis: old, id }, reader, receiver).await.unwrap();
    successor.finish_held_store_watch(StoreVersionHoldKey { basis: old, id: window_id }, reader, receiver).await.unwrap();
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");

    let replacement = rtdb_crypt::store_watch_drain::Signer::from_seed(&[6; 32], session).unwrap();
    let drain = |signer: &rtdb_crypt::store_watch_drain::Signer| StoreVersionHoldRequest::DrainWatch {
        key: hold.key, proof: rtdb_crypt::store_watch_drain::Proof::decode(&signer.drained()).unwrap(),
    };
    assert_eq!(successor.store_version_hold(reader, drain(&replacement)).await.unwrap_err().code, "rtdb.store/watch-drain");
    let expected = StoreVersionHoldReply::WatchDrained { key: hold.key, receiver: session };
    successor.store_version_hold([2; 32], drain(&original)).await.unwrap();
    assert_eq!(successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap_err().code,
        "rtdb.store/purge-retention");
    assert_eq!(successor.store_version_hold(reader, drain(&original)).await.unwrap(), expected);
    assert_eq!(successor.store_version_hold(reader, drain(&original)).await.unwrap(), expected);
    successor.publish_store_purge_floor(current, current.position(), 0, &[], None).await.unwrap();
    assert_eq!(successor.store_version_hold(reader, retain).await.unwrap_err().code, "rtdb/cursor-expired");
    keepers.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_replay_refuses_a_bookmark_for_a_non_checkpoint_record() {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let through = writer.state().head;
    let request = put(1, 1, "not a checkpoint");
    writer.transact(&request).await.unwrap();

    let at = writer.state().head;
    let epoch = writer.authority().unwrap().epoch;
    let journal = writer.stream.history.as_ref().unwrap();
    journal.trim_with_checkpoint(stream, epoch, through, at).await.unwrap();

    let mut reopened = cluster.signed_node(&keepers, stream, 2);
    let error = reopened.tx_status(&request.key).await.unwrap_err();
    assert_eq!(error.code, "rtdb/multi-replay");
    assert_eq!(error.message.as_deref(), Some("The retained bookmark does not name a checkpoint"));
    keepers.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_driver_resumes_after_every_keeper_restarts() {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let (first_request, second_request) = (put(1, 1, "before restart"), put(2, 2, "second write"));
    let first = writer.transact(&first_request).await.unwrap();
    let second = writer.transact(&second_request).await.unwrap();

    // Reads run at the test clock, so move it past both system times.
    cluster.at(50);
    // Every keeper stops, keeps its media, and starts again.
    restart_keepers(&mut keepers).await;
    drop(writer);

    let mut follower = cluster.signed_node(&keepers, stream, 2);
    assert_eq!(follower.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(follower.tx_status(&first_request.key).await.unwrap().basis, first.basis);
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 1).await, Some(Value::Utf8("before restart".into())));
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 2).await, Some(Value::Utf8("second write".into())));

    // A reopened node waits for the earlier lease to lapse, then takes over
    // at a later epoch.
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    let mut role = writer.tick(&live(1)).await.unwrap();
    for now in [120, 130, 140, 150] {
        if matches!(role, Role::Writer(_)) {
            break;
        }
        cluster.at(now);
        role = writer.tick(&live(1)).await.unwrap();
    }
    assert!(matches!(role, Role::Writer(epoch) if epoch > Epoch(1)), "{role:?}");
    assert_eq!(writer.tx_status(&second_request.key).await.unwrap().basis, second.basis);
    let third = writer.transact(&put(3, 3, "after restart")).await.unwrap();
    assert!(third.basis.position() > second.basis.position());
    cluster.at(160);
    follower.fresh_index().await.unwrap();
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 3).await, Some(Value::Utf8("after restart".into())));
    keepers.shutdown().await.unwrap();
}

#[tokio::test]
async fn multi_driver_checkpoints_once_the_retained_journal_suffix_reaches_its_bound() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    for id in 1..=4 {
        writer.transact(&put(id as u8, id, "bounded")).await.unwrap();
    }
    let floor = writer.retained_floor().unwrap();
    // Below the bound nothing is checkpointed.
    assert_eq!(writer.checkpoint_retained_suffix(1_000).await.unwrap(), None);
    assert_eq!(writer.retained_floor(), Some(floor));
    // At the bound the writer checkpoints and trims its journal.
    assert!(writer.checkpoint_retained_suffix(4).await.unwrap().is_some());
    assert!(writer.retained_floor().unwrap() > floor);
    // A follower never checkpoints.
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(follower.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(follower.checkpoint_retained_suffix(1).await.unwrap(), None);
    cluster.at(50);
    assert_eq!(text_at(&mut follower, MAIN_BRANCH, 4).await, Some(Value::Utf8("bounded".into())));
}

/// A Multi journal trace for `verification/multi/check_journal_trace.lean`,
/// written to `RTDB_JOURNAL_TRACE_DIR` when that is set.
struct JournalTrace {
    name: &'static str,
    events: Vec<String>,
    traced: Lsn,
    captured: BTreeSet<u64>,
    floor: Lsn,
}

impl JournalTrace {
    fn new(name: &'static str) -> Self {
        Self { name, events: Vec::new(), traced: Lsn(0), captured: BTreeSet::new(), floor: Lsn(1) }
    }

    /// Records every record the writer applied since the last call, then its trim.
    fn sync(&mut self, writer: &MultiDatabase) {
        let state = writer.state();
        for lsn in self.traced.0 + 1..=state.head.0 {
            let record = &state.records[(lsn - state.floor.0) as usize];
            let event = match record {
                Record::Checkpoint(checkpoint) => {
                    if self.captured.insert(checkpoint.through) {
                        self.events.push(format!("capture {}", checkpoint.through));
                    }
                    format!("announce {lsn} {}", checkpoint.through)
                }
                Record::Tx { .. } => format!("commit {lsn}"),
                _ => format!("control {lsn}"),
            };
            self.events.push(event);
        }
        self.traced = state.head;
        if state.floor != self.floor {
            self.floor = state.floor;
            self.events.push(format!("trim {}", state.floor.0 - 1));
        }
    }

    fn capture(&mut self, writer: &MultiDatabase, cut: Lsn) {
        self.sync(writer);
        assert_eq!(cut, self.traced);
        self.captured.insert(cut.0);
        self.events.push(format!("capture {}", cut.0));
    }

    fn replay(&mut self, writer: &MultiDatabase, fresh: &MultiDatabase) {
        self.sync(writer);
        let state = fresh.state();
        let base = state.base.as_ref().map_or(0, |base| base.announced.0);
        self.events.push(format!("replay {} {base} {}", state.floor.0, state.head.0));
    }

    fn write(self) {
        if let Some(directory) = std::env::var_os("RTDB_JOURNAL_TRACE_DIR") {
            let path = std::path::Path::new(&directory).join(format!("{}.trace", self.name));
            std::fs::write(path, self.events.join("\n") + "\n").unwrap();
        }
    }
}

/// The replayed state a writer keeps must equal what a fresh process replays.
fn assert_same_replay(kept: &MultiDatabase, fresh: &MultiDatabase) {
    let (kept, fresh) = (kept.state(), fresh.state());
    assert_eq!((kept.floor, kept.head, kept.epoch, kept.generation), (fresh.floor, fresh.head, fresh.epoch, fresh.generation));
    assert_eq!((kept.lease, kept.released, kept.records.len()), (fresh.lease, fresh.released, fresh.records.len()));
    assert_eq!(kept.base.as_ref().map(|base| (base.announced, base.checkpoint.clone())),
        fresh.base.as_ref().map(|base| (base.announced, base.checkpoint.clone())));
    assert_eq!(kept.retained_effects().0.len(), fresh.retained_effects().0.len());
    assert_eq!(kept.transactions.encode_checkpoint().unwrap(), fresh.transactions.encode_checkpoint().unwrap());
}

async fn first_record(node: &MultiDatabase, at: Lsn) -> Record {
    let page = node.stream.read(at).await.unwrap();
    let (lsn, bytes) = &page.records[0];
    assert_eq!(*lsn, at);
    node.stream.decode(*lsn, bytes).await.unwrap().record
}

async fn checkpoint_writer(cluster: &Cluster, journal: Arc<dyn Journal>) -> MultiDatabase {
    let mut writer = cluster.node(1, journal);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    writer
}

async fn commit_range(writer: &mut MultiDatabase, ids: std::ops::RangeInclusive<i64>, text: &str) {
    for id in ids {
        writer.transact(&put(id as u8, id, text)).await.unwrap();
    }
}

async fn assert_texts(node: &mut MultiDatabase, expected: &[(i64, &str)]) {
    for (id, text) in expected {
        assert_eq!(text_at(node, MAIN_BRANCH, *id).await, Some(Value::Utf8((*text).into())), "row {id}");
    }
}

#[tokio::test]
async fn deferred_checkpoint_keeps_the_commits_between_its_cut_and_its_announcement() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    let mut trace = JournalTrace::new("deferred-checkpoint");
    commit_range(&mut writer, 1..=3, "before the cut").await;
    // A follower that replays from LSN 1 and keeps its prefix across the trim.
    let mut early = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(early.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(early.retained_floor(), Some(Lsn(1)));

    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let cut = capture.through();
    trace.capture(&writer, cut);
    commit_range(&mut writer, 4..=6, "while building").await;
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    commit_range(&mut writer, 7..=8, "after the upload").await;
    let manifest = writer.announce_checkpoint(prepared).await.unwrap().manifest().unwrap();

    // The floor is the first record after the cut, an ordinary commit. The
    // checkpoint record that announces the base comes after the retained
    // commits.
    let floor = Lsn(cut.0 + 1);
    assert_eq!(writer.retained_floor(), Some(floor));
    assert!(matches!(first_record(&writer, floor).await, Record::Tx { .. }));
    let announced = writer.state().head;
    assert!(matches!(first_record(&writer, announced).await,
        Record::Checkpoint(Checkpoint { manifest: id, through, .. }) if id == manifest && through == cut.0));
    assert!(announced.0 > floor.0 + 4);

    cluster.at(50);
    let expected = [(1, "before the cut"), (3, "before the cut"), (4, "while building"), (6, "while building"),
        (7, "after the upload"), (8, "after the upload")];
    let mut fresh = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(fresh.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(fresh.retained_floor(), Some(floor));
    assert_texts(&mut fresh, &expected).await;
    assert_same_replay(&writer, &fresh);
    trace.replay(&writer, &fresh);
    assert_texts(&mut early, &expected).await;
    assert_eq!(early.retained_floor(), Some(floor));

    // Later commits replay over the same base.
    commit_range(&mut writer, 9..=9, "after the announcement").await;
    cluster.at(60);
    assert_texts(&mut fresh, &[(9, "after the announcement")]).await;
    let mut late = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(late.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_texts(&mut late, &[(2, "before the cut"), (5, "while building"), (9, "after the announcement")]).await;
    assert_same_replay(&writer, &late);
    trace.replay(&writer, &late);
    trace.write();
}

#[tokio::test]
async fn replay_installs_a_classic_floor_then_two_deferred_floors_in_a_row() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    let mut trace = JournalTrace::new("classic-then-two-deferred");
    commit_range(&mut writer, 1..=2, "first").await;
    // A classic checkpoint: the floor names the checkpoint itself.
    trace.sync(&writer);
    writer.checkpoint(Vec::new()).await.unwrap();
    let classic = writer.retained_floor().unwrap();
    assert!(matches!(first_record(&writer, classic).await, Record::Checkpoint(_)));
    let mut fresh = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(fresh.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_same_replay(&writer, &fresh);
    trace.replay(&writer, &fresh);

    commit_range(&mut writer, 3..=4, "second").await;
    let first = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let first_cut = first.through();
    trace.capture(&writer, first_cut);
    commit_range(&mut writer, 5..=6, "between the first cut and its announcement").await;
    let first = writer.checkpoint_builder().build(first).await.unwrap();
    writer.announce_checkpoint(first).await.unwrap().manifest().unwrap();
    assert_eq!(writer.retained_floor(), Some(Lsn(first_cut.0 + 1)));

    // The second cut follows the first announcement.
    commit_range(&mut writer, 7..=8, "third").await;
    trace.sync(&writer);
    let second = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let second_cut = second.through();
    trace.capture(&writer, second_cut);
    assert!(second_cut > writer.state().base.as_ref().unwrap().announced);
    commit_range(&mut writer, 9..=10, "between the second cut and its announcement").await;
    let second = writer.checkpoint_builder().build(second).await.unwrap();
    writer.announce_checkpoint(second).await.unwrap().manifest().unwrap();
    let floor = Lsn(second_cut.0 + 1);
    assert_eq!(writer.retained_floor(), Some(floor));
    // Every retained record is applied once: from the floor through the head.
    assert_eq!(writer.state().records.len() as u64, writer.state().head.0 + 1 - floor.0);
    assert_eq!(writer.state().base.as_ref().unwrap().checkpoint.through, second_cut.0);

    cluster.at(50);
    let mut fresh = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(fresh.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_same_replay(&writer, &fresh);
    trace.replay(&writer, &fresh);
    trace.write();
    let mut expected = vec![(1, "first"), (2, "first"), (3, "second"), (4, "second"), (7, "third"), (8, "third")];
    expected.extend([(5, "between the first cut and its announcement"), (6, "between the first cut and its announcement")]);
    expected.extend([(9, "between the second cut and its announcement"), (10, "between the second cut and its announcement")]);
    assert_texts(&mut fresh, &expected).await;
    // The follower that installed the classic floor follows both trims.
    assert_texts(&mut cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY))), &expected).await;
}

#[tokio::test]
async fn deferred_announcement_is_refused_after_a_key_rotation_or_a_new_writer() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    commit_range(&mut writer, 1..=2, "kept").await;
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    writer.rotate_clean_checkpoint(&[]).await.unwrap();
    let floor = writer.retained_floor();
    let head = writer.state().head;
    assert_eq!(writer.announce_checkpoint(prepared).await.unwrap(), deferred::Announcement::Invalidated);
    assert_eq!((writer.retained_floor(), writer.state().head), (floor, head));
    // While the rotation awaits its retirement no capture is taken.
    assert!(writer.capture_checkpoint(1).await.unwrap().is_none());

    // A capture under one writer epoch is never announced by another.
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    commit_range(&mut writer, 1..=2, "kept").await;
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    cluster.at(120);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert!(!matches!(writer.announce_checkpoint(prepared).await, Ok(deferred::Announcement::Announced(_))));
    assert_eq!(successor.retained_floor(), Some(Lsn(1)));
    commit_range(&mut successor, 3..=3, "successor").await;
    assert!(successor.checkpoint_retained_suffix(1).await.unwrap().is_some());
    assert_texts(&mut successor, &[(1, "kept"), (2, "kept"), (3, "successor")]).await;
}

#[tokio::test]
async fn an_unannounced_deferred_manifest_leaves_replay_unchanged_and_is_reclaimed() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    commit_range(&mut writer, 1..=3, "committed").await;
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    let orphan = prepared.manifest();
    assert!(read_manifest(cluster.store.as_ref(), cluster.kms.as_ref(), orphan).await.is_ok());
    // The writer stops after the upload and before the announcement.
    drop(writer);

    cluster.at(120);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(successor.retained_floor(), Some(Lsn(1)));
    assert!(!successor.state().records.iter().any(|record| matches!(record, Record::Checkpoint(_))));
    assert_texts(&mut successor, &[(1, "committed"), (3, "committed")]).await;
    assert!(successor.collect().await.unwrap() >= 1);
    assert!(read_manifest(cluster.store.as_ref(), cluster.kms.as_ref(), orphan).await.is_err());
}

#[tokio::test]
async fn an_announced_deferred_checkpoint_replays_from_the_old_floor_until_the_next_trim() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = checkpoint_writer(&cluster, gate.clone()).await;
    commit_range(&mut writer, 1..=2, "before").await;
    assert!(writer.checkpoint_retained_suffix(1).await.unwrap().is_some());
    let old_floor = writer.retained_floor().unwrap();
    commit_range(&mut writer, 3..=4, "cut").await;
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let cut = capture.through();
    commit_range(&mut writer, 5..=6, "between").await;
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    // The announcement commits and the trim does not.
    gate.block_trim.store(true, Ordering::SeqCst);
    assert!(writer.announce_checkpoint(prepared).await.is_err());
    gate.block_trim.store(false, Ordering::SeqCst);
    drop(writer);

    cluster.at(50);
    let expected = [(1, "before"), (2, "before"), (3, "cut"), (4, "cut"), (5, "between"), (6, "between")];
    let mut fresh = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(fresh.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(fresh.retained_floor(), Some(old_floor));
    assert!(fresh.state().records.iter().any(|record| matches!(record,
        Record::Checkpoint(checkpoint) if checkpoint.through == cut.0)));
    assert_texts(&mut fresh, &expected).await;

    cluster.at(120);
    let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert!(successor.checkpoint_retained_suffix(1).await.unwrap().is_some());
    assert!(successor.retained_floor().unwrap() > Lsn(cut.0));
    assert_texts(&mut successor, &expected).await;
    let mut reopened = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(reopened.tick(&live(2)).await.unwrap(), Role::Follower);
    assert_same_replay(&successor, &reopened);
}

#[tokio::test]
async fn every_reader_takes_the_first_checkpoint_when_two_cover_one_cut() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let captured = put(1, 1, "captured");
    let receipt = writer.transact(&captured).await.unwrap();
    writer.checkpoint(Vec::new()).await.unwrap();
    let first = writer.state().base.as_ref().unwrap().announced;
    assert_eq!(writer.retained_floor(), Some(first));
    // The same cut is announced again, and the trim through it repeats.
    let checkpoint = writer.state().checkpoint_at(first).unwrap().checkpoint;
    let lease = writer.authority().unwrap();
    writer.install_checkpoint(lease, checkpoint, lease.until, 0).await.unwrap();
    assert!(writer.state().head > first);
    let suffix = put(2, 2, "suffix");
    let after = writer.transact(&suffix).await.unwrap();
    assert_eq!(writer.retained_floor(), Some(first));

    for node in [2, 3] {
        let mut reader = cluster.node(node, Arc::new(journal.handle(NODE_2_IDENTITY)));
        assert_eq!(reader.tx_status(&captured.key).await.unwrap().basis, receipt.basis);
        assert_eq!(reader.tx_status(&suffix.key).await.unwrap().basis, after.basis);
        assert_eq!(reader.state().base.as_ref().unwrap().announced, first);
        assert_eq!(reader.retained_floor(), Some(first));
    }
}

#[tokio::test]
async fn a_crash_between_the_announcement_and_the_trim_leaves_the_checkpoint_for_the_next_writer() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let gate = Arc::new(GateJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, gate.clone());
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    commit_range(&mut writer, 1..=3, "before").await;
    gate.block_trim.store(true, Ordering::SeqCst);
    assert!(writer.checkpoint(Vec::new()).await.is_err());
    gate.block_trim.store(false, Ordering::SeqCst);
    drop(writer);

    // The checkpoint is announced and not installed: the floor stays, and every reader replays it.
    cluster.at(50);
    let mut reader = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(reader.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(reader.retained_floor(), Some(Lsn(1)));
    assert!(reader.state().records.iter().any(|record| matches!(record, Record::Checkpoint(_))));
    assert_texts(&mut reader, &[(1, "before"), (3, "before")]).await;

    // A later writer trims through it once its lease lapses and it takes over.
    cluster.at(120);
    let mut successor = cluster.node(3, Arc::new(journal.handle(NODE_3_IDENTITY)));
    assert_eq!(successor.tick(&live(3)).await.unwrap(), Role::Writer(Epoch(2)));
    successor.checkpoint(Vec::new()).await.unwrap();
    assert!(successor.retained_floor().unwrap() > Lsn(1));
    assert_texts(&mut successor, &[(1, "before"), (3, "before")]).await;
}

#[tokio::test]
async fn a_follower_rebases_when_the_writer_trims_past_its_applied_prefix() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    commit_range(&mut writer, 1..=3, "before the trim").await;
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(follower.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(follower.retained_floor(), Some(Lsn(1)));

    writer.checkpoint(Vec::new()).await.unwrap();
    let floor = writer.retained_floor().unwrap();
    assert!(floor > Lsn(1));
    commit_range(&mut writer, 4..=4, "after the trim").await;
    cluster.at(50);
    // The follower's next read is below the floor: it installs the base and applies the suffix.
    assert_texts(&mut follower, &[(1, "before the trim"), (3, "before the trim"), (4, "after the trim")]).await;
    assert_eq!(follower.retained_floor(), Some(floor));
    assert_same_replay(&writer, &follower);
}

#[tokio::test]
async fn the_pipeline_commits_while_a_deferred_checkpoint_uploads_and_replays_the_suffix() {
    let files = tempfile::tempdir().unwrap();
    let path = files.path().join("journal");
    let journal = FileJournal::open(&path, Limits::default()).unwrap();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    let upload = Arc::new(PausedCheckpointUpload::new(cluster.store.clone()));
    writer.store = upload.clone();
    let database = Arc::new(Mutex::new(writer));
    let writes = Arc::new(WritePipeline::start(Arc::clone(&database)));
    for id in 1..=4 {
        writes.transact(put(id as u8, id, "before")).await.unwrap();
    }
    let cut = database.lock().await.state().head;
    let checkpoint = {
        let writes = Arc::clone(&writes);
        tokio::spawn(async move { writes.bound_journal(1).await })
    };
    tokio::time::timeout(Duration::from_secs(5), upload.started.notified()).await.unwrap();
    let during = put(5, 5, "during upload");
    let receipt = tokio::time::timeout(Duration::from_secs(5), writes.transact(during.clone()))
        .await.expect("commits can finish while checkpoint upload is paused").unwrap();
    assert!(!checkpoint.is_finished());
    assert!(writes.bound_journal(1).await.unwrap().is_none());
    upload.resume.notify_one();
    assert!(checkpoint.await.unwrap().unwrap().is_some());
    assert_eq!(database.lock().await.retained_floor(), Some(Lsn(cut.0 + 1)));
    writes.shutdown().await.unwrap();
    drop(writes);
    drop(database);
    drop(journal);

    let journal = FileJournal::open(path, Limits::default()).unwrap();
    cluster.at(50);
    let mut fresh = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(fresh.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(fresh.retained_floor(), Some(Lsn(cut.0 + 1)));
    assert_texts(&mut fresh, &[(1, "before"), (4, "before"), (5, "during upload")]).await;
    assert_eq!(fresh.tx_status(&during.key).await.unwrap().basis, receipt.basis);
}

#[tokio::test]
async fn stopping_the_pipeline_cancels_a_deferred_checkpoint_upload() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    writer.transact(&put(1, 1, "before")).await.unwrap();
    let upload = Arc::new(PausedCheckpointUpload::new(cluster.store.clone()));
    writer.store = upload.clone();
    let writes = Arc::new(WritePipeline::start(Arc::new(Mutex::new(writer))));
    let checkpoint = {
        let writes = Arc::clone(&writes);
        tokio::spawn(async move { writes.bound_journal(1).await })
    };
    tokio::time::timeout(Duration::from_secs(5), upload.started.notified()).await.unwrap();
    writes.shutdown().await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(5), checkpoint).await.unwrap().unwrap().is_err());
    assert!(cluster.store.list(None).await.unwrap().iter().all(|object| {
        !object.key.to_string().parse::<ObjectId>().is_ok_and(|id| id.kind == ObjectKind::Manifest)
    }));
}

struct PausedCheckpointUpload {
    after_put: bool,
    store: Arc<dyn ObjectStore>,
    started: Notify,
    resume: Notify,
}

impl PausedCheckpointUpload {
    fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { after_put: false, store, started: Notify::new(), resume: Notify::new() }
    }
}

#[async_trait::async_trait]
impl ObjectStore for PausedCheckpointUpload {
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_storage::Result<()> {
        if !key.to_string().parse::<ObjectId>().is_ok_and(|id| id.kind == ObjectKind::Manifest) {
            return self.store.put(key, bytes).await;
        }
        let pending = if self.after_put {
            self.store.put(key, bytes).await?;
            None
        } else {
            Some(bytes)
        };
        self.started.notify_one();
        self.resume.notified().await;
        if let Some(bytes) = pending { self.store.put(key, bytes).await?; }
        Ok(())
    }

    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<rtdb_store::StoredObject> {
        self.store.head(key).await
    }

    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        self.store.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: std::ops::Range<u64>) -> rtdb_storage::Result<Bytes> {
        self.store.get_range(key, range).await
    }

    async fn put_file(&self, key: &ObjectKey, source: &std::path::Path) -> rtdb_storage::Result<()> {
        self.store.put_file(key, source).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<rtdb_store::StoredObject>> {
        self.store.list(directory).await
    }

    async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> {
        self.store.delete(key).await
    }
}

struct PausedRecoveryRead {
    store: Arc<MemoryStore>,
    key: ObjectKey,
    started: Notify,
    resume: Notify,
    whole_reads: AtomicUsize,
    range_bytes: AtomicU64,
    range_requests: AtomicUsize,
    pause_range: AtomicBool,
    pause_whole: AtomicBool,
    corrupt_range: AtomicBool,
}

impl PausedRecoveryRead {
    fn new(store: Arc<MemoryStore>, key: ObjectKey) -> Self {
        Self { store, key, started: Notify::new(), resume: Notify::new(),
            whole_reads: AtomicUsize::new(0), range_bytes: AtomicU64::new(0),
            range_requests: AtomicUsize::new(0), pause_range: AtomicBool::new(false),
            pause_whole: AtomicBool::new(true), corrupt_range: AtomicBool::new(false) }
    }
}

#[async_trait::async_trait]
impl ObjectStore for PausedRecoveryRead {
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_storage::Result<()> {
        self.store.put(key, bytes).await
    }

    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<rtdb_store::StoredObject> {
        self.store.head(key).await
    }

    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        if *key == self.key {
            self.whole_reads.fetch_add(1, Ordering::Relaxed);
            if self.pause_whole.load(Ordering::Relaxed) {
                self.started.notify_one();
                self.resume.notified().await;
            }
        }
        self.store.get(key).await
    }

    async fn get_range(&self, key: &ObjectKey, range: std::ops::Range<u64>) -> rtdb_storage::Result<Bytes> {
        if *key == self.key {
            self.range_bytes.fetch_add(range.end - range.start, Ordering::Relaxed);
            self.range_requests.fetch_add(1, Ordering::Relaxed);
            if self.pause_range.swap(false, Ordering::Relaxed) {
                self.started.notify_one();
                self.resume.notified().await;
            }
        }
        let bytes = self.store.get_range(key, range).await?;
        if *key == self.key && self.corrupt_range.swap(false, Ordering::Relaxed) {
            let mut corrupted = bytes.to_vec();
            corrupted[0] ^= 0x80;
            return Ok(Bytes::from(corrupted));
        }
        Ok(bytes)
    }

    async fn put_file(&self, key: &ObjectKey, source: &std::path::Path) -> rtdb_storage::Result<()> {
        self.store.put_file(key, source).await
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<rtdb_store::StoredObject>> {
        self.store.list(directory).await
    }

    async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> {
        self.store.delete(key).await
    }
}

#[tokio::test]
async fn cold_recovery_renews_a_full_queue_and_discards_a_fenced_result() {
    enum Finish { Install, Fence, Shutdown, Retry }
    for finish in [Finish::Install, Finish::Fence, Finish::Shutdown, Finish::Retry] {
        let journal = MemoryJournal::default();
        let cluster = Cluster::new();
        let memory = MemoryBudget::new(32 << 20);
        let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await
            .with_sql_checkpoints(Arc::clone(&memory));
        writer.transact(&put(1, 1, "before checkpoint")).await.unwrap();
        let manifest = writer.checkpoint_retained_suffix(1).await.unwrap().unwrap();
        let manifest = read_manifest(cluster.store.as_ref(), cluster.kms.as_ref(), manifest).await.unwrap();
        let state_key = ObjectKey::new(manifest.contents().sql.unwrap().state.to_string()).unwrap();
        writer.shutdown_writer().await.unwrap();

        let store = Arc::new(PausedRecoveryRead::new(Arc::clone(&cluster.store), state_key));
        let mut successor = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)))
            .with_sql_checkpoints(Arc::clone(&memory));
        successor.store = store.clone();
        let Role::Writer(epoch) = successor.tick(&live(2)).await.unwrap() else { panic!("expected a cold writer"); };
        assert!(successor.needs_cold_recovery());
        let database = Arc::new(Mutex::new(successor));
        let pipeline = Arc::new(WritePipeline::start(Arc::clone(&database)));
        let submit = |key, id| {
            let pipeline = Arc::clone(&pipeline);
            tokio::spawn(async move { pipeline.transact(put(key, id, "after checkpoint")).await })
        };
        let recover = || {
            let pipeline = Arc::clone(&pipeline);
            tokio::spawn(async move { pipeline.prepare_state().await })
        };
        let first = recover();
        tokio::time::timeout(Duration::from_secs(5), store.started.notified()).await.unwrap();
        assert!(database.lock().await.cold_sql_snapshot(At::Latest, Timestamp(20), &memory).await.unwrap().is_some());
        let queued: Vec<_> = if matches!(finish, Finish::Install) {
            (3..=70).map(|key| submit(key, i64::from(key))).collect()
        } else {
            Vec::new()
        };
        tokio::task::yield_now().await;
        tokio::time::timeout(Duration::from_secs(2), pipeline.confirm_read()).await.unwrap().unwrap();

        let assignment = crate::Assigned::resolve(&live(2), DATABASE);
        for at in [70, 130, 190] {
            cluster.at(at);
            assert_eq!(tokio::time::timeout(Duration::from_secs(2), pipeline.tick(assignment)).await.unwrap().unwrap(),
                Role::Writer(epoch));
            assert!(!first.is_finished());
        }
        let stream = database.lock().await.stream.clone();
        let head = stream.head().await.unwrap();
        if matches!(finish, Finish::Shutdown) {
            tokio::time::timeout(Duration::from_secs(2), pipeline.shutdown()).await.unwrap().unwrap();
            assert_eq!(first.await.unwrap().unwrap_err().code, no_writer().code);
            let database = database.lock().await;
            assert_eq!(database.role(), Role::Follower);
            assert!(matches!(first_record(&database, Lsn(head.0 + 1)).await, Record::WriterRelease { .. }));
            continue;
        }
        if matches!(finish, Finish::Retry) {
            let ciphertext = cluster.store.get(&store.key).await.unwrap();
            cluster.store.delete(&store.key).await.unwrap();
            store.resume.notify_one();
            tokio::time::timeout(Duration::from_secs(5), store.started.notified()).await.unwrap();
            store.resume.notify_one();
            let error = tokio::time::timeout(Duration::from_secs(5), first).await.unwrap().unwrap().unwrap_err();
            assert!(error.is(rtdb_types::AnomalyKind::MissingObject));
            assert_eq!(stream.head().await.unwrap(), head);
            cluster.store.put(&store.key, ciphertext).await.unwrap();
            let retry = recover();
            tokio::time::timeout(Duration::from_secs(5), store.started.notified()).await.unwrap();
            store.resume.notify_one();
            retry.await.unwrap().unwrap();
            pipeline.shutdown().await.unwrap();
            continue;
        }
        if matches!(finish, Finish::Fence) {
            journal.handle(NODE_3_IDENTITY).seal(stream.id, Epoch(epoch.0 + 1)).await.unwrap();
        }
        store.resume.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(5), first).await.unwrap().unwrap();
        if matches!(finish, Finish::Fence) {
            assert_eq!(result.unwrap_err().code, no_writer().code);
            assert_eq!(stream.head().await.unwrap(), head);
            assert_eq!(database.lock().await.role(), Role::Follower);
        } else {
            result.unwrap();
            let receipt = pipeline.transact(put(2, 2, "after checkpoint")).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
            for write in queued { assert_eq!(write.await.unwrap().unwrap().outcome, Outcome::Then); }
            let retried = pipeline.transact(put(2, 2, "after checkpoint")).await.unwrap();
            assert_eq!(retried.basis, receipt.basis);
            assert!(retried.replayed);
            cluster.at(retried.system_time.0);
            assert_texts(&mut *database.lock().await, &[(1, "before checkpoint"), (2, "after checkpoint")]).await;
        }
        pipeline.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn reachability_reads_each_checkpoint_manifest_once() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    commit_range(&mut writer, 1..=2, "pinned").await;
    let first = writer.checkpoint(Vec::new()).await.unwrap();
    let pin = writer.pin_checkpoint(first, None).await.unwrap();
    commit_range(&mut writer, 3..=3, "later").await;
    writer.checkpoint(Vec::new()).await.unwrap();
    // The writer resolves the closure from its own summaries: the objects
    // can disappear from the store without changing it.
    let manifests: Vec<_> = writer.state().records.iter().filter_map(|record| match record {
        Record::Checkpoint(checkpoint) => Some(checkpoint.manifest),
        _ => None,
    }).chain(writer.state().base.as_ref().map(|base| base.checkpoint.manifest)).collect();
    let saved = futures_copy(&cluster, &manifests).await;
    for id in &manifests {
        cluster.store.delete(&ObjectKey::new(id.to_string()).unwrap()).await.unwrap();
    }
    let lease = writer.authority().unwrap();
    let closure = writer.reachability(lease).await.unwrap();
    assert!(closure.pins().any(|held| *held == pin));
    assert!(manifests.iter().all(|id| closure.contains(*id)));
    for (id, bytes) in saved {
        cluster.store.put(&ObjectKey::new(id.to_string()).unwrap(), bytes).await.unwrap();
    }
}

async fn futures_copy(cluster: &Cluster, ids: &[ObjectId]) -> Vec<(ObjectId, Bytes)> {
    let mut saved = Vec::new();
    for id in ids {
        saved.push((*id, cluster.store.get(&ObjectKey::new(id.to_string()).unwrap()).await.unwrap()));
    }
    saved
}

#[tokio::test]
async fn an_entry_another_writer_appends_wakes_an_applied_watch_before_any_refresh() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    writer.transact(&put(1, 1, "first")).await.unwrap();
    follower.fresh_index().await.unwrap();

    let mut watch = follower.watch_applied();
    watch.mark_seen();
    let mut waiting = Box::pin(watch.changed(tokio::time::Instant::now() + Duration::from_secs(60)));
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut waiting).await.is_err(), "nothing is left to apply");
    writer.transact(&put(2, 2, "second")).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), waiting).await.expect("the other writer's entry wakes the watch").unwrap();
}

/// Counts the reads that wait for new records.
struct LongPolls {
    inner: Arc<dyn Journal>,
    count: AtomicUsize,
}

impl Journal for LongPolls {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, JournalResult<StreamId>> {
        self.inner.create(genesis)
    }

    fn seal(&self, stream: StreamId, epoch: Epoch) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.inner.seal(stream, epoch)
    }

    fn append(&self, stream: StreamId, epoch: Epoch, at: Lsn, records: Vec<Bytes>) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.inner.append(stream, epoch, at, records)
    }

    fn read(&self, stream: StreamId, from: Lsn, max: usize, wait: Duration) -> BoxFuture<'_, JournalResult<Page>> {
        if !wait.is_zero() {
            self.count.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.read(stream, from, max, wait)
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<Lsn>> {
        self.inner.head(stream)
    }

    fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> BoxFuture<'_, JournalResult<()>> {
        self.inner.trim(stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, JournalResult<()>> {
        self.inner.delete(stream)
    }
}

#[tokio::test]
async fn applied_watch_waiters_share_one_journal_long_poll() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let polls = Arc::new(LongPolls { inner: Arc::new(journal.handle(NODE_2_IDENTITY)), count: AtomicUsize::new(0) });
    let mut follower = cluster.node(2, polls.clone());
    writer.create().await.unwrap();
    writer.tick(&live(1)).await.unwrap();
    writer.transact(&put(1, 1, "first")).await.unwrap();
    follower.fresh_index().await.unwrap();

    let until = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut waiters: [_; 4] = std::array::from_fn(|_| {
        let mut watch = follower.watch_applied();
        watch.mark_seen();
        Box::pin(async move { watch.changed(until).await })
    });
    std::future::poll_fn(|context| {
        for waiter in &mut waiters {
            assert!(std::future::Future::poll(waiter.as_mut(), context).is_pending());
        }
        std::task::Poll::Ready(())
    }).await;
    assert_eq!(polls.count.load(Ordering::SeqCst), 1);
    writer.transact(&put(2, 2, "second")).await.unwrap();
    let [first, second, third, fourth] = waiters;
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::try_join!(first, second, third, fourth)
    }).await.expect("the entry wakes every waiter").unwrap();
}

#[tokio::test]
async fn next_deadline_tracks_writer_renewal_and_follower_lapse() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = cluster.node(1, Arc::new(journal.handle(NODE_1_IDENTITY)));
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    writer.create().await.unwrap();
    assert_eq!(writer.next_deadline(&live(1)), None);

    writer.tick(&live(1)).await.unwrap();
    assert_eq!(
        writer.next_deadline(&live(1)),
        Some(Duration::from_micros((LEASE / 2 - DRIFT) as u64)),
    );
    assert!(writer.next_checkpoint_lsn(10).is_some());

    follower.fresh_index().await.unwrap();
    assert_eq!(follower.next_deadline(&live(1)), None);
    assert_eq!(
        follower.next_deadline(&live(2)),
        Some(Duration::from_micros((LEASE + DRIFT + 1) as u64)),
    );
    assert_eq!(follower.next_checkpoint_lsn(10), None);

    cluster.at(10 + LEASE + DRIFT + 1);
    assert_eq!(writer.next_deadline(&live(1)), Some(Duration::ZERO));
    assert_eq!(follower.next_deadline(&live(2)), Some(Duration::ZERO));
    assert_eq!(follower.next_deadline(&live(1)), None);
}

#[tokio::test]
async fn a_trim_at_or_past_an_active_hold_is_refused_until_it_is_released_or_expires() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    commit_range(&mut writer, 1..=3, "held").await;
    let from = writer.state().head;
    writer.hold_journal([1; 16], from, None).await.unwrap();
    assert_eq!(writer.hold_journal([1; 16], from, None).await.unwrap_err().code, "rtdb/journal-hold");
    commit_range(&mut writer, 4..=5, "later").await;

    // The hold starts at or before the trim point, so no checkpoint may trim.
    assert!(writer.checkpoint_retained_suffix(1).await.unwrap().is_none());
    assert_eq!(writer.checkpoint(Vec::new()).await.unwrap_err().code, "rtdb/journal-held");
    assert_eq!(writer.retained_floor(), Some(Lsn(1)));

    writer.unhold_journal([1; 16]).await.unwrap();
    assert_eq!(writer.unhold_journal([1; 16]).await.unwrap_err().code, "rtdb/journal-hold");
    writer.checkpoint(Vec::new()).await.unwrap();
    assert!(writer.retained_floor().unwrap() > from);

    // A hold with a deadline stops blocking at the lower clock bound.
    commit_range(&mut writer, 6..=7, "timed").await;
    let from = writer.state().head;
    writer.hold_journal([2; 16], from, Some(Timestamp(40))).await.unwrap();
    cluster.at(44);
    assert_eq!(writer.checkpoint(Vec::new()).await.unwrap_err().code, "rtdb/journal-held", "lower bound 39 is before the deadline");
    cluster.at(46);
    writer.checkpoint(Vec::new()).await.unwrap();
    assert!(writer.retained_floor().unwrap() > from);
    assert!(!writer.release_journal_hold([2; 16]).await.unwrap());
    let mut follower = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    follower.fresh_index().await.unwrap();
    assert!(follower.journal_holds().is_empty());
}

#[tokio::test]
async fn an_unhold_without_a_hold_faults_replay() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    commit_range(&mut writer, 1..=2, "x").await;
    let lease = writer.authority().unwrap();
    let error = writer.append_control(lease, Record::Unhold { id: [7; 16] }).await.unwrap_err();
    assert_eq!(error.code, "rtdb/multi-replay");
}

#[tokio::test]
async fn a_hold_survives_a_checkpoint_and_its_record_stays_retained() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    commit_range(&mut writer, 1..=3, "before the cut").await;
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let cut = capture.through();
    commit_range(&mut writer, 4..=5, "after the cut").await;
    let from = writer.state().head;
    writer.hold_journal([3; 16], from, None).await.unwrap();
    let held_at = writer.state().head;
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    writer.announce_checkpoint(prepared).await.unwrap().manifest().unwrap();

    // The checkpoint trimmed up to the cut, below the hold.
    assert_eq!(writer.retained_floor(), Some(Lsn(cut.0 + 1)));
    assert!(writer.retained_floor().unwrap() <= from);
    assert!(writer.state().holds.contains([3; 16]));
    assert!(matches!(first_record(&writer, held_at).await, Record::Hold(hold) if hold.id == [3; 16]));

    cluster.at(50);
    let mut fresh = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY)));
    assert_eq!(fresh.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(fresh.retained_floor(), Some(Lsn(cut.0 + 1)));
    assert!(fresh.state().holds.contains([3; 16]));

    // The hold still blocks the next trim, and only its Unhold lifts it.
    commit_range(&mut writer, 6..=7, "more").await;
    assert_eq!(writer.checkpoint(Vec::new()).await.unwrap_err().code, "rtdb/journal-held");
    writer.unhold_journal([3; 16]).await.unwrap();
    writer.checkpoint(Vec::new()).await.unwrap();
    assert!(writer.retained_floor().unwrap() > from);
}

#[tokio::test]
async fn cold_residences_replay_a_later_checkpoint_while_holds_preserve_the_old_suffix() {
    let keepers = testing::Cluster::start(testing::Options::new(SIGNED_PRINCIPALS)).await.unwrap();
    let journal = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap();
    let stream = journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let old = writer.transact(&store_write(1, b"a", Some(b"old"))).await.unwrap().basis;
    writer.hold_journal([7; 16], Lsn(1), None).await.unwrap();
    let current = writer.transact(&store_write(2, b"a", Some(b"new"))).await.unwrap().basis;
    let retain = StoreVersionHoldRequest::Retain { basis: old, expires_at: Timestamp(1_000), change_history: true };
    let StoreVersionHoldReply::Held(hold) = writer.store_version_hold([1; 32], retain).await.unwrap()
        else { panic!("expected a Store history hold"); };
    let capture = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let through = capture.through();
    let prepared = writer.checkpoint_builder().build(capture).await.unwrap();
    let later = writer.transact(&store_write(3, b"a", Some(b"later"))).await.unwrap().basis;
    assert!(matches!(writer.announce_checkpoint(prepared).await.unwrap(), deferred::Announcement::Retained(_)));
    assert_eq!(journal.retained_prefix(stream).await.unwrap().floor, Lsn(1));

    let mut follower = cluster.signed_node(&keepers, stream, 2);
    let owner = Arc::new(());
    follower.assign_follower(&owner).await.unwrap();
    assert_eq!(follower.state().floor, next(through).unwrap());
    assert_eq!(follower.retained_floor(), Some(Lsn(1)));
    writer.shutdown_writer().await.unwrap();
    let retained = writer.state().retained_records();
    assert!(writer.released_journal_within_checkpoint_bounds(retained).await);
    assert!(!writer.released_journal_within_checkpoint_bounds(1).await);

    assert_eq!(follower.journal_holds(), vec![[7; 16]]);
    assert_eq!(follower.follower_view(&owner).unwrap().0.head().basis, later);

    let suffix = follower.fresh_history_since(Some(current)).await.unwrap();
    assert_eq!(suffix.groups.len(), 1);
    assert_eq!(suffix.groups[0].cut.basis, later);
    assert_eq!(suffix.after_floor, current.position());
    assert!(follower.state().projected);

    let changes = follower.fresh_history().await.unwrap();
    assert!(changes.after_floor <= old.position());
    assert!(changes.groups.iter().any(|group| group.cut.basis == current));
    assert!(changes.groups.iter().any(|group| group.cut.basis == later));
    cluster.at(200);
    let mut successor = cluster.signed_node(&keepers, stream, 3);
    assert_eq!(successor.tick(&live(3)).await.unwrap(), Role::Writer(Epoch(2)));
    assert!(successor.state().projected);
    assert_eq!(successor.state().floor, next(through).unwrap());
    let watched = [rtdb_index::branches::store::KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) }];
    let changes = successor.fresh_history_since(Some(old)).await.unwrap();
    assert!(changes.after_floor <= old.position());
    assert_eq!(changes.store_touches.first_touch(&watched, old.position()).unwrap().map(|touch| touch.position), Some(current.position()));
    assert!(!successor.state().projected);
    successor.transact(&store_write(4, b"c", Some(b"successor"))).await.unwrap();
    let prefix = journal.retained_prefix(stream).await.unwrap();
    assert_eq!(successor.state().retained_bytes(), prefix.retained_bytes);
    assert!(prefix.retained_bytes.unwrap() > 0);
    successor.unhold_journal([7; 16]).await.unwrap();
    successor.store_version_hold([1; 32], StoreVersionHoldRequest::Release(hold.key)).await.unwrap();
    assert!(successor.checkpoint_retained_suffix(1).await.unwrap().is_some());
    assert!(!successor.state().projected);
    assert_eq!(journal.retained_prefix(stream).await.unwrap().floor, next(through).unwrap());
    let changes = successor.fresh_history_since(Some(current)).await.unwrap();
    assert_eq!(changes.after_floor, current.position());
    assert_eq!(changes.store_touches.first_touch(&watched, 0).unwrap().map(|touch| touch.position), Some(later.position()));
}

#[tokio::test]
async fn checkpoint_byte_budget_builds_a_new_replay_image_when_a_hold_keeps_the_floor() {
    const QUOTA: u64 = 128 << 10;
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await;
    writer.stream.stream_quota_bytes = Some(QUOTA);
    writer.hold_journal([1; 16], Lsn(1), None).await.unwrap();
    let first = writer.capture_checkpoint(1).await.unwrap().unwrap();
    let first = writer.checkpoint_builder().build(first).await.unwrap();
    assert!(matches!(writer.announce_checkpoint(first).await.unwrap(), deferred::Announcement::Retained(_)));
    assert!(writer.capture_checkpoint(32_768).await.unwrap().is_none());

    let value = "x".repeat(17 << 10);
    writer.transact(&put(1, 1, &value)).await.unwrap();
    writer.transact(&put(2, 2, &value)).await.unwrap();
    let cut = writer.state().head;
    assert_eq!(writer.capture_checkpoint(32_768).await.unwrap().unwrap().through(), cut);
    assert_eq!(writer.retained_floor(), Some(Lsn(1)));
}

#[tokio::test]
async fn checkpoint_byte_budget_recovers_signed_retained_bytes_and_admits_writes_after_trim() {
    const QUOTA: u64 = 64 << 10;
    const RECORD_LIMIT: u64 = 131_072;
    let mut options = testing::Options::new(SIGNED_PRINCIPALS);
    options.limits.stream_quota_bytes = QUOTA;
    let keepers = testing::Cluster::start(options).await.unwrap();
    let journal = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap();
    let stream = journal.create(testing::genesis(&keepers, 1)).await.unwrap();
    let cluster = Cluster::new();
    let mut writer = cluster.signed_node(&keepers, stream, 1);
    writer.stream.stream_quota_bytes = Some(QUOTA);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let value = "x".repeat(9 << 10);
    writer.transact(&put(1, 1, &value)).await.unwrap();
    assert_eq!(writer.next_checkpoint_lsn(RECORD_LIMIT), Some(RECORD_LIMIT));
    let second = writer.transact(&put(2, 2, &value)).await.unwrap();
    let before = writer.state().head;
    assert_eq!(writer.next_checkpoint_lsn(RECORD_LIMIT), Some(before.0));
    let rejected = put(3, 3, &value);
    let error = writer.transact(&rejected).await.unwrap_err();
    assert_eq!(error.code, "rtdb/journal-checkpoint-pressure");
    assert_eq!(journal.head(stream).await.unwrap(), before);
    drop(writer);

    cluster.at(10 + LEASE + DRIFT + 1);
    let mut successor = cluster.signed_node(&keepers, stream, 2);
    successor.stream.stream_quota_bytes = Some(QUOTA);
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    let head = successor.state().head;
    let page = journal.read(stream, Lsn(1), 16, Duration::ZERO).await.unwrap();
    let charged = page.records.iter().map(|(_, bytes)| bytes.len() as u64).sum::<u64>();
    assert_eq!(successor.state().retained_bytes(), Some(charged));
    assert!((QUOTA / 2..3 * QUOTA / 4).contains(&charged));
    assert_eq!(successor.next_checkpoint_lsn(RECORD_LIMIT), Some(head.0));

    assert!(successor.checkpoint_retained_suffix(RECORD_LIMIT).await.unwrap().is_some());
    let after = journal.read(stream, Lsn(head.0 + 1), 16, Duration::ZERO).await.unwrap();
    assert_eq!(after.records.len(), 1);
    assert_eq!(successor.state().retained_bytes(), Some(after.records[0].1.len() as u64));
    assert!(successor.checkpoint_retained_suffix(RECORD_LIMIT).await.unwrap().is_none());
    successor.transact(&rejected).await.unwrap();
    assert_eq!(successor.tx_status(&put(2, 2, &value).key).await.unwrap().basis, second.basis);
}

#[tokio::test]
async fn checkpoint_byte_budget_deferred_trim_keeps_post_capture_charges_and_respects_holds() {
    const QUOTA: u64 = 128 << 10;
    const RECORD_LIMIT: u64 = 131_072;
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let handle = Arc::new(journal.handle(NODE_1_IDENTITY));
    let mut writer = checkpoint_writer(&cluster, handle.clone()).await;
    writer.stream.stream_quota_bytes = Some(QUOTA);
    let value = "x".repeat(17 << 10);

    writer.hold_journal([1; 16], Lsn(1), None).await.unwrap();
    writer.transact(&put(1, 1, &value)).await.unwrap();
    writer.transact(&put(2, 2, &value)).await.unwrap();
    assert_eq!(writer.checkpoint(Vec::new()).await.unwrap_err().code, "rtdb/journal-held");
    assert_eq!(writer.retained_floor(), Some(Lsn(1)));
    assert!(writer.release_journal_hold([1; 16]).await.unwrap());

    let upload = Arc::new(PausedCheckpointUpload::new(cluster.store.clone()));
    writer.store = upload.clone();
    let database = Arc::new(Mutex::new(writer));
    let writes = Arc::new(WritePipeline::start(Arc::clone(&database)));
    let cut = database.lock().await.state().head;
    let checkpoint = {
        let writes = writes.clone();
        tokio::spawn(async move { writes.bound_journal(RECORD_LIMIT).await })
    };
    tokio::time::timeout(Duration::from_secs(5), upload.started.notified()).await.unwrap();
    let later = put(3, 3, &"y".repeat(6 << 10));
    let receipt = writes.transact(later.clone()).await.unwrap();
    assert_eq!(writes.transact(put(4, 4, &value)).await.unwrap_err().code, "rtdb/journal-checkpoint-pressure");
    upload.resume.notify_one();
    assert!(checkpoint.await.unwrap().unwrap().is_some());

    let database = database.lock().await;
    let floor = Lsn(cut.0 + 1);
    let page = handle.read(database.journal_stream(), floor, 16, Duration::ZERO).await.unwrap();
    assert_eq!(page.floor, floor);
    assert_eq!(page.records.len(), 2);
    assert_eq!(database.state().retained_bytes(), Some(page.records.iter().map(|(_, bytes)| bytes.len() as u64).sum()));
    assert_eq!(database.next_checkpoint_lsn(RECORD_LIMIT), Some(floor.0 + RECORD_LIMIT - 1));
    drop(database);
    assert_eq!(writes.transact(later).await.unwrap().basis, receipt.basis);
}

#[tokio::test]
async fn checkpoint_byte_budget_retries_a_committed_announcement_without_appending() {
    const QUOTA: u64 = 64 << 10;
    const RECORD_LIMIT: u64 = 131_072;
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let first = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_1_IDENTITY))));
    let mut writer = cluster.node(1, first.clone());
    writer.stream.stream_quota_bytes = Some(QUOTA);
    writer.create().await.unwrap();
    assert_eq!(writer.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let value = "z".repeat(9 << 10);
    writer.transact(&put(1, 1, &value)).await.unwrap();
    writer.transact(&put(2, 2, &value)).await.unwrap();
    let through = writer.state().head;
    let announced = Lsn(through.0 + 1);
    first.inject(Call::Trim, Fault::Unavailable);
    assert_eq!(writer.checkpoint_retained_suffix(RECORD_LIMIT).await.unwrap_err().code, "rtdb/journal-unavailable");
    assert_eq!(first.head(writer.journal_stream()).await.unwrap(), announced);
    drop(writer);

    cluster.at(10 + LEASE + DRIFT + 1);
    let second = Arc::new(FaultJournal::new(Arc::new(journal.handle(NODE_2_IDENTITY))));
    let mut writer = cluster.node(2, second.clone());
    writer.stream.stream_quota_bytes = Some(QUOTA);
    assert_eq!(writer.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    let manifest = writer.state().checkpoint_at(announced).unwrap().checkpoint.manifest;
    let appends = second.calls(Call::Append);
    assert_eq!(writer.checkpoint_retained_suffix(RECORD_LIMIT).await.unwrap(), Some(manifest));
    assert_eq!(second.calls(Call::Append), appends);
    assert_eq!(writer.retained_floor(), Some(announced));
    assert_texts(&mut writer, &[(1, &value), (2, &value)]).await;
}

#[test]
fn checkpoint_byte_budget_reserves_settlement_announcement_and_successor_lease_bytes() {
    let control_full = JournalBudget { byte_limit: Some(64 << 10), retained_bytes: Some(52 << 10), retained_records: 0 };
    assert!(control_full.admit(1, 1, JournalAppend::Control).is_err());
    assert!(control_full.admit(1, 4 << 10, JournalAppend::Settlement).is_ok());
    let settlement_full = JournalBudget { retained_bytes: Some(56 << 10), ..control_full };
    assert!(settlement_full.admit(1, 1, JournalAppend::Settlement).is_err());
    assert!(settlement_full.admit(1, 4 << 10, JournalAppend::Checkpoint).is_ok());
    let checkpoint_full = JournalBudget { retained_bytes: Some(60 << 10), ..control_full };
    assert!(checkpoint_full.admit(1, 1, JournalAppend::Checkpoint).is_err());
    assert!(checkpoint_full.admit(1, 4 << 10, JournalAppend::EstablishLease).is_ok());
}

#[test]
fn checkpoint_record_budget_bounds_tiny_writes_and_reserves_progress() {
    let budget = JournalBudget {
        byte_limit: None,
        retained_bytes: Some(0),
        retained_records: JOURNAL_MAX_RECORDS - JOURNAL_MAX_RECORDS / 4 - 1,
    };
    assert!(budget.admit(1, 1, JournalAppend::Transaction).is_ok());
    assert_eq!(budget.admit(2, 1, JournalAppend::Transaction).unwrap_err().code, "rtdb/journal-checkpoint-pressure");

    let control_full = JournalBudget { retained_records: JOURNAL_MAX_RECORDS - 3 * JOURNAL_RECORD_RESERVE, ..budget };
    assert!(control_full.admit(1, 1, JournalAppend::Control).is_err());
    assert!(control_full.admit(1, 1, JournalAppend::Settlement).is_ok());
    let settlement_full = JournalBudget { retained_records: JOURNAL_MAX_RECORDS - 2 * JOURNAL_RECORD_RESERVE, ..budget };
    assert!(settlement_full.admit(1, 1, JournalAppend::Settlement).is_err());
    assert!(settlement_full.admit(1, 1, JournalAppend::Checkpoint).is_ok());
    let checkpoint_full = JournalBudget { retained_records: JOURNAL_MAX_RECORDS - JOURNAL_RECORD_RESERVE, ..budget };
    assert!(checkpoint_full.admit(1, 1, JournalAppend::Checkpoint).is_err());
    assert!(checkpoint_full.admit(1, 1, JournalAppend::EstablishLease).is_ok());

    let full = JournalBudget { retained_records: JOURNAL_MAX_RECORDS, ..budget };
    assert!(full.admit(1, 1, JournalAppend::EstablishLease).is_err());
}

#[tokio::test]
async fn paged_checkpoint_resolves_point_writes_and_receipts_after_signed_handoff() {
    let cluster = Cluster::new();
    let (keepers, stream) = signed_keepers().await;
    let memory = MemoryBudget::new(64 << 20);
    let mut source = cluster.signed_node(&keepers, stream, 1).with_sql_checkpoints(Arc::clone(&memory));
    source.create().await.unwrap();
    assert!(matches!(source.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    let original = put(1, 1, "original");
    let before = source.transact(&original).await.unwrap();
    let manifest = source.checkpoint_retained_suffix(1).await.unwrap().unwrap();
    let manifest = read_manifest(cluster.store.as_ref(), cluster.kms.as_ref(), manifest).await.unwrap();
    let files = manifest.contents().sql.unwrap();
    let run = ObjectKey::new(files.runs.to_string()).unwrap();
    let run_bytes = cluster.store.get(&run).await.unwrap();
    source.shutdown_writer().await.unwrap();
    cluster.store.delete(&run).await.unwrap();

    let probe = Arc::new(PausedRecoveryRead::new(cluster.store.clone(), ObjectKey::new(files.state.to_string()).unwrap()));
    let mut cold = cluster.signed_node(&keepers, stream, 2).with_sql_checkpoints(Arc::clone(&memory));
    cold.store = probe.clone();
    let Role::Writer(epoch) = cold.tick(&live(2)).await.unwrap() else { panic!("expected a cold writer"); };
    let database = Arc::new(Mutex::new(cold));
    let pipeline = Arc::new(WritePipeline::start(Arc::clone(&database)));
    let replayed = pipeline.transact(original).await.unwrap();
    assert_eq!(replayed.basis, before.basis);
    assert!(replayed.replayed);

    let mut request = put(2, 1, "point write");
    request.requires.push(Guard::Version {
        branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(1),
        valid_at: None, expect: Version::Written(before.basis),
    });
    probe.pause_range.store(true, Ordering::Relaxed);
    let sent = {
        let pipeline = Arc::clone(&pipeline);
        let request = request.clone();
        tokio::spawn(async move { pipeline.transact(request).await })
    };
    tokio::time::timeout(Duration::from_secs(5), probe.started.notified()).await.unwrap();
    cluster.at(70);
    assert_eq!(pipeline.tick(crate::Assigned::resolve(&live(2), DATABASE)).await.unwrap(), Role::Writer(epoch));
    pipeline.confirm_read().await.unwrap();
    probe.resume.notify_one();
    let applied = tokio::time::timeout(Duration::from_secs(5), sent).await.unwrap().unwrap().unwrap();
    assert_eq!(applied.outcome, Outcome::Then);
    assert_eq!(pipeline.tx_status(&request.key).await.unwrap().basis, applied.basis);
    let duplicate = pipeline.transact(request).await.unwrap();
    assert_eq!(duplicate.basis, applied.basis);
    assert!(duplicate.replayed);
    assert!(database.lock().await.needs_cold_recovery());
    assert_eq!(probe.whole_reads.load(Ordering::Relaxed), 0);
    assert!(probe.range_bytes.load(Ordering::Relaxed) > 0);
    assert_eq!(pipeline.transact(put(2, 1, "different request")).await.unwrap_err().code, "rtdb/idempotency-key");

    probe.pause_range.store(true, Ordering::Relaxed);
    let interrupted = {
        let pipeline = Arc::clone(&pipeline);
        tokio::spawn(async move { pipeline.transact(put(3, 1, "after release")).await })
    };
    tokio::time::timeout(Duration::from_secs(5), probe.started.notified()).await.unwrap();
    assert_eq!(pipeline.tick(crate::Assigned::resolve(&live(3), DATABASE)).await.unwrap(), Role::Follower);
    assert!(tokio::time::timeout(Duration::from_secs(5), interrupted).await.unwrap().unwrap().is_err());
    pipeline.shutdown().await.unwrap();

    cluster.store.put(&run, run_bytes).await.unwrap();
    let mut successor = cluster.signed_node(&keepers, stream, 3);
    successor.tick(&live(3)).await.unwrap();
    assert_texts(&mut successor, &[(1, "point write")]).await;
    assert_eq!(successor.tx_status(&applied.key).await.unwrap().basis, applied.basis);
    assert_eq!(successor.tx_status(&[3; 16]).await.unwrap_err().code, "rtdb/unknown-transaction");
}

#[tokio::test]
async fn paged_checkpoint_point_reads_stay_bounded_and_fail_closed_on_corruption() {
    let mut measurements = Vec::new();
    for receipts in [70, 700] {
        let cluster = Cluster::new();
        let journal = MemoryJournal::default();
        let memory = MemoryBudget::new(96 << 20);
        let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await
            .with_sql_checkpoints(Arc::clone(&memory));
        let original = writer.transact(&put(1, 1, "original point")).await.unwrap();
        for group in 0..receipts {
            let mut seed = put(3, 0, "unrelated");
            seed.key[..8].copy_from_slice(&(group as u64).to_be_bytes());
            let Op::Put { rows, .. } = &mut seed.ops[0] else { panic!("expected a put"); };
            let row = rows.pop().unwrap();
            rows.extend((0..10).map(|offset| Row {
                id: EntityId::Integer(100 + group * 10 + offset),
                ..row.clone()
            }));
            writer.transact(&seed).await.unwrap();
        }
        let manifest_id = writer.checkpoint_retained_suffix(1).await.unwrap().unwrap();
        let manifest = read_manifest(cluster.store.as_ref(), cluster.kms.as_ref(), manifest_id).await.unwrap();
        let files = manifest.contents().sql.unwrap();
        let key = ObjectKey::new(files.state.to_string()).unwrap();
        let size = cluster.store.head(&key).await.unwrap().size;
        writer.shutdown_writer().await.unwrap();
        cluster.store.delete(&ObjectKey::new(files.runs.to_string()).unwrap()).await.unwrap();

        let probe = Arc::new(PausedRecoveryRead::new(cluster.store.clone(), key));
        probe.pause_whole.store(false, Ordering::Relaxed);
        let mut cold = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY))).with_sql_checkpoints(memory);
        cold.store = probe.clone();
        assert!(matches!(cold.tick(&live(2)).await.unwrap(), Role::Writer(_)));
        let database = Arc::new(Mutex::new(cold));
        let pipeline = WritePipeline::start(Arc::clone(&database));
        probe.corrupt_range.store(true, Ordering::Relaxed);
        let request = put(2, 1, "next point");
        let applied = *database.lock().await.applied.borrow();
        assert!(pipeline.transact(request.clone()).await.is_err());
        assert_eq!(*database.lock().await.applied.borrow(), applied);
        probe.range_bytes.store(0, Ordering::Relaxed);
        probe.range_requests.store(0, Ordering::Relaxed);
        assert_eq!(pipeline.tx_status(&original.key).await.unwrap().basis, original.basis);
        let status_bytes = probe.range_bytes.swap(0, Ordering::Relaxed);
        let status_requests = probe.range_requests.swap(0, Ordering::Relaxed);
        let receipt = pipeline.transact(request).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        let write_bytes = probe.range_bytes.load(Ordering::Relaxed);
        let write_requests = probe.range_requests.load(Ordering::Relaxed);
        assert_eq!(probe.whole_reads.load(Ordering::Relaxed), 0);
        assert!(database.lock().await.needs_cold_recovery());
        measurements.push((size, [status_requests, write_requests], [status_bytes, write_bytes]));
        pipeline.shutdown().await.unwrap();
    }

    let [(small, small_requests, small_bytes), (large, large_requests, large_bytes)] = measurements.as_slice() else {
        panic!("expected two scale measurements");
    };
    assert!(*large > small * 8, "{measurements:?}");
    assert!(large_requests.iter().zip(small_requests).all(|(large, small)| *large <= small + 1), "{measurements:?}");
    assert!(small_bytes.iter().chain(large_bytes).all(|bytes| (1..=16 * 1024).contains(bytes)), "{measurements:?}");
}

#[tokio::test]
async fn paged_checkpoint_keeps_the_writer_available_under_journal_pressure() {
    const RECORD_LIMIT: u64 = 131_072;
    let cluster = Cluster::new();
    let journal = MemoryJournal::default();
    let memory = MemoryBudget::new(64 << 20);
    let mut source = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await
        .with_sql_checkpoints(Arc::clone(&memory));
    source.transact(&put(1, 1, "before checkpoint")).await.unwrap();
    source.checkpoint_retained_suffix(1).await.unwrap().unwrap();
    source.shutdown_writer().await.unwrap();

    let mut cold = cluster.node(2, Arc::new(journal.handle(NODE_2_IDENTITY))).with_sql_checkpoints(memory);
    cold.stream.stream_quota_bytes = Some(64 << 10);
    let Role::Writer(epoch) = cold.tick(&live(2)).await.unwrap() else { panic!("expected a cold writer"); };
    let head = cold.stream.head().await.unwrap();
    assert!(cold.needs_cold_recovery());
    assert_ne!(cold.next_checkpoint_lsn(RECORD_LIMIT), Some(head.0));
    let database = Arc::new(Mutex::new(cold));
    let pipeline = WritePipeline::start(Arc::clone(&database));
    let error = pipeline.transact(put(2, 1, &"x".repeat(26 << 10))).await.unwrap_err();
    assert_eq!(error.code, "rtdb/journal-checkpoint-pressure");
    {
        let writer = database.lock().await;
        assert_eq!(writer.stream.head().await.unwrap(), head);
        assert_eq!(writer.role(), Role::Writer(epoch));
        assert_eq!(writer.next_checkpoint_lsn(RECORD_LIMIT), Some(head.0));
    }
    assert_eq!(pipeline.transact(put(3, 1, "another write")).await.unwrap().outcome, Outcome::Then);
    pipeline.shutdown().await.unwrap();
}

#[tokio::test]
async fn signed_cold_handoff_releases_the_exact_cut_while_recovery_state_is_missing() {
    let cluster = Cluster::new();
    let (keepers, stream) = signed_keepers().await;
    let scope = crate::ActivationScope::for_cell(Uuid::new_v4(), "example", Some(Uuid::new_v4())).unwrap();
    let memory = MemoryBudget::new(32 << 20);
    let mut source = cluster.signed_node(&keepers, stream, 1)
        .with_activation_scope(scope).unwrap().with_sql_checkpoints(Arc::clone(&memory));
    source.create().await.unwrap();
    assert!(matches!(source.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    let before = source.transact(&put(1, 1, "before handoff")).await.unwrap();
    let manifest = source.checkpoint_retained_suffix(1).await.unwrap().unwrap();
    let manifest = read_manifest(cluster.store.as_ref(), cluster.kms.as_ref(), manifest).await.unwrap();
    let key = ObjectKey::new(manifest.contents().sql.unwrap().state.to_string()).unwrap();
    let ciphertext = cluster.store.get(&key).await.unwrap();
    source.shutdown_writer().await.unwrap();
    cluster.store.delete(&key).await.unwrap();

    let mut cold = cluster.signed_node(&keepers, stream, 2)
        .with_activation_scope(scope).unwrap().with_sql_checkpoints(memory);
    let Role::Writer(epoch) = cold.tick(&live(2)).await.unwrap() else { panic!("expected a cold writer"); };
    assert!(cold.needs_cold_recovery());
    let pipeline = WritePipeline::start(Arc::new(Mutex::new(cold)));
    let hold = [41; 16];
    let released = pipeline.shutdown_for_handoff(hold).await.unwrap();
    assert_eq!(released.writer_epoch, epoch);
    let reader = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    assert_eq!(reader.cut(stream, released.cut.through).await.unwrap().root(), released.cut.root);

    cluster.store.put(&key, ciphertext).await.unwrap();
    let mut successor = cluster.signed_node(&keepers, stream, 3).with_activation_scope(scope).unwrap();
    assert!(matches!(successor.tick(&live(3)).await.unwrap(), Role::Writer(later) if later > epoch));
    assert_eq!(successor.confirm_released_holding(hold).await.unwrap(), released);
    assert_eq!(successor.tx_status(&before.key).await.unwrap().basis, before.basis);
}

#[tokio::test]
async fn signed_holding_handoff_preserves_the_original_release_and_receipt() {
    let cluster = Cluster::new();
    let (keepers, stream) = signed_keepers().await;
    let scope = crate::ActivationScope::for_cell(Uuid::new_v4(), "example", Some(Uuid::new_v4())).unwrap();
    let mut source = cluster.signed_node(&keepers, stream, 1).with_activation_scope(scope).unwrap();
    let mut successor = cluster.signed_node(&keepers, stream, 2).with_activation_scope(scope).unwrap();
    source.create().await.unwrap();
    let Role::Writer(epoch) = source.tick(&live(1)).await.unwrap() else { panic!("expected a live source writer") };
    let writes = WritePipeline::start(Arc::new(Mutex::new(source)));
    let before = writes.transact(put(1, 1, "before handoff")).await.unwrap();
    let hold = [41; 16];
    let released = writes.shutdown_for_handoff(hold).await.unwrap();
    assert_eq!(released.writer_epoch, epoch);
    assert_eq!(released.cut.stream, stream);
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(later) if later > epoch));
    assert_eq!(successor.confirm_released_holding(hold).await.unwrap(), released);
    assert_eq!(successor.tx_status(&before.key).await.unwrap().basis, before.basis);
    successor.transact(&put(2, 2, "after handoff")).await.unwrap();
    assert_eq!(successor.confirm_released_holding(hold).await.unwrap(), released);
    assert!(successor.confirm_released_holding([42; 16]).await.is_err());
    let wrong = ReleasedHolding { cut: rtdb_lineage::SignedApplicationCut { root: [43; 32], ..released.cut }, ..released };
    assert!(successor.settle_released_holding(wrong).await.is_err());
    assert_eq!(successor.confirm_released_holding(hold).await.unwrap(), released);
    successor.settle_released_holding(released).await.unwrap();
    successor.settle_released_holding(released).await.unwrap();
    assert!(successor.confirm_released_holding(hold).await.is_err());
}

#[tokio::test]
async fn signed_holding_handoff_recovers_the_atomic_release_after_the_ack_is_lost() {
    let cluster = Cluster::new();
    let (keepers, stream) = signed_keepers().await;
    let scope = crate::ActivationScope::for_cell(Uuid::new_v4(), "example", Some(Uuid::new_v4())).unwrap();
    let history = Arc::new(StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[0]).unwrap());
    let recording = Arc::new(RecordingJournal {
        journal: history.clone(),
        groups: Mutex::new(Vec::new()),
        lose_append_reply: AtomicBool::new(false),
    });
    let mut source = cluster.node_on(DATABASE, stream, 1, recording.clone())
        .with_activation_scope(scope).unwrap();
    source.stream.stream_quota_bytes = Some(history.stream_quota_bytes());
    source.stream.history = Some(history);
    source.create().await.unwrap();
    let Role::Writer(epoch) = source.tick(&live(1)).await.unwrap() else { panic!("expected a live source writer") };
    let hold = [41; 16];
    let before = source.state().head;
    recording.lose_append_reply.store(true, Ordering::SeqCst);
    let release = source.shutdown_writer_inner(Some(hold)).await.unwrap().unwrap();
    let through = next(before).unwrap();
    assert!(!recording.lose_append_reply.load(Ordering::SeqCst));
    assert_eq!(recording.groups.lock().await.last().map(Vec::as_slice), Some([through].as_slice()));
    assert_eq!(release.writer_epoch, epoch);
    assert_eq!(release.cut.through, through);
    let reader = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    let certified = reader.cut(stream, through).await.unwrap();
    assert_eq!(release.cut.root, certified.root());
    assert_eq!(source.shutdown_writer_inner(Some(hold)).await.unwrap(), Some(release));
    assert_eq!(source.state().head, through);

    let mut reopened = cluster.signed_node(&keepers, stream, 1).with_activation_scope(scope).unwrap();
    let Role::Writer(reopened_epoch) = reopened.tick(&live(1)).await.unwrap() else { panic!("expected the source to reopen") };
    assert!(reopened_epoch > epoch);
    assert_eq!(reopened.shutdown_writer_inner(Some(hold)).await.unwrap(), Some(release));
    let mut successor = cluster.signed_node(&keepers, stream, 2).with_activation_scope(scope).unwrap();
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(later) if later > reopened_epoch));
    assert_eq!(successor.confirm_released_holding(hold).await.unwrap(), release);
}

#[tokio::test]
async fn signed_holding_handoff_refuses_an_ordinary_hold_and_lease_release() {
    let cluster = Cluster::new();
    let (keepers, stream) = signed_keepers().await;
    let scope = crate::ActivationScope::for_cell(Uuid::new_v4(), "example", Some(Uuid::new_v4())).unwrap();
    let mut source = cluster.signed_node(&keepers, stream, 1).with_activation_scope(scope).unwrap();
    let mut successor = cluster.signed_node(&keepers, stream, 2).with_activation_scope(scope).unwrap();
    source.create().await.unwrap();
    assert!(matches!(source.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    let hold = [41; 16];
    source.hold_journal(hold, next(source.state().head).unwrap(), None).await.unwrap();
    source.shutdown_writer().await.unwrap();
    assert!(matches!(successor.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    assert_eq!(successor.confirm_released_holding(hold).await.unwrap_err().code, "rtdb/writer-handoff-cut");
}

/// Three keepers whose bounds bracket the cluster's true time, each shifted by its own skew.
struct Keepers {
    truth: Arc<AtomicI64>,
    skews: [AtomicI64; 3],
    unreachable: AtomicBool,
}

impl Keepers {
    fn of(cluster: &Cluster) -> Arc<Self> {
        Arc::new(Self { truth: Arc::clone(&cluster.time), skews: Default::default(), unreachable: AtomicBool::new(false) })
    }
}

impl KeeperClock for Keepers {
    fn sample(&self, _: StreamId) -> BoxFuture<'_, Result<KeeperTime>> {
        Box::pin(async move {
            if self.unreachable.load(Ordering::SeqCst) {
                return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/journal-unavailable", "keepers unreachable"));
            }
            let truth = self.truth.load(Ordering::SeqCst);
            let bounds = self.skews.iter().map(|skew| {
                let at = truth + skew.load(Ordering::SeqCst);
                (at - 1, at + 1)
            }).collect();
            Ok(KeeperTime::new(bounds, 2).unwrap())
        })
    }
}

impl Cluster {
    /// A node whose clock reads the cluster's true time plus `skew`, judged by `keepers`.
    fn node_with_skew(&self, n: u8, journal: Arc<dyn Journal>, skew: Arc<AtomicI64>, keepers: Arc<Keepers>) -> MultiDatabase {
        let genesis = crate::fixture_genesis(DATABASE);
        let time = Arc::clone(&self.time);
        MultiDatabase::new(
            MultiOptions { database: DATABASE, stream: genesis.stream_id(), node: ip(n), lease_micros: LEASE, drift_micros: DRIFT },
            journal,
            self.store.clone(),
            self.kms.clone(),
            Arc::new(move || Timestamp(time.load(Ordering::SeqCst) + skew.load(Ordering::SeqCst))),
        )
        .unwrap()
        .with_manifest_budget(rtdb_types::MemoryBudget::new(16 << 20))
        .with_stream_genesis(genesis).unwrap()
        .with_keeper_clock(keepers)
    }
}

#[tokio::test]
async fn a_cold_candidate_replays_history_across_an_abandoned_promise() {
    check_cold_historical_replay(false).await;
}

#[tokio::test]
async fn a_cold_candidate_replays_a_trimmed_checkpoint_across_an_abandoned_promise() {
    check_cold_historical_replay(true).await;
}

async fn check_cold_historical_replay(trimmed: bool) {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1);
    holder.create().await.unwrap();
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let saved = put(1, 1, "before checkpoint");
    let receipt = holder.transact(&saved).await.unwrap();
    if trimmed {
        holder.checkpoint(Vec::new()).await.unwrap();
    }
    let retained = put(2, 2, "retained after checkpoint");
    let retained_receipt = holder.transact(&retained).await.unwrap();
    let lease = holder.state().lease;
    let through = holder.state().head;
    let floor = holder.state().journal_floor;
    assert_eq!(floor > Lsn(1), trimmed);
    let [a, b, offline] = keepers.keepers().try_into().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let mut covered = true;
            for keeper in [a, b, offline] {
                covered &= keepers.keeper_frontiers(keeper, stream).await
                    .is_ok_and(|view| view == (through, through));
            }
            if covered { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    keepers.stop(offline).await.unwrap();
    let history = holder.stream.history.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if history.historical_published_cut(stream).await.is_ok_and(|cut| cut.prefix.floor == floor) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    drop(holder);
    cluster.at(2 * LEASE);

    keepers.partition(SIGNED_PRINCIPALS[1], b);
    let interrupted = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap();
    assert_eq!(interrupted.seal(stream, Epoch(2)).await, Err(JournalError::Unavailable));
    drop(interrupted);
    keepers.stop(a).await.unwrap();
    keepers.restart(a).await.unwrap();

    let mut candidate = cluster.signed_node(&keepers, stream, 3);
    let journal = candidate.stream.history.as_ref().unwrap().clone();
    let cut = journal.historical_published_cut(stream).await.unwrap();
    assert_eq!(cut.highest_observed_promise, Some(Epoch(2)));
    assert_eq!(cut.prefix.head, through);
    assert_eq!(cut.prefix.floor, floor);
    assert_eq!(cut.proof.verified_epoch(journal.anchor()).unwrap(), Epoch(1));
    let (bytes, leaf) = journal.read_historical_record(&cut.proof, through).await.unwrap();
    assert_eq!(leaf.writer_epoch, Epoch(1));
    let entry = candidate.stream.decode_unproven(through, &bytes).await.unwrap();
    assert!(matches!(entry.record, Record::Tx { .. }));
    assert_eq!(candidate.tick(&live(3)).await.unwrap(), Role::Follower);
    assert_eq!(candidate.state().head, through);
    assert_eq!(candidate.state().lease, lease);
    assert_eq!(candidate.state().journal_floor, floor);
    assert_eq!(candidate.state().transactions.tx_status(&saved.key).unwrap().basis, receipt.basis);
    assert_eq!(candidate.state().transactions.tx_status(&retained.key).unwrap().basis, retained_receipt.basis);
    assert!(matches!(candidate.state().records.last(), Some(Record::Tx { .. })));
    assert!(candidate.writer.is_none());
    assert_eq!(candidate.next_deadline(&live(3)), Some(Duration::from_micros(HISTORICAL_RETRY_MICROS as u64)));
}

#[tokio::test]
async fn takeover_refreshes_a_lease_renewed_after_the_candidate_replayed() {
    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1);
    let mut candidate = cluster.signed_node(&keepers, stream, 2);
    holder.create().await.unwrap();
    let Role::Writer(epoch) = holder.tick(&live(1)).await.unwrap() else { panic!("expected holder"); };
    candidate.refresh_projection().await.unwrap();
    let old_until = candidate.state().lease.unwrap().1;
    cluster.at(old_until - 2 * DRIFT);
    holder.renew().await.unwrap();
    let renewal = holder.state().lease.unwrap();
    cluster.at(old_until + DRIFT + 1);

    candidate.promote().await.unwrap();
    assert_eq!(candidate.role(), Role::Follower);
    assert_eq!(candidate.state().lease, Some(renewal));
    assert_eq!(holder.stream.history.as_ref().unwrap().verified_writer_epoch(stream).await.unwrap(), epoch);
    holder.transact(&store_write(1, b"live", Some(b"renewed"))).await.unwrap();
}

#[tokio::test]
async fn cold_takeover_repairs_split_lease_publication_before_fencing() {
    check_split_lease_takeover(false).await;
}

#[tokio::test]
async fn cold_takeover_adopts_the_reachable_acceptance_after_the_publisher_is_lost() {
    check_split_lease_takeover(true).await;
}

async fn check_split_lease_takeover(publisher_lost: bool) {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1);
    holder.create().await.unwrap();
    let Role::Writer(epoch) = holder.tick(&live(1)).await.unwrap() else { panic!("expected holder"); };
    let history = holder.stream.history.as_ref().unwrap().clone();
    let (_, [publisher, lagging, absent]) = keepers.journal(SIGNED_PRINCIPALS[2]).unwrap()
        .verified_authority(stream).await.unwrap();
    let through = holder.state().head;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let a = keepers.keeper_frontiers(publisher, stream).await;
            let b = keepers.keeper_frontiers(lagging, stream).await;
            let c = keepers.keeper_frontiers(absent, stream).await;
            if [a, b, c].into_iter().all(|view| view.is_ok_and(|(_, head)| head == through)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    keepers.stop(absent).await.unwrap();
    keepers.hold_publication(SIGNED_PRINCIPALS[0], lagging, stream, through);
    let old_until = holder.state().lease.unwrap().1;
    cluster.at(old_until - 2 * DRIFT);
    let renewed_until = holder.lease_end();
    assert!(holder.renew().await.is_err());
    let renewed_at = next(through).unwrap();
    assert_eq!(keepers.keeper_frontiers(publisher, stream).await.unwrap(), (renewed_at, renewed_at));
    assert_eq!(keepers.keeper_frontiers(lagging, stream).await.unwrap(), (renewed_at, through));
    drop(holder);

    let mut candidate = cluster.signed_node(&keepers, stream, 2);
    let cut = if publisher_lost {
        keepers.stop(publisher).await.unwrap();
        keepers.restart(absent).await.unwrap();
        assert_eq!(keepers.keeper_frontiers(absent, stream).await.unwrap(), (through, through));
        assert_eq!(candidate.tick(&live(2)).await.unwrap(), Role::Follower);
        assert_eq!(candidate.state().lease, Some((epoch, old_until)));
        assert_eq!(keepers.keeper_frontiers(lagging, stream).await.unwrap(), (renewed_at, through));
        None
    } else {
        cluster.at(old_until + DRIFT + 1);
        assert_eq!(candidate.tick(&live(2)).await.unwrap(), Role::Follower);
        assert_eq!(candidate.state().lease, Some((epoch, renewed_until)));
        assert_eq!(keepers.keeper_frontiers(lagging, stream).await.unwrap(), (renewed_at, renewed_at));
        assert_eq!(history.verified_writer_epoch(stream).await.unwrap(), epoch);
        Some(history.cut(stream, renewed_at).await.unwrap())
    };

    cluster.at(renewed_until + DRIFT + 1);
    assert!(matches!(candidate.tick(&live(2)).await.unwrap(), Role::Writer(later) if later > epoch));
    let after = candidate.transact(&store_write(2, b"after", Some(b"recovered"))).await.unwrap();
    assert!(after.basis.position() > renewed_at.0);
    let recovered = history.cut(stream, renewed_at).await.unwrap();
    if let Some(cut) = cut {
        assert_eq!(recovered.root(), cut.root());
    } else {
        let view = keepers.keeper_frontiers(absent, stream).await.unwrap();
        assert!(view.1 >= renewed_at);
    }
}

#[tokio::test]
async fn a_fast_clock_cannot_take_over_a_live_lease() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let keepers = Keepers::of(&cluster);
    let mut first = cluster.node_with_skew(1, Arc::new(journal.handle(NODE_1_IDENTITY)), Arc::default(), keepers.clone());
    let fast = Arc::new(AtomicI64::new(1_000));
    let mut second = cluster.node_with_skew(2, Arc::new(journal.handle(NODE_2_IDENTITY)), fast.clone(), keepers);
    first.create().await.unwrap();
    assert!(matches!(first.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    first.transact(&put(1, 1, "first")).await.unwrap();

    // Its own clock places the first writer's lease long past, but the keepers do not.
    assert_eq!(second.tick(&live(2)).await.unwrap_err().code, "rtdb/writer-clock-skewed");
    assert_eq!(second.role(), Role::Follower);
    first.transact(&put(2, 2, "still the writer")).await.unwrap();

    fast.store(0, Ordering::SeqCst);
    assert_eq!(second.tick(&live(2)).await.unwrap(), Role::Follower);
}

#[tokio::test]
async fn a_slow_successor_takes_over_only_once_the_keepers_attest_its_clock() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let keepers = Keepers::of(&cluster);
    let mut first = cluster.node_with_skew(1, Arc::new(journal.handle(NODE_1_IDENTITY)), Arc::default(), keepers.clone());
    let slow = Arc::new(AtomicI64::new(-1_000));
    let mut second = cluster.node_with_skew(2, Arc::new(journal.handle(NODE_2_IDENTITY)), slow.clone(), keepers);
    first.create().await.unwrap();
    assert!(matches!(first.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    cluster.at(50);
    let committed = first.transact(&put(1, 1, "committed")).await.unwrap();
    assert_eq!(committed.system_time, Timestamp(50));

    // Well after the first lease, the successor's clock has passed it, yet lags true time beyond the drift bound.
    cluster.at(1_500);
    assert_eq!(second.tick(&live(2)).await.unwrap_err().code, "rtdb/writer-clock-skewed");
    assert_eq!(second.transact(&put(2, 2, "refused")).await.unwrap_err().code, "rtdb/no-writer");

    slow.store(-DRIFT + 2, Ordering::SeqCst);
    assert!(matches!(second.tick(&live(2)).await.unwrap(), Role::Writer(_)));
    let next = second.transact(&put(3, 3, "next")).await.unwrap();
    assert!(next.system_time > committed.system_time);
    assert!(next.system_time.0 >= 1_500 - DRIFT);
}

#[tokio::test]
async fn a_writer_whose_clock_drifts_is_withdrawn_at_its_next_renewal() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let keepers = Keepers::of(&cluster);
    let skew = Arc::new(AtomicI64::new(0));
    let mut writer = cluster.node_with_skew(1, Arc::new(journal.handle(NODE_1_IDENTITY)), skew.clone(), keepers.clone());
    writer.create().await.unwrap();
    assert!(matches!(writer.tick(&live(1)).await.unwrap(), Role::Writer(_)));

    // Renewal is unchanged while the keepers attest the clock.
    cluster.at(70);
    assert!(matches!(writer.tick(&live(1)).await.unwrap(), Role::Writer(_)));
    assert_eq!(writer.writer.as_ref().unwrap().lease.until, 170);

    // Unreachable keepers leave the current lease to lapse unrenewed.
    keepers.unreachable.store(true, Ordering::SeqCst);
    cluster.at(130);
    assert_eq!(writer.tick(&live(1)).await.unwrap_err().code, "rtdb/journal-unavailable");
    assert!(matches!(writer.role(), Role::Writer(_)));
    writer.transact(&put(1, 1, "under the current lease")).await.unwrap();
    keepers.unreachable.store(false, Ordering::SeqCst);

    skew.store(-30, Ordering::SeqCst);
    cluster.at(150);
    assert_eq!(writer.tick(&live(1)).await.unwrap_err().code, "rtdb/writer-clock-skewed");
    assert_eq!(writer.role(), Role::Follower);
    assert_eq!(writer.transact(&put(2, 2, "refused")).await.unwrap_err().code, "rtdb/no-writer");
}

#[tokio::test]
async fn a_cold_writer_samples_the_keepers_only_to_renew_and_is_withdrawn_when_they_refute_its_clock() {
    let journal = MemoryJournal::default();
    let cluster = Cluster::new();
    let memory = MemoryBudget::new(32 << 20);
    let mut writer = checkpoint_writer(&cluster, Arc::new(journal.handle(NODE_1_IDENTITY))).await
        .with_sql_checkpoints(Arc::clone(&memory));
    writer.transact(&put(1, 1, "before checkpoint")).await.unwrap();
    writer.checkpoint_retained_suffix(1).await.unwrap().unwrap();
    writer.shutdown_writer().await.unwrap();

    let keepers = Keepers::of(&cluster);
    let skew = Arc::new(AtomicI64::new(0));
    let mut successor = cluster.node_with_skew(2, Arc::new(journal.handle(NODE_2_IDENTITY)), skew.clone(), keepers.clone())
        .with_sql_checkpoints(memory);
    let Role::Writer(epoch) = successor.tick(&live(2)).await.unwrap() else { panic!("expected a cold writer"); };
    assert!(successor.needs_cold_recovery());

    keepers.unreachable.store(true, Ordering::SeqCst);
    cluster.at(10);
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(epoch));
    cluster.at(70);
    assert_eq!(successor.tick(&live(2)).await.unwrap_err().code, "rtdb/journal-unavailable");
    assert_eq!(successor.role(), Role::Writer(epoch));
    keepers.unreachable.store(false, Ordering::SeqCst);
    assert_eq!(successor.tick(&live(2)).await.unwrap(), Role::Writer(epoch));

    skew.store(-30, Ordering::SeqCst);
    cluster.at(150);
    assert_eq!(successor.tick(&live(2)).await.unwrap_err().code, "rtdb/writer-clock-skewed");
    assert_eq!(successor.role(), Role::Follower);
}

#[tokio::test]
async fn ordered_writer_grants_advance_rtdb_after_an_abandoned_legacy_promise() {
    let (mut keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1);
    holder.create().await.unwrap();
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let saved = put(1, 1, "before abandoned promise");
    let receipt = holder.transact(&saved).await.unwrap();
    let through = holder.state().head;
    let [a, b, offline] = keepers.keepers().try_into().unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let mut settled = true;
            for keeper in [a, b, offline] {
                settled &= keepers.keeper_frontiers(keeper, stream).await.is_ok_and(|frontier| frontier == (through, through));
            }
            if settled { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    drop(holder);
    cluster.at(2 * LEASE);
    keepers.stop(offline).await.unwrap();
    keepers.partition(SIGNED_PRINCIPALS[1], b);
    let orphan = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap();
    assert_eq!(orphan.seal(stream, Epoch(2)).await, Err(JournalError::Unavailable));
    drop(orphan);
    keepers.stop(a).await.unwrap();
    keepers.restart(a).await.unwrap();

    let mut successor = cluster.signed_node(&keepers, stream, 3).with_ordered_writer_grants();
    assert_eq!(successor.tick(&live(3)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(successor.tx_status(&saved.key).await.unwrap().basis, receipt.basis);
    let request = put(2, 2, "new logical writer");
    let new_receipt = successor.transact(&request).await.unwrap();
    let old_until = successor.state().lease.unwrap().1;
    cluster.at(old_until - LEASE / 4);
    assert_eq!(successor.tick(&live(3)).await.unwrap(), Role::Writer(Epoch(2)));
    assert!(successor.state().lease.unwrap().1 > old_until);
    let mut follower = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    assert_eq!(follower.tick(&live(3)).await.unwrap(), Role::Follower);
    assert_eq!(follower.state().transactions.tx_status(&request.key).unwrap().basis, new_receipt.basis);
}

#[tokio::test]
async fn an_expired_funded_writer_keeps_its_identity_for_an_enrolled_takeover() {
    use rtdb_stream_journal::WriterRoster;

    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut primary = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    let mut standby = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
    primary.create().await.unwrap();
    assert_eq!(primary.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let receipt = primary.transact(&put(1, 1, "original writer")).await.unwrap();
    let first_actor = primary.ordered_writer_actor().unwrap();
    let roster = WriterRoster::new(first_actor, standby.ordered_writer_actor().unwrap(), [7; 32], [8; 32]).unwrap();
    primary.order_writer_roster(11, roster).await.unwrap();
    primary.order_writer_roster(11, roster).await.unwrap();

    cluster.at(2 * LEASE);
    assert_eq!(primary.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(primary.ordered_writer_actor(), Some(first_actor));
    assert_eq!(standby.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(standby.tx_status(&put(1, 1, "original writer").key).await.unwrap().basis, receipt.basis);
    let next = standby.transact(&put(2, 2, "funded standby")).await.unwrap();
    assert!(next.system_time > receipt.system_time);
}

#[tokio::test]
async fn a_funded_standby_writes_while_both_control_planes_are_unavailable() {
    use rtdb_stream_journal::{WriterRoster, funding_identity};

    struct Activation(Arc<std::sync::atomic::AtomicBool>);
    impl crate::ServingAuthority for Activation {
        fn acquire(&self) -> rtdb_stream_journal::BoxFuture<'_, Result<crate::ServingPermit>> {
            Box::pin(async {
                if self.0.load(Ordering::SeqCst) {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "test/activation-offline", "Activation unavailable"));
                }
                crate::ServingPermit::bounded(Duration::ZERO, Duration::from_secs(30), Arc::new(|| Some(Duration::ZERO)))
            })
        }
    }

    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let activation_offline = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let activation = Arc::new(Activation(activation_offline.clone()));
    let mut primary = cluster.signed_node(&keepers, stream, 1)
        .with_ordered_writer_grants().with_serving_authority(activation.clone());
    let standby = cluster.signed_node(&keepers, stream, 2)
        .with_ordered_writer_grants().with_serving_authority(activation.clone());
    let outsider = cluster.signed_node(&keepers, stream, 3)
        .with_ordered_writer_grants().with_serving_authority(activation);
    primary.create().await.unwrap();
    assert_eq!(primary.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let payload = put(1, 1, "original writer");
    let receipt = primary.transact(&payload).await.unwrap();
    let funding = [7; 32];
    let roster = WriterRoster::new(
        primary.ordered_writer_actor().unwrap(), standby.ordered_writer_actor().unwrap(), funding,
        funding_identity(&Identity::from_static(SIGNED_PRINCIPALS[2])),
    ).unwrap();
    primary.order_writer_roster(11, roster).await.unwrap();
    let mut primary = primary.with_funded_application_writer(funding).await.unwrap();
    let mut standby = standby.with_funded_application_writer(funding).await.unwrap();
    assert!(outsider.with_funded_application_writer(funding).await.is_err());

    activation_offline.store(true, Ordering::SeqCst);
    let directory_offline = crate::placement::Assigned { preferred: None, known: false };
    cluster.at(2 * DRIFT + 1);
    assert_eq!(standby.tick(&directory_offline).await.unwrap(), Role::Follower);
    let first_expiry = primary.state().lease.unwrap().1;
    cluster.at(first_expiry - LEASE / 4);
    assert_eq!(primary.tick(&directory_offline).await.unwrap(), Role::Writer(Epoch(1)));
    assert!(primary.state().lease.unwrap().1 > first_expiry);
    let continued = put(2, 2, "incumbent during outage");
    let in_outage = primary.transact(&continued).await.unwrap();
    assert!(primary.order_writer_roster(12, roster).await.is_err());
    drop(primary);

    cluster.at(2 * LEASE);
    assert_eq!(standby.tick(&directory_offline).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(standby.tx_status(&payload.key).await.unwrap().basis, receipt.basis);
    assert_eq!(standby.tx_status(&continued.key).await.unwrap().basis, in_outage.basis);
    let successor = standby.transact(&put(3, 3, "standby during outage")).await.unwrap();
    assert!(successor.system_time > in_outage.system_time);

    let closer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    closer.close_for(stream, None, [9; 32]).await.unwrap();
    assert!(standby.transact(&put(4, 4, "after permanent close")).await.is_err());
    assert_eq!(standby.fresh_view().await.err().unwrap().code, "rtdb/deployment-retired");
}

#[tokio::test]
async fn funded_writer_recovers_a_lost_reply_under_its_current_grant() {
    use rtdb_stream_journal::WriterRoster;

    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut primary = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    let standby = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
    primary.create().await.unwrap();
    assert_eq!(primary.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let funding = [7; 32];
    let roster = WriterRoster::new(primary.ordered_writer_actor().unwrap(), standby.ordered_writer_actor().unwrap(),
        funding, [8; 32]).unwrap();
    primary.order_writer_roster(11, roster).await.unwrap();
    let mut primary = primary.with_funded_application_writer(funding).await.unwrap();
    let faults = Arc::new(FaultJournal::new(primary.stream.history.as_ref().unwrap().clone()));
    primary.stream.replace_test_journal(faults.clone());
    let database = Arc::new(Mutex::new(primary));
    let pipeline = WritePipeline::start(database.clone());

    let request = put(1, 1, "committed without a reply");
    faults.inject(Call::Append, Fault::DropReply);
    assert!(pipeline.transact(request.clone()).await.is_err());
    let replayed = pipeline.transact(request).await.unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.outcome, Outcome::Then);
    let next = pipeline.transact(put(2, 2, "same writer grant")).await.unwrap();
    assert_eq!(next.basis.position(), replayed.basis.position() + 1);
    assert_eq!(database.lock().await.role(), Role::Writer(Epoch(1)));
    pipeline.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_removed_funded_candidate_cannot_stabilize_an_unpublished_tail_during_an_outage() {
    assert_funded_candidate_leaves_unpublished_tail(false).await;
}

#[tokio::test]
async fn a_funded_candidate_cannot_stabilize_an_unpublished_tail_while_the_incumbent_holds_its_lease() {
    assert_funded_candidate_leaves_unpublished_tail(true).await;
}

async fn assert_funded_candidate_leaves_unpublished_tail(keep_candidate: bool) {
    use rtdb_stream_journal::WriterRoster;

    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut primary = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    let candidate = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
    let replacement = cluster.signed_node(&keepers, stream, 3).with_ordered_writer_grants();
    primary.create().await.unwrap();
    assert_eq!(primary.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    primary.transact(&put(1, 1, "published")).await.unwrap();
    let incumbent = primary.ordered_writer_actor().unwrap();
    let funding = [7; 32];
    let roster = WriterRoster::new(incumbent, candidate.ordered_writer_actor().unwrap(), funding, [8; 32]).unwrap();
    primary.order_writer_roster(11, roster).await.unwrap();
    let mut candidate = candidate.with_funded_application_writer(funding).await.unwrap();
    if !keep_candidate {
        let next = WriterRoster::new(incumbent, replacement.ordered_writer_actor().unwrap(), [9; 32], [8; 32]).unwrap();
        primary.order_writer_roster(12, next).await.unwrap();
    }

    let through = primary.state().head;
    let governing = keepers.keepers();
    for keeper in &governing {
        keepers.hold_publication(SIGNED_PRINCIPALS[0], *keeper, stream, through);
    }
    let pending = tokio::spawn(async move { primary.transact(&put(2, 2, "accepted")).await });
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let mut matching = 0;
            for keeper in &governing {
                if keepers.keeper_frontiers(*keeper, stream).await.is_ok_and(|(tail, head)| tail > through && head == through) {
                    matching += 1;
                }
            }
            if matching >= 2 { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();

    if !keep_candidate {
        cluster.at(2 * LEASE);
    }
    let observer = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[2]).unwrap();
    assert!(matches!(observer.historical_published_cut(stream).await, Err(JournalError::Unavailable)));
    let before = observer.historical_read_cut(stream).await.unwrap();
    let directory_offline = crate::placement::Assigned { preferred: None, known: false };
    assert_eq!(candidate.tick(&directory_offline).await.unwrap(), Role::Follower);
    let after = observer.historical_read_cut(stream).await.unwrap();
    assert_eq!(before.highest_observed_promise, after.highest_observed_promise);
    assert_eq!(after.prefix.head, through);
    pending.abort();
}

#[tokio::test]
async fn ordered_writer_grants_keep_a_renewed_incumbent_live_after_a_refused_takeover() {
    use rtdb_stream_journal::{GrantChange, GrantOutcome};

    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    holder.create().await.unwrap();
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let first_until = holder.state().lease.unwrap().1;
    cluster.at(first_until - LEASE / 4);
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let renewed_until = holder.state().lease.unwrap().1;
    let after_old_lease = first_until + DRIFT + 1;
    assert!(renewed_until > after_old_lease);
    cluster.at(after_old_lease);

    let contender = StreamJournal::for_cluster(&keepers, SIGNED_PRINCIPALS[1]).unwrap();
    let cut = contender.stabilize_writer_grant(stream).await.unwrap();
    let change = GrantChange::Acquire { elapsed: after_old_lease, expires: renewed_until + LEASE, handoff: None };
    assert_eq!(contender.change_writer_grant(&cut, 42, change).await.unwrap(), GrantOutcome::Changed);
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    assert_eq!(holder.transact(&put(1, 1, "incumbent resumed")).await.unwrap().outcome, Outcome::Then);
}

#[tokio::test]
async fn ordered_writer_grants_only_let_the_named_rtdb_candidate_claim_a_release() {
    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    let mut target = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants().with_ordered_writer_handoff(14);
    let mut other = cluster.signed_node(&keepers, stream, 3).with_ordered_writer_grants().with_ordered_writer_handoff(14);
    holder.create().await.unwrap();
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let original = put(1, 1, "handed off");
    let receipt = holder.transact(&original).await.unwrap();
    holder.release_ordered_writer_to(target.ordered_writer_actor().unwrap(), 14).await.unwrap();
    cluster.at(2 * LEASE);
    assert_eq!(other.tick(&live(3)).await.unwrap(), Role::Follower);
    assert_eq!(target.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_eq!(target.tx_status(&original.key).await.unwrap().basis, receipt.basis);
}

#[tokio::test]
async fn an_expired_commissioning_writer_keeps_its_proposer_and_yields_to_the_enrolled_standby() {
    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut primary = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    let mut standby = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
    primary.create().await.unwrap();
    assert_eq!(primary.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let first = primary.ordered_writer_actor().unwrap();
    let second = standby.ordered_writer_actor().unwrap();
    primary.pin_commissioning_proposer(first).unwrap();
    standby.pin_commissioning_proposer(second).unwrap();

    cluster.at(2 * LEASE);
    assert_eq!(primary.tick(&live(1)).await.unwrap(), Role::Follower);
    assert_eq!(primary.ordered_writer_actor(), Some(first));
    assert_eq!(standby.tick(&live(2)).await.unwrap(), Role::Writer(Epoch(2)));
    let roster = rtdb_stream_journal::WriterRoster::new(first, second, [8; 32], [9; 32]).unwrap();
    standby.order_writer_roster(130, roster).await.unwrap();
    let grant = standby.stream.history.as_ref().unwrap().verified_writer_grant(stream).await.unwrap().unwrap();
    assert_eq!(grant.roster, Some(roster));
    assert_eq!(grant.holder, Some(second));
}

#[tokio::test]
async fn ordered_writer_grants_can_reacquire_with_a_new_proposer_after_expiry() {
    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    holder.create().await.unwrap();
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));
    let first = holder.ordered_writer_actor().unwrap();
    cluster.at(2 * LEASE);
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(2)));
    assert_ne!(holder.ordered_writer_actor().unwrap(), first);
    assert_eq!(holder.transact(&put(1, 1, "fresh proposer")).await.unwrap().outcome, Outcome::Then);
}

#[tokio::test]
async fn ordered_writer_grants_follower_batches_historical_replay_and_reuses_verified_cut() {
    let (keepers, stream) = signed_keepers().await;
    let cluster = Cluster::new();
    let mut holder = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
    holder.create().await.unwrap();
    assert_eq!(holder.tick(&live(1)).await.unwrap(), Role::Writer(Epoch(1)));

    let mut last_receipt = None;
    for i in 1..=40u8 {
        last_receipt = Some(holder.transact(&put(i, i64::from(i), &format!("row-{i}"))).await.unwrap());
    }
    let last_basis = last_receipt.unwrap().basis;

    let mut follower = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
    let (index1, gen1) = follower.fresh_view().await.unwrap();
    assert_eq!(index1.head().basis, last_basis);

    let (index2, gen2) = follower.fresh_view().await.unwrap();
    assert_eq!(index2.head().basis, last_basis);
    assert_eq!(gen1, gen2);

    let after = holder.transact(&put(41, 41, "after-fast-path")).await.unwrap();
    let (index3, _) = follower.fresh_view().await.unwrap();
    assert_eq!(index3.head().basis, after.basis);
}
