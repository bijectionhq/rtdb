//! The coordinator's side of a cross-shard transaction (SHARD-v1 §6.3): a shard writer that admitted a request writing
//! rows on other shards takes a slot on each, decides reading every other shard at `v − 1`, splits the decision into
//! shares, and settles it; a refused decision, a fenced coordinator and a reseated home each void every slot.

use std::{collections::BTreeMap, sync::Mutex};

use rtdb_format::log_record::shard::ShardOutcome;
use rtdb_tx::transact::Row;
use rtdb_value::id::PlacementClass;

use super::*;

/// Every test writer's read side, by shard: what a coordinator reads the other shards through.
#[derive(Default)]
struct Registry(Mutex<BTreeMap<ShardId, ShardReader>>);

impl PeerReads for Registry {
    fn peer(&self, shard: ShardId) -> Option<ShardReader> { self.0.lock().unwrap().get(&shard).cloned() }
}

impl Registry {
    fn join(self: &Arc<Self>, writer: &mut ShardWriter) {
        self.0.lock().unwrap().insert(writer.shard(), writer.reader());
        writer.read_peers(Arc::clone(self) as Arc<dyn PeerReads>);
    }
}

fn orders() -> TableRef { TableRef::new("public", "orders") }

/// A database of `shards` shards, each owning a quarter above home's first (home keeps the rest), with `orders` placed
/// by `_id`, and a writer of each shard reading the others, every one caught up on the declaration.
async fn placed(shards: u32, port: impl Fn(&Database, ShardId) -> Arc<dyn ShardPort>, claims: Arc<dyn ClaimOpener>)
    -> (Database, Vec<ShardWriter>)
{
    let database = Database::new();
    for (shard, first) in [(1, 0x40), (2, 0x80), (3, 0xc0)].into_iter().take(usize::try_from(shards - 1).unwrap()) {
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
    }
    let registry = Arc::new(Registry::default());
    let mut writers = Vec::new();
    for shard in 0..shards {
        let epoch = if shard == 0 { HOME_EPOCH.0 } else { 1 };
        let mut writer = database.writer_claiming(ShardId(shard), epoch, port(&database, ShardId(shard)), Arc::clone(&claims)).await;
        registry.join(&mut writer);
        writers.push(writer);
    }
    let declare = Transact {
        ops: vec![Op::Declare { table: orders(), change: rtdb_tx::transact::Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }],
        ..delete(b"declare", Place::Home)
    };
    writers[0].transact(&[declare]).await.remove(0).unwrap();
    for writer in &mut writers[1..] {
        writer.catch_up().await.unwrap();
    }
    (database, writers)
}

fn home_port(database: &Database, _: ShardId) -> Arc<dyn ShardPort> { Arc::clone(&database.home) as Arc<dyn ShardPort> }

/// An `orders` id whose place `shard` owns, by `writer`'s placement map.
fn id_on(writer: &ShardWriter, shard: ShardId) -> i64 {
    let head = writer.head();
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    (0..).find(|id| head.meta.shard_placement().owner(head.snapshot.lineage_keys().place_of(&class, &EntityId::Integer(*id))).shard == shard)
        .unwrap()
}

/// A put of `ids` into `orders`, anchored at `anchor`.
fn put(key: &[u8], anchor: Place, ids: &[i64]) -> Transact {
    Transact {
        ops: vec![Op::Put {
            table: orders(), if_absent: false,
            rows: ids.iter().map(|id| Row {
                id: EntityId::Integer(*id), valid: None, cells: Default::default(), custody_group: None, protected_columns: Vec::new(),
                custody_payload: None,
            }).collect(),
        }],
        ..delete(key, anchor)
    }
}

/// The cross-shard records home's log holds, as `(stream, version, record)`.
fn cross_frames(log: &MemoryHomeLog) -> Vec<(u32, Version, ShardRecord)> {
    log.frames().into_iter().filter_map(|(lsn, frame)| {
        let (stream, at) = (frame.coordinates.stream.ordinal(), frame.version(lsn).unwrap());
        match frame.record {
            Record::Shard(record @ (ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. })) => {
                Some((stream, at, record))
            }
            _ => None,
        }
    }).collect()
}

/// The streams holding a `Slot` at `slot`, an `Apply` of it and a `Void` of it, each sorted.
fn streams_of(log: &MemoryHomeLog, slot: u64) -> (Vec<u32>, Vec<u32>, Vec<u32>) {
    let (mut slots, mut applies, mut voids) = (Vec::new(), Vec::new(), Vec::new());
    for (stream, _, record) in cross_frames(log) {
        match record {
            ShardRecord::Slot { slot: at, .. } if at == slot => slots.push(stream),
            ShardRecord::Apply { slot: at, .. } if at == slot => applies.push(stream),
            ShardRecord::Void { slot: at } if at == slot => voids.push(stream),
            _ => {}
        }
    }
    [&mut slots, &mut applies, &mut voids].into_iter().for_each(|streams| streams.sort_unstable());
    (slots, applies, voids)
}

/// The first slot home's log holds.
fn first_slot(log: &MemoryHomeLog) -> u64 {
    cross_frames(log).into_iter().find_map(|(_, _, record)| match record {
        ShardRecord::Slot { slot, .. } => Some(slot),
        _ => None,
    }).expect("a slot was opened")
}

async fn written(writer: &ShardWriter, id: i64) -> bool {
    let memory = MemoryBudget::new(1 << 20);
    let events = writer.read_point(&orders(), &EntityId::Integer(id), None, &memory).await.unwrap();
    events.iter().any(|event| matches!(event.operation, rtdb_format::data::StoredOperation::Put(_)))
}

/// Commits a put of one row on each of `shards` shards, coordinated by `coordinator`, and checks each participant
/// folded exactly its own row at the slot's version.
async fn commits_across(shards: u32, coordinator: usize) {
    let (database, mut writers) = placed(shards, home_port, Arc::new(NoClaims)).await;
    let ids: Vec<i64> = (0..shards).map(|shard| id_on(&writers[coordinator], ShardId(shard))).collect();
    let anchor = Place::At({
        let head = writers[coordinator].head();
        let class = PlacementClass::PlaceBy { column: "_id".into() };
        match head.snapshot.lineage_keys().place_of(&class, &EntityId::Integer(ids[coordinator])) {
            Place::At(prefix) => prefix,
            Place::Home => panic!("a placed row lies at a place"),
        }
    });
    let receipt = writers[coordinator].transact(&[put(b"across", anchor, &ids)]).await.remove(0)
        .unwrap_or_else(|error| panic!("N = {shards}: {error:?}"));
    let slot = receipt.basis.position();
    assert_eq!(first_slot(&database.log), slot, "N = {shards}: the receipt is the slot's version, the transaction's serialization point");

    let every: Vec<u32> = (0..shards).collect();
    let (slots, applies, voids) = streams_of(&database.log, slot);
    assert_eq!(slots, every, "N = {shards}: every participant's stream holds the Slot");
    assert_eq!(applies, every, "N = {shards}: every participant applies its share");
    assert!(voids.is_empty(), "N = {shards}: nothing is voided");
    let settles: Vec<ShardOutcome> = cross_frames(&database.log).into_iter().filter_map(|(stream, at, record)| match record {
        ShardRecord::Settle { slot: settled, outcome, .. } if settled == slot => {
            assert_eq!(stream, u32::try_from(coordinator).unwrap(), "the coordinator's stream holds the Settle");
            assert_eq!(at, Version(slot + 1), "at v + 1");
            Some(outcome)
        }
        _ => None,
    }).collect();
    assert_eq!(settles, vec![ShardOutcome::Committed]);

    for (shard, writer) in writers.iter_mut().enumerate() {
        writer.catch_up().await.unwrap();
        for (owner, id) in ids.iter().enumerate() {
            if owner == shard {
                assert!(written(writer, *id).await, "N = {shards}: shard {shard} folded its own row of the transaction");
            }
        }
        assert!(database.home.completeness(ShardId(u32::try_from(shard).unwrap()), Version(slot)).await.unwrap(),
            "N = {shards}: shard {shard} is complete through the slot once its ending landed");
    }
    // Every shard goes on writing its own places above the slot.
    let next = writers[coordinator].transact(&[put(b"after", anchor, &ids[coordinator..=coordinator])]).await.remove(0).unwrap();
    assert!(next.basis.position() > slot + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_put_on_two_shards_commits_as_one_cross_shard_transaction() {
    tokio::time::timeout(std::time::Duration::from_secs(30), commits_across(2, 1)).await.expect("the transaction commits in time");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_put_on_four_shards_commits_as_one_cross_shard_transaction() {
    tokio::time::timeout(std::time::Duration::from_secs(30), commits_across(4, 2)).await.expect("the transaction commits in time");
}

/// A decision that refuses settles its slot refused: home voids it on every participant, and no row is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_cross_shard_decision_aborts_through_a_void_on_every_participant() {
    let (database, mut writers) = placed(2, home_port, Arc::new(NoClaims)).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    // The guard's claim no verifier opens: the decision refuses.
    let refused = Transact {
        guards: vec![rtdb_tx::transact::Guard::Unchanged(Claim::from_bytes(vec![7]))],
        ..put(b"refused", ONE, &ids)
    };
    let reply = writers[1].transact(&[refused]).await.remove(0);
    assert!(reply.as_ref().is_err() || matches!(reply.as_ref().unwrap().outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. }),
        "{reply:?}");
    let slot = first_slot(&database.log);
    assert_eq!(database.home.slot_end(Version(slot)).await.unwrap(), SlotEnd::Voided);
    let (slots, applies, voids) = streams_of(&database.log, slot);
    assert_eq!(slots, vec![0, 1]);
    assert!(applies.is_empty(), "a refused slot applies nothing");
    assert_eq!(voids, vec![0, 1], "every participant voids its slot");
    assert!(cross_frames(&database.log).iter().any(|(stream, at, record)| *stream == 1 && *at == Version(slot + 1)
        && matches!(record, ShardRecord::Settle { outcome: ShardOutcome::Refused, .. })), "the coordinator settles it refused");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(!written(&writers[0], ids[0]).await && !written(&writers[1], ids[1]).await);
    // Both shards go on at once: neither waits on the voided slot.
    writers[0].transact(&[put(b"home", Place::Home, &ids[..1])]).await.remove(0).unwrap();
    writers[1].transact(&[put(b"one", ONE, &ids[1..])]).await.remove(0).unwrap();
}

/// What a port does to home just before it submits a coordinator's `Settle`.
#[derive(Clone, Copy)]
enum Interpose {
    /// Home fences the coordinator's epoch (O-M2): its installed end holds no `Settle`.
    Fence,
    /// Home is reseated from its log, which holds no `Settle`, and the old home is dropped from the port.
    Reseat,
}

/// Home's port that interposes once, before the first `Settle` it submits.
struct Interposed {
    home: Mutex<Arc<Home>>,
    log: Arc<MemoryHomeLog>,
    interpose: Interpose,
    armed: std::sync::atomic::AtomicBool,
}

impl Interposed {
    fn home(&self) -> Arc<Home> { Arc::clone(&self.home.lock().unwrap()) }
}

#[async_trait::async_trait]
impl ShardPort for Interposed {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.home().grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let settle = batch.frames.iter().any(|frame| matches!(frame.record, Record::Shard(ShardRecord::Settle { .. })));
        if settle && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            match self.interpose {
                Interpose::Fence => { self.home().fence(batch.shard).await?; }
                Interpose::Reseat => {
                    let reseated = reseat_in_memory_home(&self.home(), &self.log, FoldMeta::new([1; 16]))?;
                    *self.home.lock().unwrap() = reseated;
                }
            }
        }
        self.home().submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.home().forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: Epoch) -> Result<StreamRound> {
        self.home().stream_round(shard, epoch, home_epoch).await
    }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.home().completeness(shard, through).await }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: Epoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.home().reopen(shard, epoch, home_epoch, after, owed).await
    }

    async fn grant_slot(&self, ask: SlotAsk) -> Result<Granted> { self.home().grant_slot(ask).await }

    async fn slot_durable(&self, slot: Version) -> Result<()> { self.home().slot_durable(slot).await }

    async fn slot_end(&self, slot: Version) -> Result<SlotEnd> { self.home().slot_end(slot).await }
}

/// A database of two shards whose shard 1 coordinates through a port interposing `interpose` before its `Settle`.
async fn interposed(interpose: Interpose) -> (Database, Vec<ShardWriter>, Arc<Interposed>) {
    let ports: Arc<Mutex<Option<Arc<Interposed>>>> = Arc::default();
    let made = Arc::clone(&ports);
    let (database, writers) = placed(2, move |database, shard| {
        if shard == ShardId::HOME {
            return home_port(database, shard);
        }
        let port = Arc::new(Interposed {
            home: Mutex::new(Arc::clone(&database.home)), log: Arc::clone(&database.log), interpose,
            armed: std::sync::atomic::AtomicBool::new(true),
        });
        *made.lock().unwrap() = Some(Arc::clone(&port));
        port
    }, Arc::new(NoClaims)).await;
    let port = ports.lock().unwrap().take().unwrap();
    (database, writers, port)
}

/// O-M2: a coordinator fenced after every `Slot` landed and before its `Settle` loses the slot, which its fence voids
/// on every participant; its `Settle` is refused definitely and the request is answered `Stale`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coordinator_fenced_mid_flight_voids_its_slot_on_every_participant_and_answers_stale() {
    let (database, mut writers, _) = interposed(Interpose::Fence).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    let reply = writers[1].transact(&[put(b"fenced", ONE, &ids)]).await.remove(0);
    let error = reply.expect_err("a fenced coordinator's transaction does not commit");
    assert!(is_stale(&error), "{error:?}");
    let slot = first_slot(&database.log);
    assert_eq!(database.home.slot_end(Version(slot)).await.unwrap(), SlotEnd::Voided);
    let (slots, applies, voids) = streams_of(&database.log, slot);
    assert_eq!(slots, vec![0, 1]);
    assert!(applies.is_empty());
    assert_eq!(voids, vec![0, 1], "the fence voids the slot on every participant");
    assert!(!cross_frames(&database.log).iter().any(|(_, _, record)| matches!(record, ShardRecord::Settle { slot: settled, .. } if *settled == slot)),
        "no Settle of the fenced epoch lands");
    writers[0].catch_up().await.unwrap();
    assert!(!written(&writers[0], ids[0]).await, "home applied nothing of the voided slot");
    writers[0].transact(&[put(b"home", Place::Home, &ids[..1])]).await.remove(0).unwrap();
}

/// A home reseated while a slot is open is its installed end (O-M2): its log holds no `Settle`, so the slot is voided,
/// and the coordinator's `Settle` under the old home's epoch is refused. A readmission, if any, commits at a later slot
/// and writes each row once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_home_reseated_with_an_open_slot_voids_it_and_the_transaction_commits_at_most_once_later() {
    let (database, mut writers, port) = interposed(Interpose::Reseat).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    let reply = writers[1].transact(&[put(b"reseated", ONE, &ids)]).await.remove(0);
    let slot = first_slot(&database.log);
    let reseated = port.home();
    assert!(!Arc::ptr_eq(&reseated, &database.home), "home was reseated mid-flight");
    assert_eq!(reseated.slot_end(Version(slot)).await.unwrap(), SlotEnd::Voided, "the reseated home voids the slot its log holds no Settle for");
    let (_, applies, _) = streams_of(&database.log, slot);
    assert!(applies.is_empty(), "the voided slot applies nothing");
    match reply {
        Err(error) => assert!(is_stale(&error), "{error:?}"),
        Ok(receipt) => {
            assert!(receipt.basis.position() > slot + 1, "a readmission commits at a later slot");
            let (_, applies, _) = streams_of(&database.log, receipt.basis.position());
            assert_eq!(applies, vec![0, 1], "and applies each share once");
        }
    }
    // A participant's grant from the reseated home ships the Void it owes.
    let granted = reseated.grant(ask(ShardId::HOME, reseated.home_epoch().0, reseated.home_epoch())).await.unwrap();
    assert!(granted.stream.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Void { slot: at }) if *at == slot))
        || streams_of(&database.log, slot).2.contains(&0), "home's own stream ends the voided slot");
    assert!(reseated.complete_through(ShardId::HOME, Version(slot)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_shard_batches_feed_census_moments_from_shared_keeper_commit_time() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let keeper_clock = Arc::new(AtomicI64::new(50_000));
    let clock_reader = Arc::clone(&keeper_clock);
    let log = Arc::new(MemoryHomeLog::witnessed_by(logkeeper_contract::Lsn(1), Arc::new(move || Timestamp(clock_reader.load(Ordering::SeqCst)))));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_tx::replay::StreamMap::NEVER_SPLIT, HOME_EPOCH, Version(0),
        FoldMeta::new([1; 16]));
    let database = Database { home, log, store: Arc::new(MemoryStore::default()) };
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let registry = Arc::new(Registry::default());
    let mut writers = Vec::new();
    for (shard, epoch) in [(ShardId::HOME, HOME_EPOCH.0), (ShardId(1), 1)] {
        let mut writer = database.writer_claiming(shard, epoch, home_port(&database, shard), Arc::new(NoClaims)).await;
        registry.join(&mut writer);
        writers.push(writer);
    }
    let declare = Transact {
        ops: vec![Op::Declare { table: orders(), change: rtdb_tx::transact::Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }],
        ..delete(b"declare", Place::Home)
    };
    writers[0].transact(&[declare]).await.remove(0).unwrap();
    writers[1].catch_up().await.unwrap();

    let ids1 = [id_on(&writers[0], ShardId::HOME), id_on(&writers[0], ShardId(1))];
    let r1 = writers[0].transact(&[put(b"x1", Place::Home, &ids1)]).await.remove(0).unwrap();
    writers[1].catch_up().await.unwrap();
    assert_ne!(r1.system_time, Timestamp(50_000), "keeper commit_ts differs from local system_time");
    assert_eq!(writers[0].head().meta.census_fold().moment_time(), Timestamp(50_000));
    assert_eq!(writers[1].head().meta.census_fold().moment_time(), Timestamp(50_000));

    keeper_clock.store(80_000, Ordering::SeqCst);
    let ids2 = [
        (ids1[0] + 1..).find(|id| writers[0].head().meta.shard_placement().owner(
            writers[0].head().snapshot.lineage_keys().place_of(&PlacementClass::PlaceBy { column: "_id".into() }, &EntityId::Integer(*id)),
        ).shard == ShardId::HOME).unwrap(),
        (ids1[1] + 1..).find(|id| writers[0].head().meta.shard_placement().owner(
            writers[0].head().snapshot.lineage_keys().place_of(&PlacementClass::PlaceBy { column: "_id".into() }, &EntityId::Integer(*id)),
        ).shard == ShardId(1)).unwrap(),
    ];
    writers[0].transact(&[put(b"x2", Place::Home, &ids2)]).await.remove(0).unwrap();
    writers[1].catch_up().await.unwrap();
    assert_eq!(writers[0].head().meta.census_fold().moment_time(), Timestamp(80_000));
    assert_eq!(writers[1].head().meta.census_fold().moment_time(), Timestamp(80_000));

    let mut merged = rtdb_fold_persisted::census::Aggregate::empty(writers[0].head().meta.census_register().clone());
    merged.merge(writers[0].head().meta.census_aggregate()).unwrap();
    merged.merge(writers[1].head().meta.census_aggregate()).unwrap();
    let ungrouped = merged.ungrouped_moments();
    assert_eq!(ungrouped.totals.live_keys, 4);
    assert_eq!(ungrouped.moments[0].value(), 2u128 * 50_000 + 2u128 * 80_000);
}
