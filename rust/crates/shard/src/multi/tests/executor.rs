//! The coordinator's side of a cross-shard transaction (SHARD-v2 §4): a shard writer that admitted a request writing
//! rows on other shards holds each, decides reading every other shard at `v − 1`, splits the decision into shares, and
//! appends one `Xact`; a refused decision appends a `Refuse`, and a fenced coordinator and a reseated home each void
//! the transaction on every participant.

use crate::HeadPlacement as _;
use std::{collections::BTreeMap, sync::Mutex};

use rtdb_shard_proof::record::{CopyKind, XactOutcome};
use rtdb_tx::transact::Row;
use rtdb_value::id::PlacementClass;

use super::*;

/// Every test writer's read side, by shard: what a coordinator reads the other shards through.
#[derive(Default)]
pub(super) struct Registry(Mutex<BTreeMap<ShardId, ShardReader>>);

impl PeerReads for Registry {
    fn peer(&self, shard: ShardId) -> Option<ShardReader> { self.0.lock().unwrap().get(&shard).cloned() }
}

impl Registry {
    pub(super) fn join(self: &Arc<Self>, writer: &mut ShardWriter) {
        self.0.lock().unwrap().insert(writer.shard(), writer.reader());
        writer.read_peers(Arc::clone(self) as Arc<dyn PeerReads>);
    }
}

pub(super) fn orders() -> TableRef { TableRef::new("public", "orders") }

/// A database of `shards` shards, each owning a quarter above home's first (home keeps the rest), with `orders` placed
/// by `_id`, and a writer of each shard reading the others, every one caught up on the declaration. Each writer submits
/// through `wrap` of its shard's port ([`Database::port`]: home's own for home, an own-log port for every other shard).
pub(super) async fn placed(shards: u32, wrap: impl Fn(&Database, Arc<dyn ShardPort>, ShardId) -> Arc<dyn ShardPort>, claims: Arc<dyn ClaimOpener>)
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
        let base = database.port(ShardId(shard)).await;
        let mut writer = database.writer_claiming(ShardId(shard), epoch, wrap(&database, base, ShardId(shard)), Arc::clone(&claims)).await;
        registry.join(&mut writer);
        writers.push(writer);
    }
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: orders(), change: rtdb_tx::transact::Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }].into(),
        ..delete(b"declare", Place::Home)
    };
    writers[0].transact(&[declare]).await.remove(0).unwrap();
    for writer in &mut writers[1..] {
        writer.catch_up().await.unwrap();
    }
    (database, writers)
}

/// A shard's port as it is.
pub(super) fn plain(_: &Database, base: Arc<dyn ShardPort>, _: ShardId) -> Arc<dyn ShardPort> { base }

/// An `orders` id whose place `shard` owns, by `writer`'s placement map.
pub(super) fn id_on(writer: &ShardWriter, shard: ShardId) -> i64 {
    let head = writer.head();
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    (0..).find(|id| head.meta.shard_placement().owner(head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(*id)).anchor_cell()).shard == shard)
        .unwrap()
}

/// A put of `ids` into `orders`, anchored at `anchor`.
pub(super) fn put(key: &[u8], anchor: Place, ids: &[i64]) -> GuardedWrite {
    GuardedWrite {
        then: vec![RowEffect::Put {
            table: orders(), if_absent: false,
            rows: ids.iter().map(|id| Row {
                id: EntityId::Integer(*id), valid: None, cells: Default::default(),
            }).collect(),
        }].into(),
        ..delete(key, anchor)
    }
}

/// The cross-shard records the database's logs hold (home's, and each shard's own), as `(stream, version, record)`: each
/// coordinator's `Xact`, and each holder's `Held` and terminal (R87 X.19).
pub(super) fn cross_frames(database: &Database) -> Vec<(u32, Version, ShardRecord)> {
    let logs = std::iter::once((0, database.log.frames())).chain((1..4).map(|shard| (shard, database.own_frames(ShardId(shard)))));
    let mut frames = Vec::new();
    for (stream, logged) in logs {
        for (lsn, frame) in logged {
            let at = frame.version(lsn).unwrap();
            if let Record::Shard(record @ (ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Held { .. })) = frame.record {
                frames.push((stream, at, record));
            }
        }
    }
    frames
}

/// R87 X.19 (X1-D, X4″, XT-TIME): every holder of the transaction at `v` holds exactly one durable `Held` of it, below `v`,
/// naming a reserved terminal slot above `v + 1`, and exactly one terminal, a `Copy` of `v`, at that very slot. Only for a
/// transaction no fence crossed: a fenced holder's successor writes its terminal at its first version instead (X.4).
pub(super) fn assert_held_and_terminal_per_holder(frames: &[(u32, Version, ShardRecord)], v: u64, holders: &[u32]) {
    for &holder in holders {
        let held: Vec<(Version, u64)> = frames.iter().filter_map(|(stream, at, record)| match record {
            ShardRecord::Held { v: named, terminal_at, .. } if *stream == holder && *named == v => Some((*at, *terminal_at)),
            _ => None,
        }).collect();
        let [(held_at, terminal_at)] = held[..] else { panic!("holder {holder} writes exactly one Held of {v}: {held:?}") };
        assert!(held_at.0 < v, "holder {holder}'s Held lies below v = {v}, at {held_at:?}");
        assert!(terminal_at > v + 1, "holder {holder}'s terminal slot lies above the decision at v + 1 = {}", v + 1);
        let terminals: Vec<Version> = frames.iter()
            .filter(|(stream, _, record)| *stream == holder && matches!(record, ShardRecord::Copy { v: named, .. } if *named == v))
            .map(|(_, at, _)| *at).collect();
        assert_eq!(terminals, vec![Version(terminal_at)], "holder {holder} writes one terminal of {v}, at its reserved slot");
    }
}

/// The streams holding an `Xact` at `v`, a copy of its commit or refusal, and a `Void` copy of it, each sorted.
pub(super) fn streams_of(database: &Database, v: u64) -> (Vec<u32>, Vec<u32>, Vec<u32>) {
    let (mut xacts, mut copies, mut voids) = (Vec::new(), Vec::new(), Vec::new());
    for (stream, _, record) in cross_frames(database) {
        match record {
            ShardRecord::Xact { v: at, .. } if at == v => xacts.push(stream),
            ShardRecord::Copy { v: at, kind: CopyKind::Void } if at == v => voids.push(stream),
            ShardRecord::Copy { v: at, .. } if at == v => copies.push(stream),
            _ => {}
        }
    }
    [&mut xacts, &mut copies, &mut voids].into_iter().for_each(|streams| streams.sort_unstable());
    (xacts, copies, voids)
}

/// The version of the first cross-shard transaction the database's logs hold.
pub(super) fn first_xact(database: &Database) -> u64 {
    cross_frames(database).into_iter().find_map(|(_, _, record)| match record {
        ShardRecord::Xact { v, .. } | ShardRecord::Copy { v, .. } => Some(v),
        _ => None,
    }).expect("a transaction was opened")
}

async fn written(writer: &ShardWriter, id: i64) -> bool {
    let memory = MemoryBudget::new(1 << 20);
    let events = writer.read_point(&orders(), &EntityId::Integer(id), None, &memory).await.unwrap();
    events.iter().any(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_)))
}

/// Commits a put of one row on each of `shards` shards, coordinated by `coordinator`, and checks each participant
/// folded exactly its own row at the transaction's version.
async fn commits_across(shards: u32, coordinator: usize) {
    let (database, mut writers) = placed(shards, plain, Arc::new(NoClaims)).await;
    let ids: Vec<i64> = (0..shards).map(|shard| id_on(&writers[coordinator], ShardId(shard))).collect();
    let anchor = Place::At({
        let head = writers[coordinator].head();
        let class = PlacementClass::PlaceBy { column: "_id".into() };
        match head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(ids[coordinator])) {
            Place::At(prefix) => prefix,
            Place::Home => panic!("a placed row lies at a place"),
        }
    });
    let receipt = writers[coordinator].transact(&[put(b"across", anchor, &ids)]).await.remove(0)
        .unwrap_or_else(|error| panic!("N = {shards}: {error:?}"));
    let slot = receipt.basis.position();
    assert_eq!(first_xact(&database), slot, "N = {shards}: the receipt is the transaction's version, its serialization point");

    let others: Vec<u32> = (0..shards).filter(|shard| usize::try_from(*shard).unwrap() != coordinator).collect();
    let (xacts, copies, voids) = streams_of(&database, slot);
    assert_eq!(xacts, vec![u32::try_from(coordinator).unwrap()], "N = {shards}: the coordinator's stream holds the one Xact");
    assert_eq!(copies, others, "N = {shards}: every other participant copies its share");
    assert!(voids.is_empty(), "N = {shards}: nothing is voided");
    assert_held_and_terminal_per_holder(&cross_frames(&database), slot, &others);
    let outcomes: Vec<XactOutcome> = cross_frames(&database).into_iter().filter_map(|(stream, at, record)| match record {
        ShardRecord::Xact { v: decided, outcome, .. } if decided == slot => {
            assert_eq!(stream, u32::try_from(coordinator).unwrap(), "the coordinator's stream holds the Xact");
            assert_eq!(at, Version(slot + 1), "at v + 1");
            Some(outcome)
        }
        _ => None,
    }).collect();
    assert_eq!(outcomes, vec![XactOutcome::Commit]);

    for (shard, writer) in writers.iter_mut().enumerate() {
        writer.catch_up().await.unwrap();
        for (owner, id) in ids.iter().enumerate() {
            if owner == shard {
                assert!(written(writer, *id).await, "N = {shards}: shard {shard} folded its own row of the transaction");
            }
        }
        assert!(database.home.completeness(ShardId(u32::try_from(shard).unwrap()), Version(slot)).await.unwrap(),
            "N = {shards}: shard {shard} is complete through the transaction once its copy landed");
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

/// A fresh read on a participant begun as soon as a cross-shard transaction is answered sees it (SHARD-v2 §4 X5, V5):
/// home appended the participant's copy on its behalf, which its writer folds only as it next catches up, so the read
/// waits for the fold, as a reader at a version at or above an open transaction waits for the decision, rather than
/// refusing `rtdb.shard/fresh-behind`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fresh_read_on_a_participant_right_after_a_cross_shard_commit_waits_for_its_copy_and_sees_it() {
    let (_database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    let receipt = writers[1].transact(&[put(b"across", ONE, &ids)]).await.remove(0).unwrap();
    let slot = Version(receipt.basis.position());
    let participant = writers[0].reader();
    assert!(participant.applied() < slot, "home's writer has not folded its share when the transaction is answered");

    let mut read = Box::pin(participant.fresh(None));
    let pending = std::time::Duration::from_millis(50);
    assert!(tokio::time::timeout(pending, &mut read).await.is_err(), "the read waits for the participant's copy");
    writers[0].catch_up().await.unwrap();
    let at = tokio::time::timeout(std::time::Duration::from_secs(5), read).await.expect("the fold ends the wait")
        .unwrap_or_else(|error| panic!("the read answers once the participant folded its copy: {error:?}"));
    assert!(at >= slot, "the read answers at or above the transaction's version");
    assert!(written(&writers[0], ids[0]).await, "and the participant's state holds its row of the transaction");
}

/// A decision that refuses appends a `Refuse`: every participant copies the refusal, and no row is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_cross_shard_decision_ends_in_a_refuse_every_participant_copies() {
    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    // The guard's claim no verifier opens: the decision refuses.
    let refused = GuardedWrite {
        guards: vec![rtdb_tx::transact::Guard::Unchanged(Claim::from_bytes(vec![7]))],
        ..put(b"refused", ONE, &ids)
    };
    let reply = writers[1].transact(&[refused]).await.remove(0);
    assert!(reply.as_ref().is_err() || matches!(reply.as_ref().unwrap().outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. }),
        "{reply:?}");
    let v = first_xact(&database);
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse);
    let (xacts, copies, voids) = streams_of(&database, v);
    assert_eq!(xacts, vec![1], "the coordinator appends the record even when it refuses");
    assert_eq!(copies, vec![0], "home copies the refusal");
    assert!(voids.is_empty(), "a void exists only when the coordinator fails");
    assert_held_and_terminal_per_holder(&cross_frames(&database), v, &[0]);
    assert!(cross_frames(&database).iter().any(|(stream, at, record)| *stream == 1 && *at == Version(v + 1)
        && matches!(record, ShardRecord::Xact { outcome: XactOutcome::Refuse, .. })), "the coordinator's Xact is a Refuse");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(!written(&writers[0], ids[0]).await && !written(&writers[1], ids[1]).await);
    // Both shards go on at once: neither waits on the refused transaction.
    writers[0].transact(&[put(b"home", Place::Home, &ids[..1])]).await.remove(0).unwrap();
    writers[1].transact(&[put(b"one", ONE, &ids[1..])]).await.remove(0).unwrap();
}

/// What a port does to home just before it submits a coordinator's `Xact`.
#[derive(Clone, Copy)]
enum Interpose {
    /// Home fences the coordinator's epoch (X7): its installed end holds no `Xact`.
    Fence,
    /// Home is reseated from its log, which holds no `Xact`, and the old home is dropped from the port.
    Reseat,
}

/// A shard's own port that interposes once, before the first `Xact` it submits.
struct Interposed {
    inner: Arc<OwnLogPort>,
    home: Mutex<Arc<Home>>,
    log: Arc<MemoryHomeLog>,
    interpose: Interpose,
    armed: std::sync::atomic::AtomicBool,
}

impl Interposed {
    fn home(&self) -> Arc<Home> { Arc::clone(&self.home.lock().unwrap()) }
}

#[async_trait::async_trait]
impl crate::OwnerPort for Interposed {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.inner.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let xact = batch.frames.iter().any(|frame| matches!(frame.record, Record::Shard(ShardRecord::Xact { .. })));
        if xact && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            match self.interpose {
                Interpose::Fence => {
                    let home = self.home();
                    home.bar_owner_epoch(batch.shard, batch.epoch).await?;
                    home.fence(batch.shard, batch.epoch, None).await?;
                }
                Interpose::Reseat => {
                    let reseated = reseat_in_memory_home(&self.home(), &self.log, DbHead::genesis([1; 16]))?;
                    self.inner.follow(Arc::clone(&reseated)).await.unwrap();
                    *self.home.lock().unwrap() = reseated;
                }
            }
        }
        self.inner.submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }


    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.inner.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[async_trait::async_trait]
impl ShardPort for Interposed {
    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.ask_erase_turn(ask).await }
    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.await_erase_turn(ask).await }
    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> { self.inner.withdraw_erase_turn(ask).await }

    async fn grant_erase_xact(&self, ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        self.inner.grant_erase_xact(ask).await
    }


    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.inner.completeness(shard, through).await }

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> { self.inner.grant_xact(ask).await }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.inner.xact_ready(v).await }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> { self.inner.xact_end(v).await }
}

/// A database of two shards whose shard 1 coordinates through a port interposing `interpose` before its `Xact`.
async fn interposed(interpose: Interpose) -> (Database, Vec<ShardWriter>, Arc<Interposed>) {
    let ports: Arc<Mutex<Option<Arc<Interposed>>>> = Arc::default();
    let made = Arc::clone(&ports);
    let (database, writers) = placed(2, move |database, base, shard| {
        if shard == ShardId::HOME {
            return base;
        }
        let inner = Arc::clone(database.ports.lock().unwrap().get(&shard).expect("the shard's own port was made"));
        let port = Arc::new(Interposed {
            inner, home: Mutex::new(Arc::clone(&database.home)), log: Arc::clone(&database.log), interpose,
            armed: std::sync::atomic::AtomicBool::new(true),
        });
        *made.lock().unwrap() = Some(Arc::clone(&port));
        port
    }, Arc::new(NoClaims)).await;
    let port = ports.lock().unwrap().take().unwrap();
    (database, writers, port)
}

/// X7: a coordinator fenced after every participant acknowledged and before its `Xact` loses the transaction, which its
/// fence voids on every participant; its `Xact` is refused definitely and the request is answered `Stale`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coordinator_fenced_mid_flight_voids_its_transaction_on_every_participant_and_answers_stale() {
    let (database, mut writers, _) = interposed(Interpose::Fence).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    let reply = writers[1].transact(&[put(b"fenced", ONE, &ids)]).await.remove(0);
    let error = reply.expect_err("a fenced coordinator's transaction does not commit");
    assert!(is_stale(&error), "{error:?}");
    let v = first_xact(&database);
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Void);
    let (xacts, copies, voids) = streams_of(&database, v);
    assert!(xacts.is_empty(), "no Xact of the fenced epoch lands");
    assert!(copies.is_empty());
    assert_eq!(voids, vec![0, 1], "the fence voids the transaction on every participant");
    writers[0].catch_up().await.unwrap();
    assert!(!written(&writers[0], ids[0]).await, "home applied nothing of the voided transaction");
    writers[0].transact(&[put(b"home", Place::Home, &ids[..1])]).await.remove(0).unwrap();
}

/// A home reseated while a transaction is open is its installed end (X7): its log holds no `Xact`, so the transaction is
/// voided, and the coordinator's `Xact` under the old home's epoch is refused. A readmission, if any, commits at a later
/// version and writes each row once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_home_reseated_with_an_open_transaction_voids_it_and_the_transaction_commits_at_most_once_later() {
    let (database, mut writers, port) = interposed(Interpose::Reseat).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    let reply = writers[1].transact(&[put(b"reseated", ONE, &ids)]).await.remove(0);
    let v = first_xact(&database);
    let reseated = port.home();
    assert!(!Arc::ptr_eq(&reseated, &database.home), "home was reseated mid-flight");
    assert_eq!(reseated.xact_end(Version(v)).await.unwrap(), XactEnd::Void, "the reseated home voids the transaction its log holds no Xact for");
    let (_, copies, _) = streams_of(&database, v);
    assert!(copies.is_empty(), "the voided transaction copies nothing");
    match reply {
        Err(error) => assert!(is_stale(&error), "{error:?}"),
        Ok(receipt) => {
            assert!(receipt.basis.position() > v + 1, "a readmission commits at a later version");
            let (xacts, copies, _) = streams_of(&database, receipt.basis.position());
            assert_eq!((xacts, copies), (vec![1], vec![0]), "and decides and copies each share once");
        }
    }
    // A participant's grant from the reseated home ships the Void it owes.
    let granted = reseated.grant(ask(ShardId::HOME, reseated.home_epoch().0, reseated.home_epoch())).await.unwrap();
    assert!(granted.stream.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Copy { v: at, kind: CopyKind::Void }) if *at == v))
        || streams_of(&database, v).2.contains(&0), "home's own stream voids the transaction");
    assert!(reseated.complete_through(ShardId::HOME, Version(v)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_shard_batches_feed_census_moments_from_shared_keeper_commit_time() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let keeper_clock = Arc::new(AtomicI64::new(50_000));
    let clock_reader = Arc::clone(&keeper_clock);
    let log = Arc::new(MemoryHomeLog::witnessed_by(logkeeper_contract::Lsn(1), Arc::new(move || Timestamp(clock_reader.load(Ordering::SeqCst)))));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    let database = Database::over(home, log);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let registry = Arc::new(Registry::default());
    let mut writers = Vec::new();
    for (shard, epoch) in [(ShardId::HOME, HOME_EPOCH.0), (ShardId(1), 1)] {
        let mut writer = database.writer_claiming(shard, epoch, database.port(shard).await, Arc::new(NoClaims)).await;
        registry.join(&mut writer);
        writers.push(writer);
    }
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: orders(), change: rtdb_tx::transact::Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }].into(),
        ..delete(b"declare", Place::Home)
    };
    writers[0].transact(&[declare]).await.remove(0).unwrap();
    writers[1].catch_up().await.unwrap();

    let ids1 = [id_on(&writers[0], ShardId::HOME), id_on(&writers[0], ShardId(1))];
    let r1 = writers[0].transact(&[put(b"x1", Place::Home, &ids1)]).await.remove(0).unwrap();
    writers[1].catch_up().await.unwrap();
    assert!(r1.system_time > Timestamp(50_000), "the commit instant steps past the declaration's keeper-floored time");
    assert_eq!(writers[0].head().meta.census_fold().moment_time(), Timestamp(50_000));
    assert_eq!(writers[1].head().meta.census_fold().moment_time(), Timestamp(50_000));

    keeper_clock.store(80_000, Ordering::SeqCst);
    let ids2 = [
        (ids1[0] + 1..).find(|id| writers[0].head().meta.shard_placement().owner(writers[0].head().snapshot().lineage_keys().place_of(&PlacementClass::PlaceBy { column: "_id".into() }, &EntityId::Integer(*id)).anchor_cell(),
        ).shard == ShardId::HOME).unwrap(),
        (ids1[1] + 1..).find(|id| writers[0].head().meta.shard_placement().owner(writers[0].head().snapshot().lineage_keys().place_of(&PlacementClass::PlaceBy { column: "_id".into() }, &EntityId::Integer(*id)).anchor_cell(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn census_moments_are_preserved_through_shard_split_cross_shard_move_and_merge() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let keeper_clock = Arc::new(AtomicI64::new(10_000));
    let clock_reader = Arc::clone(&keeper_clock);
    let log = Arc::new(MemoryHomeLog::witnessed_by(logkeeper_contract::Lsn(1), Arc::new(move || Timestamp(clock_reader.load(Ordering::SeqCst)))));
    let home_handle = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    let database = Database::over(home_handle, log);
    let registry = Arc::new(Registry::default());
    let mut home = database.writer_claiming(ShardId::HOME, HOME_EPOCH.0, database.port(ShardId::HOME).await, Arc::new(NoClaims)).await;
    registry.join(&mut home);

    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: orders(), change: rtdb_tx::transact::Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }].into(),
        ..delete(b"declare", Place::Home)
    };
    home.transact(&[declare]).await.remove(0).unwrap();

    let class = PlacementClass::PlaceBy { column: "_id".into() };
    let moved_range = PlacedRange::from(&quarter(0x40));
    let place_of = |writer: &ShardWriter, id: i64| writer.head().snapshot().lineage_keys().place_of(&class, &EntityId::Integer(id));
    let id_stay = (0..).find(|&id| !moved_range.holds(place_of(&home, id).anchor_cell())).unwrap();
    let id_move = (0..).find(|&id| moved_range.holds(place_of(&home, id).anchor_cell())).unwrap();
    let id_move2 = ((id_move + 1)..).find(|&id| moved_range.holds(place_of(&home, id).anchor_cell())).unwrap();
    let id_on_s2 = ((id_move2 + 1)..).find(|&id| moved_range.holds(place_of(&home, id).anchor_cell())).unwrap();

    // Write 2 rows at t = 10_000 and 1 row at t = 20_000 on Home before splitting.
    home.transact(&[put(b"p1", Place::Home, &[id_stay, id_move])]).await.remove(0).unwrap();
    keeper_clock.store(20_000, Ordering::SeqCst);
    home.transact(&[put(b"p2", Place::Home, &[id_move2])]).await.remove(0).unwrap();

    // Split quarter(0x40) off to ShardId(1): giver keeps its moments, receiver starts with M = 0.
    let base = home.head().clone();
    let frontier = home.applied_through();
    let port1 = database.own_port(ShardId(1)).await;
    let split_handoff = split(&database.home, &mut home, ShardId(1), vec![quarter(0x40)]).await.unwrap();
    let receiver_head = base.census_for_split_receiver(|place| moved_range.holds(place)).unwrap();
    let mut shard1 = ShardWriter::new(ShardWriterParts {
        shard: ShardId(1), epoch: split_handoff.epoch, home_epoch: HOME_EPOCH,
        durable: crate::write::receipt::placed_state(receiver_head, MemoryBudget::new(1 << 24)),
        unpublished: UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap(),
        buffers: Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic())),
        port: Arc::clone(&port1) as Arc<dyn ShardPort>,
        claims: Arc::new(NoClaims),
        clock: Arc::new(|| Timestamp(1_000)),
        globals_through: frontier,
        family: crate::FamilyClosure::alone(),
    }).unwrap();
    adopt_own(&database.home, database.log.as_ref(), database.log.as_ref(), home.head(), &split_handoff, &mut shard1, frontier, 16 << 20, None).await.unwrap();
    registry.join(&mut shard1);

    assert_eq!(home.head().meta.census_aggregate().ungrouped().live_keys, 1);
    assert_eq!(shard1.head().meta.census_aggregate().ungrouped().live_keys, 2);
    assert_eq!(shard1.head().meta.census_aggregate().ungrouped_moments().moments[0].value(), 0);
    let mut after_split = rtdb_fold_persisted::census::Aggregate::empty(home.head().meta.census_register().clone());
    after_split.merge(home.head().meta.census_aggregate()).unwrap();
    after_split.merge(shard1.head().meta.census_aggregate()).unwrap();
    assert_eq!(after_split.ungrouped().live_keys, 3);
    assert_eq!(after_split.ungrouped_moments().moments[0].value(), 2u128 * 10_000 + 20_000);

    // Erase both inherited rows on ShardId(1) at t = 35_000 (leaving S = 0 and wrapped-negative M != 0).
    keeper_clock.store(35_000, Ordering::SeqCst);
    let erase_moved = GuardedWrite {
        then: vec![RowEffect::Erase {
            table: orders(),
            ids: vec![EntityId::Integer(id_move), EntityId::Integer(id_move2)],
            permit_digest: None,
        }].into(),
        ..delete(b"erase-s1", place_of(&shard1, id_move))
    };
    shard1.transact(&[erase_moved]).await.remove(0).unwrap();
    assert_eq!(shard1.head().meta.census_aggregate().ungrouped().live_keys, 0);

    // Merge ShardId(1) back into Home: Home absorbs ShardId(1)'s wrapped-negative moment even with S = 0.
    let giver_root = super::listed_root(&home, shard1.shard());
    merge_own_into_home(&database.home, &port1, &*database.databases, shard1, &mut home, giver_root, 16 << 20, None).await.unwrap();

    let after_merge = home.head().meta.census_aggregate().ungrouped_moments();
    assert_eq!(after_merge.totals.live_keys, 1);
    assert_eq!(
        u128::from(after_merge.totals.live_keys).wrapping_mul(40_000).wrapping_sub(after_merge.moments[0].value()),
        (40_000 - 10_000) + (35_000 - 10_000) + (35_000 - 20_000),
    );

    // Split quarter(0x40) again to ShardId(2) and perform a cross-shard row move at t = 50_000.
    let base2 = home.head().clone();
    let frontier2 = home.applied_through();
    let port2 = database.own_port(ShardId(2)).await;
    let split2 = split(&database.home, &mut home, ShardId(2), vec![quarter(0x40)]).await.unwrap();
    let receiver2 = base2.census_for_split_receiver(|place| moved_range.holds(place)).unwrap();
    let mut shard2 = ShardWriter::new(ShardWriterParts {
        shard: ShardId(2), epoch: split2.epoch, home_epoch: HOME_EPOCH,
        durable: crate::write::receipt::placed_state(receiver2, MemoryBudget::new(1 << 24)),
        unpublished: UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap(),
        buffers: Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic())),
        port: Arc::clone(&port2) as Arc<dyn ShardPort>,
        claims: Arc::new(NoClaims),
        clock: Arc::new(|| Timestamp(1_000)),
        globals_through: frontier2,
        family: crate::FamilyClosure::alone(),
    }).unwrap();
    adopt_own(&database.home, database.log.as_ref(), database.log.as_ref(), home.head(), &split2, &mut shard2, frontier2, 16 << 20, None).await.unwrap();
    registry.join(&mut shard2);

    keeper_clock.store(50_000, Ordering::SeqCst);
    let move_row = GuardedWrite {
        then: vec![
            RowEffect::Delete { table: orders(), ids: vec![EntityId::Integer(id_stay)], valid: None },
            RowEffect::Put {
                table: orders(), if_absent: false,
                rows: vec![Row {
                    id: EntityId::Integer(id_on_s2), valid: None, cells: Default::default(),
                }],
            },
        ].into(),
        ..delete(b"move-row", Place::Home)
    };
    home.transact(&[move_row]).await.remove(0).unwrap();
    shard2.catch_up().await.unwrap();

    let mut final_merged = rtdb_fold_persisted::census::Aggregate::empty(home.head().meta.census_register().clone());
    final_merged.merge(home.head().meta.census_aggregate()).unwrap();
    final_merged.merge(shard2.head().meta.census_aggregate()).unwrap();
    let final_ungrouped = final_merged.ungrouped_moments();
    assert_eq!(final_ungrouped.totals.live_keys, 1);
    assert_eq!(
        u128::from(final_ungrouped.totals.live_keys).wrapping_mul(70_000).wrapping_sub(final_ungrouped.moments[0].value()),
        (50_000 - 10_000) + (35_000 - 10_000) + (35_000 - 20_000) + (70_000 - 50_000),
    );
}

/// A verifier that opens every claim at the basis it holds now, over one row of `orders`.
struct AtBasis(Mutex<(rtdb_value::coord::Cut, Option<rtdb_value::id::Iid>)>);

impl AtBasis {
    fn new() -> Arc<Self> { Arc::new(Self(Mutex::new((rtdb_value::coord::Cut::new([1; 16], 0), None)))) }

    fn hold(&self, database: [u8; 16], position: u64, iid: rtdb_value::id::Iid) {
        *self.0.lock().unwrap() = (rtdb_value::coord::Cut::new(database, position), Some(iid));
    }

    /// A claim of the whole database at the basis.
    fn whole(&self, database: [u8; 16], position: u64) {
        *self.0.lock().unwrap() = (rtdb_value::coord::Cut::new(database, position), None);
    }
}

impl ClaimVerifier for AtBasis {
    fn verify(&self, _: &Claim) -> Result<rtdb_keys::claims::ClaimEvidence> {
        let (basis, iid) = *self.0.lock().unwrap();
        let footprint = match iid {
            Some(iid) => rtdb_value::claim::ClaimFootprint::from_regions(vec![rtdb_value::claim::ClaimRegion::Row { table: orders(), iid }]),
            None => rtdb_value::claim::ClaimFootprint::default(),
        };
        Ok(rtdb_keys::claims::ClaimEvidence { basis, footprint, binding: rtdb_keys::claims::ClaimBinding::default() })
    }
}

/// The iid of `orders` row `id`, by `writer`'s lineage keys and placement.
fn iid_of(writer: &ShardWriter, id: i64) -> rtdb_value::id::Iid {
    let keys = writer.head().snapshot().lineage_keys();
    let id = EntityId::Integer(id);
    keys.table(&orders()).at(keys.place_of(&PlacementClass::PlaceBy { column: "_id".into() }, &id), &id)
}

/// A put of `id` anchored at `anchor` that requires the claim the verifier holds to be unchanged.
fn claimed_put(key: &[u8], anchor: Place, id: i64) -> GuardedWrite {
    GuardedWrite { requires: vec![rtdb_tx::transact::Guard::Unchanged(Claim::from_bytes(vec![7]))], ..put(key, anchor, &[id]) }
}

/// The code a request was refused with, as an error or as a refused receipt.
fn refusal(reply: Result<Receipt>) -> &'static str {
    match reply {
        Err(error) => error.code.name,
        Ok(Receipt { outcome: rtdb_tx::transaction_api::settlement::Outcome::Refused { error }, .. }) => error.code.name,
        Ok(receipt) => panic!("not refused: {receipt:?}"),
    }
}

/// SHARD-v1 §13 A4: a session claim's basis is home's head, above shard 1's own. A decision reading every shard at
/// `v − 1` accepts it there and validates it against the rows as they are at that cut: a write to the claimed row
/// after it fails the claim. A basis at or above `v`, one far in the future, and one of another database are refused,
/// at N = 2 and at N = 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_basis_above_the_deciding_shard_s_head_is_exact_below_the_decision() {
    let claims = AtBasis::new();
    let (_database, mut writers) = placed(2, plain, Arc::clone(&claims) as Arc<dyn ClaimOpener>).await;
    let (on_home, on_one) = (id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1)));
    let claimed = iid_of(&writers[1], on_home);
    let mut basis = 0;
    for key in [b"home-1".as_slice(), b"home-2"] {
        basis = writers[0].transact(&[put(key, Place::Home, &[on_home])]).await.remove(0).unwrap().basis.position();
    }
    let own = writers[1].head().cut().basis.position();
    assert!(basis > own, "home's head {basis} lies above shard 1's {own}");

    // Not yet decided (the decision's own version or later), far in the future, or of another database: refused,
    // never validated vacuously.
    for position in [basis + 1, basis + 1_000, u64::MAX] {
        claims.hold([1; 16], position, claimed);
        let code = refusal(writers[1].transact(&[claimed_put(format!("future-{position}").as_bytes(), ONE, on_one)]).await.remove(0));
        assert_eq!(code, rtdb_fold_persisted::errors::UNKNOWN_BASIS.name, "basis {position}");
    }
    claims.hold([9; 16], basis, claimed);
    assert_eq!(refusal(writers[1].transact(&[claimed_put(b"foreign", ONE, on_one)]).await.remove(0)), rtdb_fold_persisted::errors::UNKNOWN_BASIS.name);

    // Home's head, an applied version below the decision's: the claim holds.
    claims.hold([1; 16], basis, claimed);
    let receipt = writers[1].transact(&[claimed_put(b"fresh", ONE, on_one)]).await.remove(0)
        .unwrap_or_else(|error| panic!("the claim at home's head holds: {error:?}"));
    assert!(receipt.basis.position() > basis);
    assert_eq!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then, "{receipt:?}");

    // A write to the claimed row after the basis: the claim fails against the row as shard 1 reads it at `v − 1`.
    writers[0].transact(&[put(b"home-3", Place::Home, &[on_home])]).await.remove(0).unwrap();
    let code = refusal(writers[1].transact(&[claimed_put(b"stale", ONE, on_one)]).await.remove(0));
    assert_eq!(code, rtdb_tx::transaction_api::REQUIREMENT_FAILED);

    // At N = 1 home's head is the database's: a basis above it is refused as before.
    let claims = AtBasis::new();
    let (_database, mut writers) = placed(1, plain, Arc::clone(&claims) as Arc<dyn ClaimOpener>).await;
    let head = writers[0].head().cut().basis.position();
    let claimed = iid_of(&writers[0], 1);
    for position in [head + 1, u64::MAX] {
        claims.hold([1; 16], position, claimed);
        let code = refusal(writers[0].transact(&[claimed_put(format!("one-{position}").as_bytes(), Place::Home, 1)]).await.remove(0));
        assert_eq!(code, rtdb_fold_persisted::errors::UNKNOWN_BASIS.name, "N = 1, basis {position}");
    }
}

/// A home transaction of `ops`, keyed `key`.
fn at_home(key: &[u8], effects: impl Into<Effects>) -> GuardedWrite { GuardedWrite { then: effects.into(), ..delete(key, Place::Home) } }

/// A redeclaration of `table`'s history window.
fn redeclare(table: TableRef) -> CatalogEffect { CatalogEffect::Declare { table, change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)) } }

/// Review counterexample 1 at N = 2, on shard 1: a redeclaration of the claimed table and a change of the catalog that
/// home makes between a claim's basis and the decision's `v − 1` fail the claim. Shard 1 folds each as a global record
/// stamped at home's version, which a basis home issued compares with; stamped at shard 1's own head, below the basis,
/// each read as made before it, and the claim held. Without the change the claim holds. (A custody revocation is
/// compared the same way and stamped by the same `apply_global`; these test writers decide without row custody, so
/// `fold_meta::tests::a_global_record_is_stamped_at_home_s_version_and_seen_at_the_shard_s_head` covers it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_global_change_after_a_claim_s_basis_fails_the_claim_on_another_shard() {
    for (change, changed) in [("none", false), ("redeclaration", true), ("catalog", true)] {
        let claims = AtBasis::new();
        let (_database, mut writers) = placed(2, plain, Arc::clone(&claims) as Arc<dyn ClaimOpener>).await;
        let database_id = writers[1].head().cut().basis.database_id();
        let (on_home, on_one) = (id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1)));
        let claimed = iid_of(&writers[1], on_home);
        let basis = writers[0].transact(&[put(b"home-1", Place::Home, &[on_home])]).await.remove(0).unwrap().basis.position();
        let request = match change {
            "none" => delete(b"change", Place::Home),
            "redeclaration" => at_home(b"change", vec![redeclare(orders())]),
            _ => at_home(b"change", vec![redeclare(TableRef::new("public", "late"))]),
        };
        let at = writers[0].transact(&[request]).await.remove(0).unwrap().basis.position();
        assert!(writers[1].head().cut().basis.position() < basis && basis < at);
        // The catalog is read only by a claim of the whole database; a redeclaration by a claim of the row.
        if change == "catalog" { claims.whole(database_id, basis) } else { claims.hold(database_id, basis, claimed) }
        let reply = writers[1].transact(&[claimed_put(b"claimed", ONE, on_one)]).await.remove(0);
        if changed {
            assert_eq!(refusal(reply), rtdb_tx::transaction_api::REQUIREMENT_FAILED, "{change}");
        } else {
            let receipt = reply.unwrap_or_else(|error| panic!("the claim holds without a change: {error:?}"));
            assert_eq!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then, "{receipt:?}");
        }
    }
}

/// Review counterexample 2 at N = 2, on shard 1: a claim whose basis home's `Restored` undid is refused on the shard as
/// on home. Shard 1, idle since before the cap, restores only its global replica, and records the restore among its
/// lineage's as home does, so the basis reads as undone. The restore's own version, a basis it did not undo, holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_basis_a_restore_undid_is_refused_on_another_shard() {
    let claims = AtBasis::new();
    let (database, mut writers) = placed(2, plain, Arc::clone(&claims) as Arc<dyn ClaimOpener>).await;
    let database_id = writers[1].head().cut().basis.database_id();
    let (on_home, on_one) = (id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1)));
    let claimed = iid_of(&writers[1], on_home);
    let position = writers[0].transact(&[put(b"home-1", Place::Home, &[on_home])]).await.remove(0).unwrap().basis.position();
    let undone = writers[0].transact(&[delete(b"home-2", Place::Home)]).await.remove(0).unwrap().basis.position();
    // Restored to `position` under a cap no shard wrote after: nothing is rolled back, and every shard restores only its
    // global replica, while `(position, at)` reads as undone.
    let cap = writers[0].head().cut().system_time;
    assert!(writers[1].head().cut().system_time <= cap);
    let census = database.persist_empty_census(cap, &[ShardId::HOME, ShardId(1)]).await;
    let restored = rtdb_history::Entry::new(vec![
        rtdb_value::schema::Framed::encode(&rtdb_history::lineage::Restored {
            cap: cap.0, position: Version(position), at: rtdb_value::coord::Lsn(0), root: [0; 32], kept: None,
            scope_change: None, previous_marker: None,
        }).unwrap().into_untyped(),
        rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot { entries: census }).unwrap().into_untyped(),
    ]).unwrap();
    let at = database.home.begin_global_sections(restored).await.unwrap().commit().await.unwrap().through.0;
    // As `restore` does: home's clock and census moments resume above what each shard folded.
    database.home.raise_time(cap);
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
        let census = writer.head().meta.census_fold();
        database.home.raise_time(census.time());
        database.home.raise_commit_ts(census.moment_time());
    }
    assert!(position < undone && undone < at);
    assert_eq!(writers[1].head().meta.last_restore_marker(), Some(Version(at)), "shard 1 records home's restore");

    claims.hold(database_id, undone, claimed);
    let code = refusal(writers[1].transact(&[claimed_put(b"undone", ONE, on_one)]).await.remove(0));
    assert_eq!(code, rtdb_value::error::CUT_UNDONE);

    claims.hold(database_id, at, claimed);
    let receipt = writers[1].transact(&[claimed_put(b"restored", ONE, on_one)]).await.remove(0)
        .unwrap_or_else(|error| panic!("a basis the restore did not undo holds: {error:?}"));
    assert_eq!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then, "{receipt:?}");
}

/// Pass E-window for a cross-shard write: the coordinator judges `not_before` on the witnessed lower bound its slot's
/// grant carries, not on its own clock (1_000, past it), so a write whose bound is before it is not yet and has no
/// receipt; once the bound reaches it, the write commits on both shards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_write_with_a_not_before_waits_for_the_keepers_witnessed_lower_bound() {
    use std::sync::atomic::{AtomicI64, Ordering};

    let lower = Arc::new(AtomicI64::new(500));
    let database = windowed(&lower, 50_000);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let registry = Arc::new(Registry::default());
    let mut writers = Vec::new();
    for (shard, epoch) in [(ShardId::HOME, HOME_EPOCH.0), (ShardId(1), 1)] {
        let mut writer = database.writer_claiming(shard, epoch, database.port(shard).await, Arc::new(NoClaims)).await;
        registry.join(&mut writer);
        writers.push(writer);
    }
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: orders(), change: rtdb_tx::transact::Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }].into(),
        ..delete(b"declare", Place::Home)
    };
    writers[0].transact(&[declare]).await.remove(0).unwrap();
    writers[1].catch_up().await.unwrap();

    let ids = [id_on(&writers[0], ShardId::HOME), id_on(&writers[0], ShardId(1))];
    let window = Window { not_before: Some(Timestamp(800)), ..Window::default() };
    let write = || GuardedWrite { window, ..put(b"windowed", Place::Home, &ids) };

    let early = writers[0].transact(&[write()]).await.remove(0);
    assert_eq!(early.expect_err("not yet: no receipt").code, rtdb_tx::errors::WINDOW_PENDING);
    assert!(cross_frames(&database).iter().all(|(_, _, record)| !matches!(record, ShardRecord::Copy { kind: CopyKind::Xact { .. }, .. })),
        "no share of it was applied on either shard");

    lower.store(900, Ordering::SeqCst);
    let admitted = writers[0].transact(&[write()]).await.remove(0);
    assert!(admitted.is_ok(), "once the witnessed lower bound reaches not_before it commits: {admitted:?}");
    assert_eq!(writers[1].head().meta.witnessed_lo(), None, "a shard writer other than home folds no witness");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_before_fence_floors_a_cross_write_at_the_witnessed_lower_and_census_bounds() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_tx::transaction_api::settlement::Outcome;

    let lower = Arc::new(AtomicI64::new(500));
    let database = windowed(&lower, 800);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let registry = Arc::new(Registry::default());
    let mut writers = Vec::new();
    for (shard, epoch) in [(ShardId::HOME, HOME_EPOCH.0), (ShardId(1), 1)] {
        let mut writer = database.writer_claiming(shard, epoch, database.port(shard).await, Arc::new(NoClaims)).await;
        registry.join(&mut writer);
        writers.push(writer);
    }
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: orders(), change: rtdb_tx::transact::Declaration::Place(PlacementClass::PlaceBy { column: "_id".into() }) }].into(),
        ..delete(b"declare", Place::Home)
    };
    writers[0].transact(&[declare]).await.remove(0).unwrap();
    writers[1].catch_up().await.unwrap();

    let ids = [id_on(&writers[0], ShardId::HOME), id_on(&writers[0], ShardId(1))];
    let write = |key, before| GuardedWrite {
        window: Window { before: Some(Timestamp(before)), ..Window::default() },
        ..put(key, Place::Home, &ids)
    };
    lower.store(4_000, Ordering::SeqCst);
    let admitted = writers[0].transact(&[write(b"cross-before", 4_001)]).await.remove(0).unwrap();
    assert_eq!(admitted.outcome, Outcome::Then);
    assert_eq!(admitted.system_time, Timestamp(4_000));

    database.home.raise_commit_ts(Timestamp(6_000));
    let refused = writers[0].transact(&[write(b"cross-at", 6_000)]).await.remove(0).unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::WINDOW_EXPIRED);

    let admitted = writers[0].transact(&[write(b"cross-after", 6_002)]).await.remove(0).unwrap();
    assert_eq!(admitted.outcome, Outcome::Then);
    assert_eq!(admitted.system_time, Timestamp(6_001));
}

/// Home's port that poisons the first cross-shard grant it answers: the grant ships a global record whose census
/// register edit carries no snapshot, so the coordinator's `take_granted` fails after home granted its transaction.
struct PoisonedGrant {
    inner: Arc<dyn ShardPort>,
    armed: std::sync::atomic::AtomicBool,
    poison: rtdb_history::Entry,
}

#[async_trait::async_trait]
impl crate::OwnerPort for PoisonedGrant {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.inner.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> { self.inner.submit(batch).await }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }


    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.inner.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[async_trait::async_trait]
impl ShardPort for PoisonedGrant {
    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.ask_erase_turn(ask).await }
    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.await_erase_turn(ask).await }
    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> { self.inner.withdraw_erase_turn(ask).await }

    async fn grant_erase_xact(&self, ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        self.inner.grant_erase_xact(ask).await
    }


    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.inner.completeness(shard, through).await }

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> {
        let mut granted = self.inner.grant_xact(ask).await?;
        if self.armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            granted.globals.push(GlobalRecord {
                version: Version(u64::MAX / 2), record: Record::Beacon, sections: self.poison.clone(),
            });
        }
        Ok(granted)
    }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.inner.xact_ready(v).await }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> { self.inner.xact_end(v).await }
}

/// SHARD-v2 §4 X3: every exit after the grant appends the `Xact`. A coordinator whose `take_granted` fails after its
/// transaction was granted appends a `Refuse`, so home has every participant copy it and a later write to either
/// proceeds, rather than waiting on a transaction only a fence or a reseat would end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_coordinator_whose_grant_cannot_be_taken_refuses_its_transaction_and_releases_every_participant() {
    let poison = {
        use rtdb_value::schema::Framed;
        let register = rtdb_format::census::CensusRegister::ungrouped();
        let edit = Framed::encode(&rtdb_fold_persisted::sections::CensusRegisterEdit { previous: register.version(), declaration: register })
            .unwrap().into_untyped();
        rtdb_history::Entry::new(vec![edit]).unwrap()
    };
    let (database, mut writers) = placed(2, |_, base, shard| {
        if shard == ShardId::HOME {
            return base;
        }
        Arc::new(PoisonedGrant { inner: base, armed: std::sync::atomic::AtomicBool::new(true), poison: poison.clone() })
    }, Arc::new(NoClaims)).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    let error = writers[1].transact(&[put(b"poisoned", ONE, &ids)]).await.remove(0)
        .expect_err("a grant that cannot be taken answers its fault");
    assert_eq!(error.code, rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "{error:?}");
    let v = first_xact(&database);
    assert!(cross_frames(&database).iter().any(|(stream, at, record)| *stream == 1 && *at == Version(v + 1)
        && matches!(record, ShardRecord::Xact { v: decided, outcome: XactOutcome::Refuse, .. } if *decided == v)),
        "the coordinator refuses the transaction it could not take");
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse);
    let (xacts, copies, voids) = streams_of(&database, v);
    assert_eq!(xacts, vec![1]);
    assert_eq!(copies, vec![0], "home copies the refusal");
    assert!(voids.is_empty(), "a void exists only when the coordinator fails");
    // Neither participant waits on the transaction: a later write to each proceeds, the coordinator's after it caught up.
    let patience = std::time::Duration::from_secs(10);
    tokio::time::timeout(patience, writers[0].transact(&[put(b"home", Place::Home, &ids[..1])])).await
        .expect("home's write does not wait on the transaction").remove(0).unwrap();
    tokio::time::timeout(patience, writers[1].transact(&[put(b"one", ONE, &ids[1..])])).await
        .expect("the coordinator's write does not wait on the transaction").remove(0).unwrap();
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
}

/// `put`, whose row `id` carries `units` in its `_units` cell.
fn put_carrying(key: &[u8], anchor: Place, id: i64, units: &[&[u8]]) -> GuardedWrite {
    let mut write = put(key, anchor, &[id]);
    carry_units(&mut write, units);
    write
}

/// Sets the `_units` cell of the first row `write` puts to `units`.
fn carry_units(write: &mut GuardedWrite, units: &[&[u8]]) {
    let RowEffect::Put { rows, .. } = &mut write.then.rows[0] else { unreachable!("a put") };
    let units = rtdb_value::list_value::ListValue::try_from_cells(units.iter().map(|unit| Ok(rtdb_value::value::Value::Binary(unit.to_vec())))).unwrap();
    rows[0].cells.insert(rtdb_typed::model::UNITS.into(), rtdb_tx::transact::Cell::Value(rtdb_value::value::Value::List(units)));
}

/// The unit a write's reply refuses `Erased{unit}`, `None` for any other reply.
fn erased_unit_of(reply: &Result<Receipt>) -> Option<Vec<u8>> {
    match reply {
        Err(error) => error.erased_unit().map(<[u8]>::to_vec),
        Ok(receipt) => match &receipt.outcome {
            rtdb_tx::transaction_api::settlement::Outcome::Refused { error } => error.erased_unit().map(<[u8]>::to_vec),
            _ => None,
        },
    }
}

/// Folds the erase of `units` at `at` into `writer`'s ledger, as every shard folds home's global erase record at its own
/// version (SHARD-v2 A13).
fn fold_erase(writer: &mut ShardWriter, units: &[&[u8]], at: Version) {
    let digests: Vec<[u8; 32]> = units.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect();
    writer.close_units(&digests, at).unwrap();
}

/// The shard of the place the `orders` id `id` lies at, by `writer`'s placement map.
fn id_on_shard(writer: &ShardWriter, id: i64) -> ShardId {
    let head = writer.head();
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    head.meta.shard_placement().owner(head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(id)).anchor_cell()).shard
}

/// R5 on a shard other than home (SHARD-v2 A13): once the erase by unit is stamped on the shard, a write at a later version
/// carrying the unit is refused `Erased{unit}`, and a batch-mate that carries none commits: the refusal is per submit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_on_a_shard_carrying_an_erased_unit_is_refused_and_its_batch_mate_commits() {
    let (_database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let carrier = id_on(&writers[1], ShardId(1));
    let mate = (carrier + 1..).find(|id| id_on_shard(&writers[1], *id) == ShardId(1)).unwrap();
    let erase_at = Version(writers[1].head().cut().basis.position());
    fold_erase(&mut writers[1], &[b"unit/gone"], erase_at);

    let requests = [
        put_carrying(b"carries", ONE, carrier, &[b"unit/kept", b"unit/gone"]),
        put_carrying(b"mate", ONE, mate, &[b"unit/kept"]),
    ].map(ShardRequest::Plain);
    let replies = writers[1].run(&requests).await;
    assert_eq!(erased_unit_of(&replies[0]).as_deref(), Some(&b"unit/gone"[..]), "{replies:?}");
    assert!(replies[1].as_ref().is_ok_and(|receipt| matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then)),
        "the batch-mate without the unit commits: {replies:?}");
    assert!(!written(&writers[1], carrier).await && written(&writers[1], mate).await, "the refused write landed nothing");
}

/// The ledger is part of the shard's placement map, which its root persists and a replay of home's log rebuilds: a
/// snapshot of the head's map round-trips it, so a restarted shard still refuses (SHARD-v2 A13).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_s_erased_unit_ledger_survives_a_snapshot_of_its_placement_map() {
    let (_database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    fold_erase(&mut writers[1], &[b"unit/gone"], Version(5));
    let placement = writers[1].head().meta.shard_placement().clone();
    let restored = crate::shard_placement::ShardPlacement::decode_placement(&placement.encode_placement().unwrap()).unwrap();
    assert!(restored.is_unit_erased(&rtdb_value::unit_digest::UnitDigest::of(b"unit/gone").0));
    assert!(!restored.is_unit_erased(&rtdb_value::unit_digest::UnitDigest::of(b"unit/kept").0));
    assert_eq!(restored, placement);
}

/// X2, X3 (SHARD-v2 §4): a cross-shard write whose row on one participant carries an erased unit is decided by the
/// coordinator over the ledger every shard folds at `v - 1`, and refuses as a `Refuse` every participant copies, with
/// no row written on either shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_write_with_an_erased_unit_at_one_participant_is_a_refuse_everywhere() {
    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    for writer in &mut writers {
        let at = Version(writer.head().cut().basis.position());
        fold_erase(writer, &[b"unit/gone"], at);
    }
    let mut write = put(b"across-erased", ONE, &ids);
    carry_units(&mut write, &[b"unit/gone"]);

    let reply = writers[1].transact(&[write]).await.remove(0);
    assert_eq!(erased_unit_of(&reply).as_deref(), Some(&b"unit/gone"[..]), "{reply:?}");
    let v = first_xact(&database);
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse);
    let (xacts, copies, voids) = streams_of(&database, v);
    assert_eq!((xacts, copies, voids), (vec![1], vec![0], Vec::new()), "the coordinator's Refuse, copied by home");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(!written(&writers[0], ids[0]).await && !written(&writers[1], ids[1]).await, "no shard wrote its row");
}

/// The ledger bytes a family test's readers may hold.
const FAMILY_LEDGER_BYTES: u64 = 1 << 20;

/// `own`'s fork family whose root `root` has erased nothing yet, as `own`'s database read the chain's ledgers once
/// before the erase (home's refresh): the closure every shard writer of `own` decides under, and the root's marks.
pub(super) async fn family_before_erase(
    database: &Database, own: uuid::Uuid, root: uuid::Uuid,
) -> (Arc<FamilyClosure>, rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks) {
    family_over(database, own, &[own, root]).await
}

/// `own`'s closure over `chain`, as `own`'s database read the chain's ledgers once (home's refresh), and the chain's marks.
pub(super) async fn family_over(
    database: &Database, own: uuid::Uuid, chain: &[uuid::Uuid],
) -> (Arc<FamilyClosure>, rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks) {
    use rtdb_fold_persisted::ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks};
    let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let marks = MaskingMarks::new(rtdb_log::terminal_register::Registers::in_memory(), "test".into(), clock);
    let reader = Arc::new(ErasureReader::new(Arc::clone(&database.store), "test".into(), own, Some(marks.clone())));
    reader.refresh(chain, FAMILY_LEDGER_BYTES, AncestorMarks::Fresh).await.unwrap();
    (FamilyClosure::over(reader, Arc::clone(&database.store), own, FAMILY_LEDGER_BYTES), marks)
}

/// The family root's erase by unit of `units`: its ledger entry written and its masking mark raised, the order that
/// precedes the erase's acknowledgement.
pub(super) async fn root_erases(
    database: &Database, marks: &rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks, root: uuid::Uuid, units: &[&[u8]],
) {
    ledger_erases(&database.store, marks, root, units).await;
}

/// `issuer`'s erase by unit of `units` at position 4 of its ledger: its entry written and its masking mark raised, the order
/// that precedes the erase's acknowledgement.
pub(super) async fn ledger_erases(
    store: &Arc<UnitStore>, marks: &rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks, root: uuid::Uuid, units: &[&[u8]],
) {
    use rtdb_fold_persisted::ledger::erase_ledger::{EraseLedger, OwedEntry};
    let digests: Vec<[u8; 32]> = units.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect();
    let ledger = EraseLedger::new(Arc::clone(store), store.as_ref().clone(), "test".into(), root, Some(marks.clone()));
    ledger.write(store.as_ref(), OwedEntry {
        position: 4, t_e: Timestamp(40), erase_by: Timestamp(80), erased: &[], versions: &[], units: &digests,
        anchors: units.iter().filter_map(|unit| rtdb_value::unit_digest::UnitAnchorKey::of(unit).ok()).collect(), resolves: &[], scope: vec![root], shards: Vec::new(),
        inflight: rtdb_fold_core::erasure::EraseInflight::default(),
    }).await.unwrap();
    ledger.publish_and_mark(4).await.unwrap();
}

/// R5b on a shard other than home: the family root erased `gone` after the shard's database read the chain, so no
/// marker and no shard ledger of the shard's holds it, and a write carrying it is refused `Erased{unit}` from the
/// root's ledger alone, read afresh before the batch; the batch-mate without the unit commits.
async fn a_family_closed_unit_is_refused_on_a_shard_other_than_home(own: uuid::Uuid, root: uuid::Uuid) {
    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let (family, marks) = family_before_erase(&database, own, root).await;
    for writer in &mut writers {
        writer.with_family(Arc::clone(&family));
    }
    let carrier = id_on(&writers[1], ShardId(1));
    let earlier = (carrier + 1..).find(|id| id_on_shard(&writers[1], *id) == ShardId(1)).unwrap();
    let mate = (earlier + 1..).find(|id| id_on_shard(&writers[1], *id) == ShardId(1)).unwrap();
    let open = writers[1].transact(&[put_carrying(b"before", ONE, earlier, &[b"unit/gone"])]).await.remove(0);
    assert!(open.is_ok(), "before the root's erase the unit is open: {open:?}");

    root_erases(&database, &marks, root, &[b"unit/gone"]).await;
    let requests = [
        put_carrying(b"carries", ONE, carrier, &[b"unit/kept", b"unit/gone"]),
        put_carrying(b"mate", ONE, mate, &[b"unit/kept"]),
    ].map(ShardRequest::Plain);
    let replies = writers[1].run(&requests).await;
    assert_eq!(erased_unit_of(&replies[0]).as_deref(), Some(&b"unit/gone"[..]), "{replies:?}");
    assert!(replies[1].is_ok(), "the batch-mate without the unit commits: {replies:?}");
    assert!(!written(&writers[1], carrier).await && written(&writers[1], mate).await, "the refused write landed nothing");
}

/// R5b: a fork taken before the root's erase by unit refuses the unit on a shard other than home.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_taken_before_an_erase_by_unit_refuses_the_unit_on_a_non_home_shard() {
    a_family_closed_unit_is_refused_on_a_shard_other_than_home(uuid::Uuid::from_u128(0xf0), uuid::Uuid::from_u128(0xf1)).await;
}

/// R5b: a restore incarnation, whose chain runs through the lost id of the incarnation that erased, refuses the unit on a
/// shard other than home.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_incarnation_refuses_a_unit_its_lost_id_erased_on_a_non_home_shard() {
    a_family_closed_unit_is_refused_on_a_shard_other_than_home(uuid::Uuid::from_u128(0xe0), uuid::Uuid::from_u128(0xe1)).await;
}

/// R5b with X2, X3: a cross-shard write one of whose rows carries a unit the family root closed is decided by the
/// coordinator under the family's closure and refuses as a `Refuse` every participant copies, with no row written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_write_with_a_family_closed_unit_is_a_refuse_everywhere() {
    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let (own, root) = (uuid::Uuid::from_u128(0xd0), uuid::Uuid::from_u128(0xd1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    for writer in &mut writers {
        writer.with_family(Arc::clone(&family));
    }
    root_erases(&database, &marks, root, &[b"unit/gone"]).await;
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    let mut write = put(b"across-family-erased", ONE, &ids);
    carry_units(&mut write, &[b"unit/gone"]);

    let reply = writers[1].transact(&[write]).await.remove(0);
    assert_eq!(erased_unit_of(&reply).as_deref(), Some(&b"unit/gone"[..]), "{reply:?}");
    let v = first_xact(&database);
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse);
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(!written(&writers[0], ids[0]).await && !written(&writers[1], ids[1]).await, "no shard wrote its row");
}

/// SHARD-v2 R1 for X2: a cross-shard decision at version `v` reads every other shard at `v - 1`. Once a raise folded
/// (home's gating global, acknowledged by every shard), a decision whose `v - 1` lies below the floor is refused
/// CutRetired, not answered from retired history, and one whose `v - 1` is the floor reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_shard_decision_reading_below_the_floor_is_refused_and_one_at_it_reads() {
    use crate::owner::actor::peers::PeerContext;

    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let registry = Arc::new(Registry::default());
    for writer in &writers {
        registry.0.lock().unwrap().insert(writer.shard(), writer.reader());
    }
    let below = writers[0].transact(&[delete(b"one", Place::Home)]).await.remove(0).unwrap().basis.position();
    let floor = writers[0].transact(&[delete(b"two", Place::Home)]).await.remove(0).unwrap().basis.position();
    assert!(below < floor);
    let time = writers[0].head().cut().system_time;
    let raise = rtdb_history::Entry::new(vec![
        rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryFloorRaised { position: Version(floor), time: time.0 })
            .unwrap().into_untyped(),
    ]).unwrap();
    database.home.begin_global_sections(raise).await.unwrap().commit().await.unwrap();
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }

    let peers = registry as Arc<dyn PeerReads>;
    let port = database.port(ShardId(1)).await;
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    let decision = |before: u64| PeerContext {
        own: ShardId(1), peers: &peers, port: &port, before: Version(before),
        memory: MemoryBudget::new(1 << 20), local: std::collections::BTreeSet::from([ShardId(1)]),
    };
    let refused = decision(below).state_at(ShardId::HOME, &buffers).await.err().expect("a read of retired history is refused");
    assert_eq!(refused.code.name, rtdb_writer::errors::CUT_RETIRED.name);
    decision(floor).state_at(ShardId::HOME, &buffers).await.unwrap_or_else(|error| panic!("a read at the floor is answered: {error:?}"));
}

#[tokio::test]
async fn a_read_lease_refuses_a_cut_below_the_retained_floor_after_a_raise_and_reseat() {
    use std::collections::BTreeSet;

    use rtdb_fold_persisted::sections::HistoryFloorRaised;

    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let below = writers[0].transact(&[delete(b"one", Place::Home)]).await.remove(0).unwrap();
    let retained = writers[0].transact(&[delete(b"two", Place::Home)]).await.remove(0).unwrap();
    let below = Version(below.basis.position());
    let floor = Version(retained.basis.position());
    let raise = rtdb_history::Entry::single(&HistoryFloorRaised { position: floor, time: retained.system_time.0 }).unwrap();
    database.home.begin_global_sections(raise).await.unwrap().commit().await.unwrap();

    let reseated = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    reseated.attach_trim_storage(Arc::clone(&database.databases) as Arc<dyn ShardDatabases>);
    let owner = ShardId(1);
    for home in [&database.home, &reseated] {
        let both = BTreeSet::from([ShardId::HOME, owner]);
        for selected in [BTreeSet::from([owner]), both.clone()] {
            let refused = home.take_read_lease(selected, below).await.unwrap_err();
            assert_eq!(refused.code, rtdb_writer::errors::CUT_RETIRED);
        }
        assert!(home.read_floors().is_empty());

        let grant = home.take_read_lease(both, floor).await.unwrap();
        assert_eq!(home.read_floor(ShardId::HOME), Some(floor));
        assert_eq!(home.read_floor(owner), Some(floor));
        home.release_read_lease(grant.id).await.unwrap();
    }
}

/// SHARD-v2 V11 (R70): a cross-shard decision reading a peer whose head lies above its predecessor reads it at the time of the
/// version line at that predecessor, by version: home's granted time there, and, home's ledger lost, the time the peer's own
/// durable stream records at it. Never the decision's grant time less a microsecond, which under a non-decreasing clock can
/// fall below a predecessor sharing the grant's instant. GUESSED: home's writer publishes its head after each transaction, so
/// the second write leaves it above the first's version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_read_below_the_peer_s_head_takes_the_line_time_at_the_predecessor_by_version() {
    use crate::owner::actor::peers::PeerContext;

    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let registry = Arc::new(Registry::default());
    for writer in &writers {
        registry.0.lock().unwrap().insert(writer.shard(), writer.reader());
    }
    let first = writers[0].transact(&[delete(b"one", Place::Home)]).await.remove(0).unwrap();
    let second = writers[0].transact(&[delete(b"two", Place::Home)]).await.remove(0).unwrap();
    assert!(first.basis.position() < second.basis.position());

    let peers = registry as Arc<dyn PeerReads>;
    let port = database.port(ShardId(1)).await;
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    let context = PeerContext {
        own: ShardId(1), peers: &peers, port: &port, before: Version(first.basis.position()),
        memory: MemoryBudget::new(1 << 20), local: std::collections::BTreeSet::from([ShardId(1)]),
    };
    let (_, cut) = context.state_at(ShardId::HOME, &buffers).await.unwrap();
    assert_eq!(cut.basis.position(), first.basis.position(), "the peer is read at the decision's predecessor");
    assert_eq!(cut.system_time, first.system_time, "at the version line's time there, home's granted time");

    database.home.forget_times();
    let (_, durable) = context.state_at(ShardId::HOME, &buffers).await.unwrap();
    assert_eq!(durable.system_time, first.system_time, "home's ledger lost, the time the peer's durable stream records at the version");
}

/// SHARD-v2 R52, §5.1 K12: no member resolves a family erase through home's stream, and no shard waits for one. A shard whose
/// family root erased a unit decides its batch at once under the committed family mask: a write carrying the unit is refused
/// `Erased{unit}` by the family closure alone, a write of another unit lands, and home appended no resolution, so no global
/// record holds a grant back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_shard_waits_for_a_family_resolution_and_the_family_closure_refuses_the_unit() {
    let (database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    let (own, root) = (uuid::Uuid::from_u128(0xc0), uuid::Uuid::from_u128(0xc1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    writers[0].with_family(Arc::clone(&family));
    writers[1].with_family(Arc::clone(&family));
    root_erases(&database, &marks, root, &[b"unit/gone"]).await;
    let clean = id_on(&writers[1], ShardId(1));
    let carrier = (clean + 1..).find(|id| id_on_shard(&writers[1], *id) == ShardId(1)).unwrap();

    let kept = writers[1].transact(&[put_carrying(b"kept-unit", ONE, clean, &[b"unit/kept"])]).await.remove(0);
    assert!(kept.is_ok(), "no shard waits for a resolution: {kept:?}");
    let gone = writers[1].transact(&[put_carrying(b"gone-unit", ONE, carrier, &[b"unit/gone"])]).await.remove(0);
    assert_eq!(erased_unit_of(&gone).as_deref(), Some(&b"unit/gone"[..]), "the family closure refuses the unit: {gone:?}");
    let home_id = id_on(&writers[0], ShardId::HOME);
    writers[0].transact(&[put(b"home-after-erase", Place::Home, &[home_id])]).await.remove(0).unwrap();
    assert!(database.home.uncommitted_globals().is_empty(), "home appended no resolution");
}

/// SHARD-v2 R52, §5.1 K12: a placed member, scoped from its first `Place`, resolves a family erase only by its derived erase,
/// coordinated by home: a shard other than home refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_placed_member_s_home_resolves_a_family_erase_by_its_derived_erase() {
    use rtdb_value::error::{Kind, UnsupportedKind};
    let (_database, mut writers) = placed(2, plain, Arc::new(NoClaims)).await;
    assert!(writers.iter().all(|writer| writer.head().meta.shard_placement().scopes_erasure()), "a placed member is scoped, with no switch");
    let erase = rtdb_fold_core::erasure::FamilyErase { issuer: [9; 16], position: 4, units: std::collections::BTreeSet::from([[7; 32]]), anchors: Default::default() };
    let resolution = rtdb_tx::request::FamilyResolution { erase };
    let shard = writers[1].resolve_family(&resolution).await;
    assert!(shard.expect_err("a shard other than home").is(&Kind::Unsupported(UnsupportedKind::Unsupported)));
}

/// SHARD-v2 §4: a restricted commit decides under its authenticated caller's visibility on every shard. The `orders` rows
/// carry their label in `label`; the caller reads only `open` rows.
mod restricted {
    use std::collections::BTreeSet;

    use rtdb_value::labels::Visibility;
    use rtdb_tx::transact::{Cell, Declaration, Guard, Version as RowVersion};
    use rtdb_value::{error::{ForbiddenKind, Kind}, labels::{DecisionVisibility, LabelScope, ReaderScope}, value::Value};

    use super::*;

    fn caller() -> DecisionVisibility {
        ReaderScope::scoped(LabelScope { read: BTreeSet::from([b"open".to_vec()]), write: BTreeSet::new() }).for_decision()
    }

    fn is_unreadable(reply: &Result<Receipt>) -> bool {
        reply.as_ref().is_err_and(|error| error.is(&Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable)))
    }

    /// The `n`th `orders` id whose place `shard` owns.
    fn nth_on(writer: &ShardWriter, shard: ShardId, n: usize) -> i64 {
        let head = writer.head();
        let class = PlacementClass::PlaceBy { column: "_id".into() };
        (0..).filter(|id| head.meta.shard_placement().owner(head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(*id)).anchor_cell()).shard == shard)
            .nth(n).unwrap()
    }

    fn anchor_of(writer: &ShardWriter, id: i64) -> Place {
        let head = writer.head();
        head.snapshot().lineage_keys().place_of(&PlacementClass::PlaceBy { column: "_id".into() }, &EntityId::Integer(id))
    }

    /// `ids` put into `orders` under `label`, anchored at `anchor`.
    fn labelled(key: &[u8], anchor: Place, ids: &[i64], label: &[u8]) -> GuardedWrite {
        let mut write = put(key, anchor, ids);
        let RowEffect::Put { rows, .. } = &mut write.then.rows[0] else { panic!("a put") };
        for row in rows {
            row.cells.insert("label".into(), Cell::Value(Value::Binary(label.to_vec())));
        }
        write
    }

    fn reads(id: i64, expect: RowVersion) -> Guard { Guard::Version { table: orders(), id: EntityId::Integer(id), valid_at: None, expect } }

    /// Every writer's `orders` governed by `label`, and a hidden row (`secret`) and a readable one (`open`) on each shard.
    async fn seeded(shards: u32) -> (Database, Vec<ShardWriter>, Vec<(i64, i64)>) {
        let (database, mut writers) = placed(shards, plain, Arc::new(NoClaims)).await;
        let declare = GuardedWrite {
            then: vec![CatalogEffect::Declare { table: orders(), change: Declaration::Visibility(Visibility { column: "label".into() }) }].into(),
            ..delete(b"governed", Place::Home)
        };
        writers[0].transact(&[declare]).await.remove(0).unwrap();
        for writer in &mut writers[1..] {
            writer.catch_up().await.unwrap();
        }
        let mut rows = Vec::new();
        for shard in 0..shards {
            let on = ShardId(shard);
            let index = usize::try_from(shard).unwrap();
            let (secret, open) = (nth_on(&writers[index], on, 0), nth_on(&writers[index], on, 1));
            let anchor = anchor_of(&writers[index], secret);
            writers[index].transact(&[labelled(format!("secret-{shard}").as_bytes(), anchor, &[secret], b"secret")]).await.remove(0).unwrap();
            writers[index].transact(&[labelled(format!("open-{shard}").as_bytes(), anchor, &[open], b"open")]).await.remove(0).unwrap();
            rows.push((secret, open));
        }
        for writer in &mut writers {
            writer.catch_up().await.unwrap();
        }
        (database, writers, rows)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_restricted_commit_on_shard_two_that_reads_a_hidden_row_is_refused_and_an_open_one_commits() {
        let (_database, mut writers, rows) = seeded(3).await;
        let (secret, open) = rows[2];
        let anchor = anchor_of(&writers[2], secret);
        let fresh = nth_on(&writers[2], ShardId(2), 2);

        let hidden = GuardedWrite { guards: vec![reads(secret, RowVersion::Present)], ..put(b"hidden", anchor, &[fresh]) };
        let refused = writers[2].run(&[ShardRequest::admitted(hidden.clone(), caller())]).await.remove(0);
        assert!(is_unreadable(&refused), "{refused:?}");
        assert!(!written(&writers[2], fresh).await, "a refused decision wrote nothing");

        let allowed = GuardedWrite { guards: vec![reads(open, RowVersion::Present)], ..put(b"allowed", anchor, &[fresh]) };
        let committed = writers[2].run(&[ShardRequest::admitted(allowed, caller())]).await.remove(0);
        assert!(committed.is_ok(), "{committed:?}");
        assert!(written(&writers[2], fresh).await);

        let unrestricted = GuardedWrite { key: [hidden.key.clone(), b"-all".to_vec()].concat(), ..hidden };
        let answered = writers[2].run(&[ShardRequest::admitted(unrestricted, DecisionVisibility::unrestricted())]).await.remove(0);
        assert!(answered.is_ok(), "an unrestricted caller reads the row: {answered:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cross_shard_restricted_commit_that_reads_a_hidden_row_is_refused_everywhere() {
        let (database, mut writers, rows) = seeded(2).await;
        let before = cross_frames(&database).len();
        let ids = [nth_on(&writers[1], ShardId::HOME, 2), nth_on(&writers[1], ShardId(1), 2)];
        let anchor = anchor_of(&writers[1], ids[1]);
        // The hidden row lies on home, a participant the coordinator reads at v - 1.
        let hidden = GuardedWrite { guards: vec![reads(rows[0].0, RowVersion::Present)], ..put(b"across-hidden", anchor, &ids) };

        let refused = writers[1].run(&[ShardRequest::admitted(hidden, caller())]).await.remove(0);
        assert!(is_unreadable(&refused), "{refused:?}");
        let v = cross_frames(&database).into_iter().skip(before).find_map(|(_, _, record)| match record {
            ShardRecord::Xact { v, .. } => Some(v),
            _ => None,
        }).expect("the transaction was opened");
        assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse);
        let (xacts, copies, voids) = streams_of(&database, v);
        assert_eq!((xacts, copies, voids), (vec![1], vec![0], Vec::new()), "the coordinator's Refuse, copied by home");
        for writer in &mut writers {
            writer.catch_up().await.unwrap();
        }
        assert!(!written(&writers[0], ids[0]).await && !written(&writers[1], ids[1]).await, "no shard wrote its row");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cross_shard_restricted_commit_that_reads_only_open_rows_commits() {
        let (database, mut writers, rows) = seeded(2).await;
        let ids = [nth_on(&writers[1], ShardId::HOME, 2), nth_on(&writers[1], ShardId(1), 2)];
        let anchor = anchor_of(&writers[1], ids[1]);
        let allowed = GuardedWrite { guards: vec![reads(rows[0].1, RowVersion::Present)], ..put(b"across-open", anchor, &ids) };

        let committed = writers[1].run(&[ShardRequest::admitted(allowed, caller())]).await.remove(0);
        assert!(committed.is_ok(), "{committed:?}");
        assert!(cross_frames(&database).iter().any(|(_, _, record)| matches!(record, ShardRecord::Xact { outcome: XactOutcome::Commit, .. })));
        for writer in &mut writers {
            writer.catch_up().await.unwrap();
        }
        assert!(written(&writers[0], ids[0]).await && written(&writers[1], ids[1]).await);
    }
}

/// An erase by unit of `units` in `issuer`'s ledger that [`EraseAtGrant`] writes once (SHARD-v2 §5.1 K9).
struct PendingErase {
    store: Arc<UnitStore>,
    marks: rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks,
    issuer: uuid::Uuid,
    units: Vec<Vec<u8>>,
}

/// A shard's port that writes [`PendingErase`] once, as home answers the shard's next grant (a batch's or a cross-shard
/// transaction's), and sets the grant's mark to `mark` where it is given (SHARD-v2 §5.1 K9): the shard's fence was read before
/// the grant, so its decisions are made without the closure and only their append can see it.
struct EraseAtGrant {
    inner: Arc<dyn ShardPort>,
    pending: Arc<Mutex<Option<PendingErase>>>,
    mark: Option<Option<Version>>,
}

impl EraseAtGrant {
    async fn granted(&self, granted: Granted) -> Granted {
        let pending = self.pending.lock().unwrap().take();
        if let Some(PendingErase { store, marks, issuer, units }) = pending {
            let units: Vec<&[u8]> = units.iter().map(Vec::as_slice).collect();
            ledger_erases(&store, &marks, issuer, &units).await;
        }
        match self.mark {
            Some(mark) => Granted { erased_through: mark, ..granted },
            None => granted,
        }
    }
}

#[async_trait::async_trait]
impl crate::OwnerPort for EraseAtGrant {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        let granted = self.inner.grant(ask).await?;
        Ok(self.granted(granted).await)
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> { self.inner.submit(batch).await }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }

    fn witnessed_lower(&self) -> Timestamp { self.inner.witnessed_lower() }

    fn carried_witness(&self) -> Option<Timestamp> { self.inner.carried_witness() }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.inner.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[async_trait::async_trait]
impl ShardPort for EraseAtGrant {
    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.ask_erase_turn(ask).await }
    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.await_erase_turn(ask).await }
    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> { self.inner.withdraw_erase_turn(ask).await }

    async fn grant_erase_xact(&self, ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        let final_grant = ask.frozen.is_some();
        let reply = self.inner.grant_erase_xact(ask).await?;
        Ok(match reply {
            crate::EraseGrant::Framed(frames) if final_grant => crate::EraseGrant::Framed(self.granted(frames).await),
            other => other,
        })
    }


    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.inner.completeness(shard, through).await }

    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.inner.mark(through, principal).await }

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> {
        let granted = self.inner.grant_xact(ask).await?;
        Ok(self.granted(granted).await)
    }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.inner.xact_ready(v).await }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> { self.inner.xact_end(v).await }
}

/// Two shards whose shard 1 submits through [`EraseAtGrant`] over `pending`, the database scoped from its `Place` (SHARD-v2
/// §5.1 K1), every writer folding it.
async fn scoped_with_erase_at_grant(pending: &Arc<Mutex<Option<PendingErase>>>, mark: Option<Option<Version>>) -> (Database, Vec<ShardWriter>) {
    let armed = Arc::clone(pending);
    let wrap = move |_: &Database, base: Arc<dyn ShardPort>, shard: ShardId| -> Arc<dyn ShardPort> {
        if shard == ShardId(1) { Arc::new(EraseAtGrant { inner: base, pending: Arc::clone(&armed), mark }) } else { base }
    };
    let (database, mut writers) = placed(2, wrap, Arc::new(NoClaims)).await;
    writers[1].catch_up().await.unwrap();
    assert!(writers.iter().all(|writer| writer.head().meta.shard_placement().scopes_erasure()));
    (database, writers)
}

/// `count` distinct `orders` ids whose places `shard` owns, by `writer`'s placement map.
fn ids_on(writer: &ShardWriter, shard: ShardId, count: usize) -> Vec<i64> {
    (0..).filter(|id| id_on_shard(writer, *id) == shard).take(count).collect()
}

/// Whether `reply` is K9's refusal: the write landed a unit closed between its decision and its append.
fn erased_since_decision(reply: &Result<Receipt>) -> bool {
    reply.as_ref().is_err_and(|error| error.code == rtdb_fold_persisted::errors::UNIT_ERASED_SINCE_DECISION)
}

/// SHARD-v2 §5.1 K9, K10 (R56), a fork member: the family root's erase by unit lands after the member's shard read the chain
/// for its batch and before the batch's append. The write landing the unit is refused at the append, retryably, from the lineage
/// mark read again there; the write decided below it lands as decided; the write decided above it, over the refused one, is
/// withdrawn and decided again at a later grant, and lands. A retry of the refused write is refused `Erased` at its decision.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k9_k10_a_fork_member_refuses_at_its_append_a_unit_its_root_closed_after_the_decision_and_decides_the_suffix_again() {
    let pending = Arc::new(Mutex::new(None));
    // The grant's mark names no own entry past the one the batch read: only the chain's being forked reads it again.
    let (database, mut writers) = scoped_with_erase_at_grant(&pending, Some(Some(Version(0)))).await;
    let (own, root) = (uuid::Uuid::from_u128(0x9a0), uuid::Uuid::from_u128(0x9a1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    for writer in &mut writers {
        writer.with_family(Arc::clone(&family));
    }
    let unit = super::placed::unit_anchored_at(&writers[1], ShardId(1));
    let ids = ids_on(&writers[1], ShardId(1), 3);
    *pending.lock().unwrap() = Some(PendingErase { store: Arc::clone(&database.store), marks, issuer: root, units: vec![unit.clone()] });

    let requests = [
        put(b"k9-below", ONE, &[ids[0]]),
        put_carrying(b"k9-carrier", ONE, ids[1], &[&unit]),
        put(b"k9-above", ONE, &[ids[2]]),
    ].map(ShardRequest::Plain);
    let replies = writers[1].run(&requests).await;
    assert!(erased_since_decision(&replies[1]), "the unit closed between decision and append refuses the write: {replies:?}");
    let below = replies[0].as_ref().expect("the write decided below the refused one lands as decided").basis.position();
    let above = replies[2].as_ref().expect("the write decided over the refused one is decided again and lands").basis.position();
    assert!(above > below + 2, "the withdrawn write took a grant of its own after the round: {below} {above}");
    assert!(written(&writers[1], ids[0]).await && written(&writers[1], ids[2]).await);
    assert!(!written(&writers[1], ids[1]).await, "no row of the closed unit landed");

    let retry = writers[1].run(&[ShardRequest::Plain(put_carrying(b"k9-carrier-again", ONE, ids[1], &[&unit]))]).await.remove(0);
    assert_eq!(erased_unit_of(&retry).as_deref(), Some(unit.as_slice()), "the retry decides under the closure: {retry:?}");
}

/// SHARD-v2 §5.1 K9 (R56), a non-participant: an erase by unit of the database's own ledger is published after the shard read
/// it for its batch; the grant carries the mark past the entry, so the shard reads its ledger again at the append and refuses
/// the write landing the unit, though no copy of the erase reached it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k9_a_non_participant_refuses_at_its_append_a_unit_the_grant_s_mark_names_closed() {
    let pending = Arc::new(Mutex::new(None));
    let (database, mut writers) = scoped_with_erase_at_grant(&pending, Some(Some(Version(4)))).await;
    let own = uuid::Uuid::from_u128(0x9b0);
    let (family, marks) = family_over(&database, own, &[own]).await;
    for writer in &mut writers {
        writer.with_family(Arc::clone(&family));
    }
    assert!(!family.forked(), "the database's chain holds its own ledger alone");
    let unit = super::placed::unit_anchored_at(&writers[1], ShardId(1));
    let id = ids_on(&writers[1], ShardId(1), 1)[0];
    *pending.lock().unwrap() = Some(PendingErase { store: Arc::clone(&database.store), marks, issuer: own, units: vec![unit.clone()] });

    let reply = writers[1].run(&[ShardRequest::Plain(put_carrying(b"k9-own", ONE, id, &[&unit]))]).await.remove(0);
    assert!(erased_since_decision(&reply), "{reply:?}");
    assert!(!written(&writers[1], id).await);
    assert!(!writers[1].head().meta.shard_placement().is_unit_erased(&rtdb_value::unit_digest::UnitDigest::of(&unit).0),
        "no copy reached the shard: the grant's mark alone named the closure");
}

/// SHARD-v2 §5.1 K9 (R56), a cross-shard coordinator: the family root's erase lands while the transaction's grant is answered,
/// after the coordinator read the chain. Its `Xact` is a `Refuse`, its reply the retryable K9 refusal, and no owner writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k9_a_cross_shard_transaction_landing_a_unit_closed_since_its_decision_refuses_everywhere() {
    let pending = Arc::new(Mutex::new(None));
    let (database, mut writers) = scoped_with_erase_at_grant(&pending, Some(Some(Version(0)))).await;
    let (own, root) = (uuid::Uuid::from_u128(0x9c0), uuid::Uuid::from_u128(0x9c1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    for writer in &mut writers {
        writer.with_family(Arc::clone(&family));
    }
    let unit = super::placed::unit_anchored_at(&writers[1], ShardId(1));
    let ids = [id_on(&writers[1], ShardId::HOME), id_on(&writers[1], ShardId(1))];
    *pending.lock().unwrap() = Some(PendingErase { store: Arc::clone(&database.store), marks, issuer: root, units: vec![unit.clone()] });
    let mut write = put(b"k9-across", ONE, &ids);
    carry_units(&mut write, &[&unit]);

    let reply = writers[1].transact(&[write]).await.remove(0);
    assert!(erased_since_decision(&reply), "{reply:?}");
    let v = first_xact(&database);
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse);
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(!written(&writers[0], ids[0]).await && !written(&writers[1], ids[1]).await, "no shard wrote its row");
}

/// SHARD-v2 §5.1 K9 (R56), a participant whose copy folded after its decision: the fold set at the append closes a unit a
/// decided entry lands through the shard's own folded closures, as well as through the committed mask; an entry landing no
/// such unit passes, and a database that does not scope its erases checks nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k9_the_fold_set_at_the_append_closes_a_unit_by_a_copy_or_by_the_committed_mask() {
    use crate::owner::writer::AppendFolds;
    let pending = Arc::new(Mutex::new(None));
    let (database, mut writers) = scoped_with_erase_at_grant(&pending, None).await;
    let unit = super::placed::unit_anchored_at(&writers[1], ShardId(1));
    let digest = rtdb_value::unit_digest::UnitDigest::of(&unit).0;
    let id = ids_on(&writers[1], ShardId(1), 1)[0];
    let landed = writers[1].run(&[ShardRequest::Plain(put_carrying(b"k9-copy", ONE, id, &[&unit]))]).await.remove(0);
    let at = landed.expect("the unit is open").basis.position();
    let entry = database.own_frames(ShardId(1)).into_iter()
        .find(|(lsn, frame)| frame.version(*lsn).is_ok_and(|version| version.0 == at))
        .map(|(_, frame)| frame.sections).expect("the write's frame");

    let meta = Arc::clone(&writers[1].head().meta);
    let open = AppendFolds::new(rtdb_fold_core::erasure::LineageErasures::none(), Arc::clone(&meta));
    assert_eq!(open.closed_in_entry(&entry).unwrap(), None, "nothing closes the unit");
    let base = meta.close_units_base(&[digest]);
    let closed = meta.placed_decide().close_units(base, &[digest], Version(at + 1));
    let copied = AppendFolds::new(rtdb_fold_core::erasure::LineageErasures::none(), Arc::new(closed));
    assert_eq!(copied.closed_in_entry(&entry).unwrap(), Some(digest), "the copy folded since the decision closes it");
    let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
    masks.close_units([digest], Timestamp(1));
    let committed = AppendFolds::new(Arc::new(masks), meta);
    assert_eq!(committed.closed_in_entry(&entry).unwrap(), Some(digest), "the committed mask read at the append closes it");
}
