//! A shard writer group-commits the writes queued at it, typed submits included (`GroupCommitQueuedWrites`): in arrival
//! order, each decided at its granted `(version, time)` on the speculative head, as one grant and one append of the
//! shard's own log per batch. Refusals stay per request, and a batch waits behind an open cross-shard transaction.

use crate::HeadPlacement as _;
use std::{sync::Mutex, time::Duration};

use rtdb_value::id::PlacementClass;

use super::*;

/// What a shard writer asked of home and appended there: the number of asks of each grant, and the frames of each
/// append that held any.
#[derive(Default)]
struct Tally {
    grants: Mutex<Vec<usize>>,
    appends: Mutex<Vec<usize>>,
    /// The writes each cross-shard transaction's grant asked with it (R56).
    joined: Mutex<Vec<usize>>,
}

/// A port counting what its writer sends home, and passing everything through.
struct Counting {
    port: Arc<dyn ShardPort>,
    tally: Arc<Tally>,
}

#[async_trait::async_trait]
impl crate::OwnerPort for Counting {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        self.tally.grants.lock().unwrap().push(ask.asks.len());
        self.port.grant(ask).await
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        if !batch.frames.is_empty() {
            self.tally.appends.lock().unwrap().push(batch.frames.len());
        }
        self.port.submit(batch).await
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.port.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.port.stream_round(shard, epoch, home_epoch).await
    }


    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.port.reopen(shard, epoch, home_epoch, after, owed).await
    }
}

#[async_trait::async_trait]
impl ShardPort for Counting {

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> {
        self.tally.joined.lock().unwrap().push(ask.joined.len());
        self.port.grant_xact(ask).await
    }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.port.xact_ready(v).await }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> { self.port.xact_end(v).await }

    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.port.completeness(shard, through).await }
}

/// A database whose shard 1 owns the second quarter, and a writer of `shard` reaching home through a counting port.
async fn counted(shard: ShardId) -> (Database, ShardWriter, Arc<Tally>) {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let tally = Arc::new(Tally::default());
    let port = Arc::new(Counting { port: database.port(shard).await, tally: Arc::clone(&tally) });
    let epoch = if shard == ShardId::HOME { HOME_EPOCH.0 } else { 1 };
    let writer = database.writer_on(shard, epoch, port).await;
    (database, writer, tally)
}

fn plain_requests(keys: &[&[u8]], anchor: Place) -> Vec<ShardRequest> {
    keys.iter().map(|key| ShardRequest::Plain(delete(key, anchor))).collect()
}

/// N writes queued at a shard writer are one grant of N asks and one append of N frames to its own log, decided in
/// arrival order at ascending versions.
#[tokio::test]
async fn writes_queued_at_a_shard_writer_are_one_grant_and_one_append_in_arrival_order() {
    let (database, mut one, tally) = counted(ShardId(1)).await;
    let replies = one.run(&plain_requests(&[b"a", b"b", b"c", b"d"], ONE)).await;
    let versions: Vec<u64> = replies.iter().map(version).collect();
    assert!(versions.windows(2).all(|pair| pair[0] < pair[1]), "decided in arrival order at ascending versions: {versions:?}");
    assert_eq!(*tally.grants.lock().unwrap(), vec![4], "one grant request for the batch, one ask per write");
    assert_eq!(*tally.appends.lock().unwrap(), vec![4], "one append of the batch's four frames");
    let landed = database.own_frames(ShardId(1)).iter().filter(|(_, frame)| crate::owner::writer::holds_transaction(&frame.sections)).count();
    assert_eq!(landed, 4, "the shard's own log holds each write's frame");
}

/// A write refused at admission, a misrouted row, takes no version and does not fail the writes beside it.
#[tokio::test]
async fn a_refused_write_does_not_fail_the_writes_batched_beside_it() {
    use rtdb_tx::transact::{Declaration, Row};

    let (database, mut home, tally) = counted(ShardId::HOME).await;
    let orders = TableRef::new("public", "orders");
    let class = PlacementClass::PlaceBy { column: "_id".into() };
    let declare = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: orders.clone(), change: Declaration::Place(class.clone()) }].into(),
        ..delete(b"declare", Place::Home)
    };
    home.transact(&[declare]).await.remove(0).unwrap();
    let (away, own) = {
        let head = home.head();
        let owner = |id: i64| head.meta.shard_placement().owner(head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(id)).anchor_cell()).shard;
        ((0..).find(|id| owner(*id) == ShardId(1)).unwrap(), (0..).find(|id| owner(*id) == ShardId::HOME).unwrap())
    };
    let put = |key: &[u8], id: i64| GuardedWrite {
        then: vec![RowEffect::Put {
            table: orders.clone(), if_absent: false,
            rows: vec![Row { id: EntityId::Integer(id), valid: None, cells: Default::default() }],
        }].into(),
        ..delete(key, Place::Home)
    };
    tally.grants.lock().unwrap().clear();
    tally.appends.lock().unwrap().clear();

    let requests = [put(b"before", own), put(b"misrouted", away), put(b"after", own)].map(ShardRequest::Plain);
    let replies = home.run(&requests).await;
    assert!(replies[0].is_ok() && replies[2].is_ok(), "the batch-mates commit: {replies:?}");
    assert_eq!(replies[1].as_ref().unwrap_err().code, crate::errors::SHARD_MISROUTED, "the refusal is the misrouted write's alone");
    assert!(version(&replies[0]) < version(&replies[2]), "the refused write took no version between them");
    assert_eq!(*tally.grants.lock().unwrap(), vec![2], "the grant asks for the two admitted writes");
    assert_eq!(*tally.appends.lock().unwrap(), vec![2], "one append of their two frames");
    assert!(database.home.complete_through(ShardId::HOME, Version(u64::MAX)), "no granted version is left unwritten");
}

/// A batch queued behind an open cross-shard transaction takes no version above it before the participant's copy
/// folds (SHARD-v2 §4 X4): its grant waits, and the batch is then one grant and one append above the transaction.
#[tokio::test]
async fn a_batch_queued_behind_an_open_xact_waits_for_the_copy_and_commits_above_it() {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let ask = XactAsk { guards: std::collections::BTreeSet::new(), vector_seen: 0, span: None, joined: Vec::new(),
        shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false },
        transaction: [8; 32],
        participants: std::collections::BTreeSet::from([ShardId::HOME, ShardId(1)]),
        scoped: None,
    };
    let granted = database.port(ShardId(1)).await.grant_xact(ask).await.unwrap();
    let grant = granted.grants[0];
    database.home.xact_ready(grant.version).await.unwrap();

    let tally = Arc::new(Tally::default());
    let port = Arc::new(Counting { port: database.port(ShardId::HOME).await, tally: Arc::clone(&tally) });
    let mut home = database.writer_on(ShardId::HOME, HOME_EPOCH.0, port).await;
    let running = tokio::spawn(async move { home.run(&plain_requests(&[b"a", b"b"], Place::Home)).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!running.is_finished(), "the batch takes no version above the open transaction before its copy");
    assert!(tally.appends.lock().unwrap().is_empty(), "and appends nothing");

    let record = Record::Shard(ShardRecord::Xact {
        v: grant.version.0, transaction: [8; 32], coordinator: ShardId(1), outcome: rtdb_shard_proof::record::XactOutcome::Commit,
        writes: vec![
            // R87 X.37.1: home, the holder, at the slots Home's take reserved for it; shard 1 is the coordinator.
            rtdb_shard_proof::record::Share {
                kind: rtdb_shard_proof::record::ShareKind::Holder(
                    *granted.holders.get(&ShardId::HOME).expect("Home's take reserved the holder's slots"),
                ),
                hold: None, shard: ShardId::HOME, payload: vec![1, 2], sections: Vec::new(),
            },
            rtdb_shard_proof::record::Share {
                kind: rtdb_shard_proof::record::ShareKind::Coordinator,
                hold: None, shard: ShardId(1), payload: Vec::new(), sections: Vec::new(),
            },
        ],
        scoped: None,
    });
    database.port(ShardId(1)).await.submit(FrameBatch {
        terms: Default::default(), shard: ShardId(1), epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame::record(grant.terminal.unwrap(), record)],
    }).await.unwrap().unwrap();
    let replies = tokio::time::timeout(Duration::from_secs(5), running).await.expect("the copy lets the batch's grant through").unwrap();
    assert!(replies.iter().all(|reply| reply.as_ref().is_ok_and(|receipt| receipt.basis.position() > grant.version.0 + 1)),
        "both writes commit above the transaction: {replies:?}");
    let asks = tally.grants.lock().unwrap();
    assert!(asks.len() >= 2 && asks.iter().all(|&count| count == 2));
    assert_eq!(*tally.appends.lock().unwrap(), vec![2], "and one append");
}

/// SHARD-v2 §4 X4, R56: the writes queued ahead of a cross-shard transaction at its coordinator share its grant and its
/// append. Two writes and a transaction are one grant of the transaction with the writes' asks beside it, and one append
/// of three frames to the coordinator's own log (the two writes, then the `Xact` at `v + 1`), in arrival order, and each is
/// answered. UNRUN, guessed fixture: a two-shard database whose shard 1 owns the second quarter, shard 1 coordinating.
#[tokio::test]
async fn a_cross_shard_transaction_shares_one_append_with_the_writes_queued_ahead_of_it() {
    use super::executor::{id_on, placed, put};

    let tally = Arc::new(Tally::default());
    let counting = {
        let tally = Arc::clone(&tally);
        move |_: &Database, port: Arc<dyn ShardPort>, shard: ShardId| -> Arc<dyn ShardPort> {
            if shard == ShardId(1) { Arc::new(Counting { port, tally: Arc::clone(&tally) }) } else { port }
        }
    };
    let (database, mut writers) = placed(2, counting, Arc::new(NoClaims)).await;
    let coordinator = 1;
    let ids: Vec<i64> = (0..2).map(|shard| id_on(&writers[coordinator], ShardId(shard))).collect();
    let anchor = {
        let head = writers[coordinator].head();
        let class = PlacementClass::PlaceBy { column: "_id".into() };
        match head.snapshot().lineage_keys().place_of(&class, &EntityId::Integer(ids[coordinator])) {
            Place::At(prefix) => Place::At(prefix),
            Place::Home => panic!("a placed row lies at a place"),
        }
    };
    tally.grants.lock().unwrap().clear();
    tally.appends.lock().unwrap().clear();

    let mut requests = plain_requests(&[b"a", b"b"], ONE);
    requests.push(ShardRequest::Plain(put(b"across", anchor, &ids)));
    let replies = writers[coordinator].run(&requests).await;
    assert!(replies.iter().all(Result::is_ok), "the writes and the transaction commit: {replies:?}");
    let versions: Vec<u64> = replies.iter().map(version).collect();
    assert!(versions.windows(2).all(|pair| pair[0] < pair[1]), "answered in arrival order at ascending versions: {versions:?}");
    assert_eq!(*tally.joined.lock().unwrap(), vec![2], "the transaction's grant carries the two writes' asks");
    assert!(tally.grants.lock().unwrap().is_empty(), "no grant of their own for the writes");
    assert_eq!(*tally.appends.lock().unwrap(), vec![3], "the two writes and the Xact are one append");
    assert_eq!(versions[2], versions[1] + 1, "the transaction takes the next version after the writes: nothing interleaves");
    let own: Vec<(Version, bool)> = database.own_frames(ShardId(1)).iter()
        .map(|(lsn, frame)| (frame.version(*lsn).unwrap(), matches!(frame.record, Record::Shard(ShardRecord::Xact { .. }))))
        .filter(|(at, _)| at.0 >= versions[0]).collect();
    assert_eq!(own.iter().map(|(at, _)| at.0).collect::<Vec<_>>(), vec![versions[0], versions[1], versions[2] + 1],
        "the coordinator's stream rises through the writes to the Xact, and nothing lies above v before it (X4)");
    assert_eq!(own.iter().filter(|(_, xact)| *xact).map(|(at, _)| at.0).collect::<Vec<_>>(), vec![versions[2] + 1], "the Xact is the last");
    assert!(database.home.completeness(ShardId(1), Version(versions[2])).await.unwrap(), "no version is left unwritten");
}
