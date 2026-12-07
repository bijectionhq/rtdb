//! Home's side of a cross-shard transaction (SHARD-v1 §6, stage 1): the framed grant, each participant's `Slot` and
//! its ending appended on its behalf in stream order, the participants held until their endings land, and the
//! installed end deciding a slot its coordinator never settled (O-M2).

use std::{collections::BTreeMap, time::Duration};

use rtdb_format::log_record::shard::{Hold, Share, ShardOutcome};

use super::*;

const PARTICIPANT: ShardId = ShardId(1);
const TRANSACTION: [u8; 32] = [8; 32];

/// A database whose shard 1 owns the second quarter, and the slot shard 1 coordinates over itself and home.
async fn opened() -> (Database, ShardGrant) {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], PARTICIPANT, 1).await.unwrap();
    let ask = SlotAsk {
        shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, globals_through: Version(0), applied_through: Version(0),
        ask: Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), lead: None, framed: true, global: false },
        transaction: TRANSACTION,
        participants: BTreeMap::from([(ShardId::HOME, Hold::default()), (PARTICIPANT, Hold::default())]),
    };
    let granted = database.home.grant_slot(ask).await.unwrap();
    let [grant] = granted.grants.as_slice() else { panic!("one grant") };
    (database, *grant)
}

/// The cross-shard records the log holds, as `(stream, version, record)`.
fn cross_frames(database: &Database) -> Vec<(u32, Version, ShardRecord)> {
    database.log.frames().into_iter().filter_map(|(lsn, frame)| {
        let (stream, at) = (frame.coordinates.stream.ordinal(), frame.version(lsn).unwrap());
        match frame.record {
            Record::Shard(record @ (ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. })) => {
                Some((stream, at, record))
            }
            _ => None,
        }
    }).collect()
}

async fn settle(database: &Database, grant: ShardGrant, outcome: ShardOutcome, shares: Vec<Share>) -> Result<Option<Bound>> {
    let record = Record::Shard(ShardRecord::Settle { slot: grant.version.0, transaction: TRANSACTION, outcome, shares });
    database.home.submit(FrameBatch {
        terms: Default::default(), shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame { version: grant.terminal.unwrap(), record }],
    }).await
}

#[tokio::test]
async fn a_slot_lands_on_every_participant_and_holds_it_until_its_ending_lands() {
    let (database, grant) = opened().await;
    let v = grant.version;
    assert_eq!(grant.terminal, Some(Version(v.0 + 1)), "a slot takes (v, v + 1)");
    database.home.slot_durable(v).await.unwrap();
    let slots: Vec<u32> = cross_frames(&database).into_iter()
        .filter(|(_, at, record)| *at == v && matches!(record, ShardRecord::Slot { slot, .. } if *slot == v.0))
        .map(|(stream, ..)| stream).collect();
    assert_eq!(slots.len(), 2, "each participant's stream holds the Slot at v");
    assert!(!database.home.completeness(ShardId::HOME, v).await.unwrap(), "a participant is incomplete through v until its ending");
    assert!(!database.home.complete_through(PARTICIPANT, v));

    let held = tokio::time::timeout(Duration::from_millis(50), database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH))).await;
    assert!(held.is_err(), "a participant takes no version above an open slot");

    settle(&database, grant, ShardOutcome::Committed, vec![Share { shard: ShardId::HOME, payload: vec![1, 2] }]).await.unwrap().unwrap();
    assert_eq!(database.home.slot_end(v).await.unwrap(), SlotEnd::Committed);
    let endings: Vec<(u32, ShardRecord)> = cross_frames(&database).into_iter()
        .filter(|(_, at, _)| *at > Version(v.0 + 1)).map(|(stream, _, record)| (stream, record)).collect();
    assert!(endings.contains(&(0, ShardRecord::Apply { slot: v.0, share: vec![1, 2] })), "home applies its share");
    assert!(endings.contains(&(1, ShardRecord::Void { slot: v.0 })), "a participant with no share voids its slot");
    assert!(database.home.completeness(ShardId::HOME, v).await.unwrap());

    let granted = database.home.grant(ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH)).await.unwrap();
    assert!(granted.grants[0].version > v);
    assert!(granted.stream.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Apply { slot, .. }) if *slot == v.0)),
        "the grant ships home's own ending to fold before it decides");
}

#[tokio::test]
async fn a_settle_from_another_shard_or_epoch_or_before_its_slots_is_refused_stale() {
    let (database, grant) = opened().await;
    database.home.slot_durable(grant.version).await.unwrap();
    let record = Record::Shard(ShardRecord::Settle { slot: grant.version.0, transaction: [9; 32], outcome: ShardOutcome::Refused, shares: Vec::new() });
    let foreign = database.home.submit(FrameBatch {
        terms: Default::default(), shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame { version: grant.terminal.unwrap(), record }],
    }).await.unwrap_err();
    assert_eq!(foreign.code, SHARD_STALE, "a Settle names its slot's transaction");
    let void = database.home.submit(FrameBatch {
        terms: Default::default(), shard: PARTICIPANT, epoch: 1, home_epoch: HOME_EPOCH, released: Vec::new(),
        frames: vec![ShardFrame { version: grant.terminal.unwrap(), record: Record::Shard(ShardRecord::Void { slot: grant.version.0 }) }],
    }).await.unwrap_err();
    assert_eq!(void.code, SHARD_STALE, "no writer appends a participant's ending");
}

/// O-M2: the coordinator's installed end decides. A fence of its epoch with no `Settle` in the log voids the slot on
/// every participant, and its late `Settle` is refused.
#[tokio::test]
async fn a_fenced_coordinator_s_unsettled_slot_is_voided_on_every_participant() {
    let (database, grant) = opened().await;
    database.home.slot_durable(grant.version).await.unwrap();
    database.home.fence(PARTICIPANT).await.unwrap();
    assert_eq!(database.home.slot_end(grant.version).await.unwrap(), SlotEnd::Voided);
    let voids: Vec<u32> = cross_frames(&database).into_iter()
        .filter(|(_, _, record)| matches!(record, ShardRecord::Void { slot } if *slot == grant.version.0))
        .map(|(stream, ..)| stream).collect();
    assert_eq!(voids.len(), 2);
    let late = settle(&database, grant, ShardOutcome::Committed, Vec::new()).await.unwrap_err();
    assert_eq!(late.code, SHARD_STALE, "no Settle of the fenced epoch lands after its fence");
}

/// A reseated home is its own installed end: a slot whose `Settle` its log does not hold is voided, each participant
/// that has not ended it is owed its `Void`, and a participant's grant appends it before it is granted.
#[tokio::test]
async fn a_reseated_home_voids_the_slots_its_log_holds_no_settle_for() {
    let (database, grant) = opened().await;
    database.home.slot_durable(grant.version).await.unwrap();
    let reseated = reseat_in_memory_home(&database.home, &database.log, FoldMeta::new([1; 16])).unwrap();
    let epoch = reseated.home_epoch();
    assert_eq!(reseated.slot_end(grant.version).await.unwrap(), SlotEnd::Voided);
    let granted = reseated.grant(ask(ShardId::HOME, epoch.0, epoch)).await.unwrap();
    assert!(granted.stream.iter().any(|frame| matches!(&frame.record, Record::Shard(ShardRecord::Void { slot }) if *slot == grant.version.0)));
    assert!(reseated.complete_through(ShardId::HOME, grant.version));
}
