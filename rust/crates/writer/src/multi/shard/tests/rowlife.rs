//! A row's deadlines end with the row, in the decision that removes it (SHARD-v2 R12): a shard's append settles the
//! deadlines its frame edits atomically with the frame, in its own database, and records what a removal cancelled in the
//! receipt. A cross-shard transaction settles per participant: each copy ends the deadlines of the rows its shard owns.

use bytes::Bytes;
use rtdb_log::deadline::row::Edit;
use rtdb_tx::adapter_request::{self as adapter, Evidence, Key};

use super::{
    executor::{id_on, orders, placed, plain},
    expiring::{applied, judged, lasting, lasting_definition, put_lasting, typed},
    *,
};

const ARMED_AT: i64 = 5_000_000;

fn row(id: &[u8]) -> Vec<u8> { rtdb_format::place::row_key(b"home", id) }

/// Arms `role` of the row `id` of `lasting` at `ARMED_AT`.
fn arm(id: &[u8], role: &str) -> adapter::Mutation {
    adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress {
            key: Key { table: lasting().table_ref(), bytes: Bytes::from(row(id)) },
            role: role.into(),
        },
        edit: Edit::Set { at_micros: ARMED_AT },
    })
}

fn remove_typed(id: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Delete { table: lasting(), place: b"home".to_vec(), id: id.to_vec() }
}

/// A database whose home writer holds the row `r1` of `lasting` with its deadline `expire` armed.
async fn armed() -> (Database, ShardWriter) {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));
    let put = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", None), arm(b"r1", "expire")]);
    assert!(applied(&judged(&mut home, put).await));
    (database, home)
}

#[tokio::test]
async fn a_shard_settles_the_deadline_a_frame_arms_in_the_append_that_holds_it() {
    let (database, _home) = armed().await;
    let slots = database.log.row_deadlines();
    assert_eq!(slots.len(), 1);
    assert_eq!((slots[0].role.as_str(), slots[0].at_micros, slots[0].row_key.as_slice()), ("expire", ARMED_AT, row(b"r1").as_slice()));
    assert!(database.log.cancelled_deadlines().is_empty());
}

#[tokio::test]
async fn a_removal_on_a_shard_cancels_the_row_s_deadlines_in_its_own_decision() {
    let (database, mut home) = armed().await;
    let before = database.log.row_deadlines();
    let removal = typed(&home, 3, Vec::new(), vec![remove_typed(b"r1")]);
    let Evidence::Applied { cancelled, .. } = judged(&mut home, removal).await else { panic!("the removal applies") };
    assert_eq!(cancelled.len(), 1, "the receipt names the deadline the removal ended");
    assert_eq!((cancelled[0].address.role.as_str(), cancelled[0].armed.at_micros), ("expire", ARMED_AT));
    assert!(database.log.row_deadlines().is_empty(), "no deadline outlives its row");
    assert_eq!(database.log.cancelled_deadlines(), before, "the append that removed the row ended its deadline");
}

#[tokio::test]
async fn a_replay_of_a_shard_s_frames_derives_the_same_cancellations() {
    let (database, mut home) = armed().await;
    let removal = typed(&home, 3, Vec::new(), vec![remove_typed(b"r1")]);
    assert!(applied(&judged(&mut home, removal).await));

    let replayed = MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1));
    let frames = database.log.frames().into_iter().map(|(_, frame)| frame).collect();
    replayed.append(frames).await.unwrap();
    assert_eq!(replayed.row_deadlines(), database.log.row_deadlines());
    assert_eq!(replayed.cancelled_deadlines(), database.log.cancelled_deadlines());
    assert!(!replayed.cancelled_deadlines().is_empty());
}

/// A cross-shard transaction that removes the typed row `r1` (at home) and an `orders` row of shard 2: shard 1
/// coordinates, home and shard 2 are participants. Each participant's copy ends the deadlines of the rows it owns, and
/// the coordinator's receipt names what the removal cancelled.
#[tokio::test]
async fn a_cross_shard_removal_cancels_each_participant_s_deadlines_within_its_copy() {
    let (database, mut writers) = placed(3, plain, Arc::new(NoClaims)).await;
    let define = typed(&writers[0], 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut writers[0], define).await));
    let put = typed(&writers[0], 2, Vec::new(), vec![put_lasting(b"r1", "ada", None), arm(b"r1", "expire")]);
    assert!(applied(&judged(&mut writers[0], put).await));
    assert_eq!(database.log.row_deadlines().len(), 1);

    let order = id_on(&writers[2], ShardId(2));
    let removal = GuardedWrite {
        then: vec![
            RowEffect::Delete { table: lasting().table_ref(), ids: vec![EntityId::Binary(row(b"r1"))], valid: None },
            RowEffect::Delete { table: orders(), ids: vec![EntityId::Integer(order)], valid: None },
        ].into(),
        ..delete(b"cross-removal", ONE)
    };
    writers[1].catch_up().await.unwrap();
    let receipt = writers[1].transact(&[removal]).await.remove(0).unwrap();
    assert_eq!(receipt.cancelled_deadlines.len(), 1, "the coordinator's receipt names the deadline a participant's row ended");
    assert_eq!(receipt.cancelled_deadlines[0].armed.at_micros, ARMED_AT);
    assert!(database.log.row_deadlines().is_empty(), "home's copy ended the deadline of the row home owns");
    assert_eq!(database.log.cancelled_deadlines().len(), 1);
}

/// A write that arms a deadline sits in the append of its neighbours, and the append settles the frames in order
/// (SHARD-v2 R16): the plain writes before and after it land in the same append, at consecutive positions.
#[tokio::test]
async fn a_deadline_write_and_a_plain_write_on_one_shard_share_an_append_and_settle_in_order() {
    let (database, mut home) = armed().await;
    let before = database.log.frames().len();
    let requests = [
        typed(&home, 3, Vec::new(), vec![put_lasting(b"r2", "bob", None)]),
        typed(&home, 4, Vec::new(), vec![put_lasting(b"r3", "cy", None), arm(b"r3", "expire")]),
        typed(&home, 5, Vec::new(), vec![put_lasting(b"r4", "di", None)]),
    ];
    let replies = home.run(&requests).await;
    assert!(replies.iter().all(|reply| reply.as_ref().is_ok_and(|reply| reply.adapter.as_ref().is_some_and(applied))));

    let appended = database.log.frames().len() - before;
    assert!(appended >= 3, "every request of the batch left a frame");
    assert_eq!(database.log.append_sizes().last().copied(), Some(appended), "the deadline write shares one append with its neighbours");
    let positions = database.log.frames().into_iter().map(|(at, _)| at.0).collect::<Vec<_>>();
    assert!(positions.windows(2).all(|pair| pair[1] == pair[0] + 1), "the frames hold consecutive positions");
    let slots = database.log.row_deadlines();
    assert_eq!(slots.iter().map(|slot| slot.row_key.clone()).collect::<Vec<_>>(), vec![row(b"r1"), row(b"r3")]);
}

/// A removal staged after an arm in the same batch sees it: the arm and the removal land in one append, the receipt
/// names the deadline the arm made, and no slot outlives the row (SHARD-v2 R16).
#[tokio::test]
async fn a_cancellation_staged_after_an_arm_in_the_same_batch_sees_it() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));

    let requests = [
        typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", None), arm(b"r1", "expire")]),
        typed(&home, 3, Vec::new(), vec![remove_typed(b"r1")]),
    ];
    let mut replies = home.run(&requests).await;
    let removal = replies.remove(1).unwrap().adapter.expect("a typed submission answers its evidence");
    assert!(applied(&replies.remove(0).unwrap().adapter.unwrap()));
    let Evidence::Applied { cancelled, .. } = removal else { panic!("the removal applies") };
    assert_eq!(cancelled.len(), 1, "the removal sees the deadline the earlier write of its batch armed");
    assert_eq!((cancelled[0].address.role.as_str(), cancelled[0].armed.at_micros), ("expire", ARMED_AT));
    assert_eq!(database.log.append_sizes().last().copied(), Some(2), "the arm and the removal share one append");
    assert!(database.log.row_deadlines().is_empty(), "no deadline outlives its row");
    assert_eq!(database.log.cancelled_deadlines().len(), 1);
}
