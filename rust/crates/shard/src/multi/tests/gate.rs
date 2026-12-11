//! SHARD-v2 §5, V6′: a `Place` or a `Stream` gates only its two shards, a visible-class global gates every shard but home
//! in gate windows spaced `gate_window_gap` apart, and a retention-only global or a shard's failover gates nobody.

use std::time::Duration;

use super::*;
use crate::multi::gate::{GATE_WINDOW_GAP, Reach};
use crate::multi::home::reach_of;

async fn three_shards() -> Database {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    database.home.place(vec![quarter(0xc0)], ShardId(3), 1).await.unwrap();
    database
}

fn history_window() -> rtdb_history::Entry {
    rtdb_history::Entry::new(vec![rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 })
        .unwrap().into_untyped()]).unwrap()
}

/// Home's ask for `count` transactions that may write a visible-class global record.
fn global_asks(count: usize) -> GrantAsk {
    let mut asks = ask(ShardId::HOME, HOME_EPOCH.0, HOME_EPOCH);
    asks.asks = vec![Ask { floor: Timestamp(1_000), time: TimeReq::Observed(1_000), window: rtdb_tx::time_window::TimeWindow::OPEN, global: true }; count];
    asks
}

async fn release(database: &Database, versions: Vec<Version>) {
    let release = FrameBatch { terms: Default::default(),
        shard: ShardId::HOME, epoch: HOME_EPOCH.0, home_epoch: HOME_EPOCH, frames: Vec::new(), released: versions,
    };
    assert_eq!(database.home.submit(release).await.unwrap(), None);
}

#[tokio::test]
async fn a_place_between_shards_one_and_two_does_not_delay_a_grant_to_shard_three() {
    let database = three_shards().await;
    let place = Record::Shard(ShardRecord::Place { places: vec![tail_of_one()], shard: ShardId(2), epoch: 1, seat: None });
    let pending = database.home.begin_placement(place).await.unwrap();

    let granted = tokio::time::timeout(Duration::from_secs(5), database.home.grant(ask(ShardId(3), 1, HOME_EPOCH)))
        .await.expect("a Place between shards 1 and 2 holds shard 3 back by nothing").unwrap();
    assert!(granted.grants[0].version > pending.version());

    let mut giving = Box::pin(database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)));
    let mut receiving = Box::pin(database.home.grant(ask(ShardId(2), 1, HOME_EPOCH)));
    assert!(futures::poll!(giving.as_mut()).is_pending(), "the giving shard waits for the Place");
    assert!(futures::poll!(receiving.as_mut()).is_pending(), "the receiving shard waits for the Place");
    pending.commit().await.unwrap();
    giving.await.unwrap();
    receiving.await.unwrap();
}

#[tokio::test]
async fn a_shard_failover_gates_nobody() {
    let database = three_shards().await;
    let failover = Record::Shard(ShardRecord::Place { places: vec![quarter(0x40)], shard: ShardId(1), epoch: 2, seat: None });
    let pending = database.home.begin_global(failover).unwrap();
    for shard in [1, 2, 3] {
        tokio::time::timeout(Duration::from_secs(5), database.home.grant(ask(ShardId(shard), 1, HOME_EPOCH)))
            .await.expect("no shard waits for a failover's Place").unwrap();
    }
    drop(pending);
}

#[tokio::test]
async fn a_retention_only_global_gates_nobody() {
    let database = three_shards().await;
    let pending = database.home.begin_global_sections(history_window()).await.unwrap();
    for shard in [1, 2, 3] {
        tokio::time::timeout(Duration::from_secs(5), database.home.grant(ask(ShardId(shard), 1, HOME_EPOCH)))
            .await.expect("a retention-only global holds no shard back").unwrap();
    }
    pending.commit().await.unwrap();
}

#[test]
fn each_global_record_reaches_the_shards_its_class_names() {
    let database = Database::new();
    let placement = database.home.placement();
    let none = rtdb_history::Entry::default();
    let place = |places: Vec<PlaceRange>, shard: u32, epoch: u64| Record::Shard(ShardRecord::Place { places, shard: ShardId(shard), epoch, seat: None });
    let shards = |ids: &[u32]| Some(Reach::Shards(ids.iter().map(|id| ShardId(*id)).collect()));

    assert_eq!(reach_of(&placement, &place(vec![quarter(0x40)], 1, 1), &none), shards(&[1]), "a Place gates its receiver");
    assert_eq!(reach_of(&placement, &Record::Shard(ShardRecord::Stream { shard: ShardId(2), database: uuid::Uuid::nil() }), &none),
        shards(&[2]), "a Stream gates the shard it moves");
    assert_eq!(reach_of(&placement, &Record::Shard(ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 9, lease_v: 9, lease_t: 9, lease_r: 0, last_grant: rtdb_format::log_record::shard::LastGrant::Delta(Vec::new()), home_epoch: 0, fold: [0; 32] }), &none), None, "a Mark gates nobody");
    assert_eq!(reach_of(&placement, &Record::Beacon, &history_window()), None, "a retention-only record gates nobody");
    assert_eq!(reach_of(&placement, &Record::Beacon, &none), None);
}

#[test]
fn a_restore_is_of_the_visible_class() {
    let database = Database::new();
    let restored = rtdb_history::Entry::new(vec![rtdb_value::schema::Framed::encode(&rtdb_history::lineage::Restored {
        cap: 5, position: Version(1), at: rtdb_value::coord::Lsn(0), root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    }).unwrap().into_untyped()]).unwrap();
    assert_eq!(reach_of(&database.home.placement(), &Record::Beacon, &restored), Some(Reach::Visible));
}

#[tokio::test]
async fn two_erase_globals_queued_in_one_window_take_consecutive_versions() {
    let database = three_shards().await;
    let granted = database.home.grant(global_asks(2)).await.unwrap();
    let (first, second) = (granted.grants[0].version, granted.grants[1].version);
    assert_eq!(second.0, first.0 + 1, "the globals of one window sit at consecutive versions");

    for shard in [1, 2, 3] {
        let mut gated = Box::pin(database.home.grant(ask(ShardId(shard), 1, HOME_EPOCH)));
        assert!(futures::poll!(gated.as_mut()).is_pending(), "a visible-class global gates shard {shard}");
    }
    release(&database, vec![first, second]).await;
    tokio::time::timeout(Duration::from_secs(5), database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)))
        .await.expect("the window closed").unwrap();
}

#[tokio::test]
async fn a_second_window_waits_the_gap_while_a_shard_holds_a_grant() {
    let database = three_shards().await;
    let first = database.home.grant(global_asks(1)).await.unwrap().grants[0].version;
    release(&database, vec![first]).await;

    // Shard 1 is granted and has not appended: a new window would hold it back, so it waits out the gap.
    database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap();
    let mut second = Box::pin(database.home.grant(global_asks(1)));
    assert!(futures::poll!(second.as_mut()).is_pending(), "windows are spaced gate_window_gap apart");
    for _ in 0..GATE_WINDOW_GAP {
        database.home.grant(ask(ShardId(1), 1, HOME_EPOCH)).await.unwrap();
    }
    let granted = tokio::time::timeout(Duration::from_secs(5), second).await.expect("the gap is over").unwrap();
    assert!(granted.grants[0].version > first);
}

#[tokio::test]
async fn a_window_opens_at_once_when_no_shard_holds_a_grant() {
    let database = three_shards().await;
    let first = database.home.grant(global_asks(1)).await.unwrap().grants[0].version;
    release(&database, vec![first]).await;
    tokio::time::timeout(Duration::from_secs(5), database.home.grant(global_asks(1)))
        .await.expect("nobody is held back, so the gap is moot").unwrap();
}

/// A global of the erase class: an erase keyring swap's `Punctured`, a masking record, so a visible-class global (V6′).
pub(super) fn erase_global() -> rtdb_history::Entry {
    let issuer = uuid::Uuid::from_bytes([3; 16]);
    let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::Punctured {
        issuer: issuer.into(), erase: Version(1),
    }).unwrap().into_untyped();
    rtdb_history::Entry::new(vec![section]).unwrap()
}

/// SHARD-v2 §5 and A13: an erase global at `vg` is applied (shipped, stamped at `vg`) on every shard other than home
/// before any grant above `vg` to that shard: the gate holds each shard's grant until `vg` commits, and the grant
/// that follows carries the record, which the shard folds before it decides at a later version.
#[tokio::test]
async fn an_erase_global_at_vg_reaches_every_non_home_shard_before_any_grant_above_vg() {
    let database = three_shards().await;
    let pending = database.home.begin_global_sections(erase_global()).await.unwrap();
    let vg = pending.version();

    let mut gated: Vec<_> = [1, 2, 3].into_iter()
        .map(|shard| (shard, Box::pin(database.home.grant(ask(ShardId(shard), 1, HOME_EPOCH))))).collect();
    for (shard, grant) in &mut gated {
        assert!(futures::poll!(grant.as_mut()).is_pending(), "no grant to shard {shard} passes the uncommitted erase");
    }
    pending.commit().await.unwrap();
    for (shard, grant) in gated {
        let granted = tokio::time::timeout(Duration::from_secs(5), grant).await.expect("the erase committed").unwrap();
        assert!(granted.grants.iter().all(|grant| grant.version > vg), "shard {shard}: every grant it gets lies above vg");
        let shipped: Vec<_> = granted.globals.iter().map(|global| global.version).collect();
        assert!(shipped.contains(&vg), "shard {shard}: the grant ships the erase at its own version vg (A13)");
        assert!(shipped.iter().all(|version| *version < granted.grants[0].version),
            "shard {shard}: every global it must fold lies below its first grant, so it folds before it decides");
    }

    // A shard that already applied vg asks past it and is shipped nothing again.
    let mut again = ask(ShardId(1), 1, HOME_EPOCH);
    again.globals_through = vg;
    let granted = database.home.grant(again).await.unwrap();
    assert!(granted.globals.iter().all(|global| global.version > vg), "an applied erase is not shipped twice");
}
