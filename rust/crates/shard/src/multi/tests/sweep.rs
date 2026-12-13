//! An owner's automatic expiry at N > 1 (SHARD-v2 R11 on §6, R69): each owner stages its expiry delta with its own append,
//! arms its timer from its own index's minimum, nominates through the keepers' witnessed lower bound, and sweeps only the
//! rows whose cells it owns. No owner walks a head's expiry index.
//!
//! Fixture guesses (unrun, GUESSED): home's grant times sit near the writer clock's 1 000 µs, so a row expiring a
//! microsecond after its commit is due well below `LOWER`, the keepers' witnessed lower bound the log answers; `NOW` is the
//! arming wall.

use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use rtdb_typed::submit::{self as adapter, Instant};

use super::{
    expiring::{applied, judged, lasting, lasting_definition, typed},
    *,
};

const NOW: i64 = 10_000_000;
const LOWER: i64 = 5_000;

/// The typed place `far` lies at the quarter shard 2 owns; every other lies at home.
fn far_at_two(_: &HeadState, _: &TableRef, name: &[u8]) -> Place { if name == b"far" { TWO } else { Place::Home } }

fn row(place: &[u8], id: &[u8]) -> Vec<u8> { rtdb_value::place::row_key(place, id) }

/// A put of the row `id` at `place` expiring at `expires`, or never.
fn put_expiring(place: &[u8], id: &[u8], expires: Option<Instant>) -> Vec<adapter::Mutation> {
    vec![adapter::Mutation::Put {
        table: lasting(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None,
            expires, columns: Default::default(),
        },
    }]
}

/// A database whose home log's keepers witness `lower` as their lower bound, and where shard 2 owns the quarter
/// `far_at_two` names, with home's writer sweeping against `NOW`, holding a `lasting` table.
async fn sweeping(lower: Arc<AtomicI64>) -> (Database, ShardWriter) {
    let log = Arc::new(MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1))
        .with_lower(Arc::new(move || Timestamp(lower.load(Ordering::SeqCst)))));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    let database = Database::over(home, log);
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut writer = database.writer(ShardId::HOME, HOME_EPOCH.0).await
        .with_arming_clock(Arc::new(|| NOW)).with_typed_places(far_at_two);
    writer.catch_up().await.unwrap();
    let define = typed(&writer, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut writer, define).await));
    (database, writer)
}

fn indexed_rows(log: &MemoryHomeLog) -> Vec<Vec<u8>> {
    log.automatic_expiries().into_iter().map(|deadline| deadline.row.row_key).collect()
}

#[tokio::test]
async fn an_owner_stages_its_automatic_expiry_with_its_own_append() {
    let (database, mut home) = sweeping(Arc::new(AtomicI64::new(LOWER))).await;
    let put = typed(&home, 2, Vec::new(), put_expiring(b"home", b"mine", Some(Instant::At(9_000_000_000))));
    assert!(applied(&judged(&mut home, put).await));
    assert_eq!(database.log.automatic_expiries(), vec![rtdb_fold_persisted::row_deadlines::ExpiryDeadline::row(
        rtdb_history::row_deadline::RowAddress { table: lasting().table_ref(), row_key: row(b"home", b"mine") }, 9_000_000_000,
    )], "the owner's staged delta settled under the append that holds its frame (R69)");

    // A later write that ends the row's lifetime retires its deadline in its own append.
    let lifted = typed(&home, 3, Vec::new(), put_expiring(b"home", b"mine", None));
    assert!(applied(&judged(&mut home, lifted).await));
    assert!(database.log.automatic_expiries().is_empty());
}

#[tokio::test]
async fn an_owner_sweeps_only_the_rows_whose_cells_it_owns() {
    let (database, mut home) = sweeping(Arc::new(AtomicI64::new(LOWER))).await;
    let own = typed(&home, 2, Vec::new(), put_expiring(b"home", b"mine", Some(Instant::CommitTime { plus_micros: 1 })));
    assert!(applied(&judged(&mut home, own).await));
    let far = typed(&home, 3, Vec::new(), put_expiring(b"far", b"theirs", Some(Instant::CommitTime { plus_micros: 1 })));
    assert!(applied(&judged(&mut home, far).await));
    assert_eq!(indexed_rows(&database.log).len(), 2);

    assert!(home.sweep_row_expiry_page().await.unwrap(), "one page, of the row home owns");
    assert_eq!(indexed_rows(&database.log), vec![row(b"far", b"theirs")],
        "the sweep retired its own nomination in the append that deleted the row, and left the row shard 2 owns");
    assert!(!home.sweep_row_expiry_page().await.unwrap(), "a row another owner owns is never nominated here");
    assert_eq!(indexed_rows(&database.log), vec![row(b"far", b"theirs")]);
    assert!(home.row_expiry_delay().is_some_and(|delay| delay > std::time::Duration::ZERO),
        "a due expiry at a row a handoff has not released yet waits a retry, never a spin");
}

#[tokio::test]
async fn an_owner_arms_from_its_own_index_minimum_and_lowers_it_as_its_appends_arm() {
    let (_database, mut home) = sweeping(Arc::new(AtomicI64::new(LOWER))).await;
    assert_eq!(home.row_expiry_due(), Some(Timestamp(i64::MIN)), "a new writer reads its index's minimum at once");
    let later = 9_000_000_000;
    let held = typed(&home, 2, Vec::new(), put_expiring(b"home", b"later", Some(Instant::At(later))));
    assert!(applied(&judged(&mut home, held).await));
    assert!(!home.sweep_row_expiry_page().await.unwrap());
    assert_eq!(home.row_expiry_due(), Some(Timestamp(later)), "the owner arms at the minimum its own index holds");

    let sooner = 8_000_000_000;
    let earlier = typed(&home, 3, Vec::new(), put_expiring(b"home", b"sooner", Some(Instant::At(sooner))));
    assert!(applied(&judged(&mut home, earlier).await));
    assert_eq!(home.row_expiry_due(), Some(Timestamp(sooner)), "an append that arms an earlier deadline lowers the timer without a read");

    // A handoff that moved cells, or a successor that took the seat, reads the minimum again.
    home.reopen_row_expiry();
    assert_eq!(home.row_expiry_due(), Some(Timestamp(i64::MIN)));
    assert!(!home.sweep_row_expiry_page().await.unwrap());
    assert_eq!(home.row_expiry_due(), Some(Timestamp(sooner)));
}

#[tokio::test]
async fn an_owner_nominates_through_the_keepers_witnessed_lower_bound_never_the_wall() {
    let (database, mut home) = sweeping(Arc::new(AtomicI64::new(LOWER))).await;
    // The arming wall is far past this row's expiry, but the keepers have not witnessed it.
    let deadline = 20_000;
    let held = typed(&home, 2, Vec::new(), put_expiring(b"home", b"held", Some(Instant::At(deadline))));
    assert!(applied(&judged(&mut home, held).await));
    for _ in 0..4 {
        assert!(!home.sweep_row_expiry_page().await.unwrap());
    }
    assert_eq!(indexed_rows(&database.log), vec![row(b"home", b"held")], "nothing beyond the witnessed lower bound is nominated");
    assert_eq!(home.row_expiry_due(), Some(Timestamp(deadline)));
    assert!(home.row_expiry_delay().is_some_and(|delay| delay > std::time::Duration::ZERO), "the timer waits a clock retry");
}

#[tokio::test(start_paused = true)]
async fn a_seated_writer_sweeps_due_rows_without_a_client_request() {
    let (database, mut writer) = sweeping(Arc::new(AtomicI64::new(LOWER))).await;
    let put = typed(&writer, 2, Vec::new(), put_expiring(b"home", b"idle", Some(Instant::CommitTime { plus_micros: 1 })));
    assert!(applied(&judged(&mut writer, put).await));
    assert_eq!(indexed_rows(&database.log), [row(b"home", b"idle")]);

    let running = RunningShard::spawn(writer, Arc::new(crate::LocalHome(database.home.clone())), uuid::Uuid::from_bytes([1; 16]));
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !indexed_rows(&database.log).is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }).await.unwrap();
    running.halt();
}
