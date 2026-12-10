//! A shard's expiry sweep (SHARD-v2 R11 on §6): it seeks only the places the shard owns at its cut, arms its own next
//! expiry, is judged at the grant it takes, and arms again after a split moves places or a successor takes the seat.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_history::row_deadline::Edit;
use rtdb_typed::submit::{self as adapter, Instant, Key};

use super::{
    expiring::{applied, judged, lasting, lasting_definition, typed},
    *,
};

const NOW: i64 = 10_000_000;

/// The typed place `far` lies at the quarter shard 2 owns; every other lies at home.
fn far_at_two(_: &HeadState, _: &TableRef, name: &[u8]) -> Place { if name == b"far" { TWO } else { Place::Home } }

fn row(place: &[u8], id: &[u8]) -> Vec<u8> { rtdb_value::place::row_key(place, id) }

/// A put of the row `id` at `place` expiring at `expires`, with its deadline `expire` armed.
fn put_armed(place: &[u8], id: &[u8], expires: Instant) -> Vec<adapter::Mutation> {
    vec![
        adapter::Mutation::Put {
            table: lasting(),
            row: adapter::PutRow {
                id: id.to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None,
                expires: Some(expires), columns: Default::default(),
            },
        },
        adapter::Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress {
                key: Key { table: lasting().table_ref(), bytes: Bytes::from(row(place, id)) },
                role: "expire".into(),
            },
            edit: Edit::Set { at_micros: 50_000_000 },
        }),
    ]
}

/// A home writer over a database where shard 2 owns the quarter `far_at_two` names, sweeping against `NOW`, holding a
/// `lasting` table.
async fn sweeping() -> (Database, ShardWriter) {
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await
        .with_arming_clock(Arc::new(|| NOW)).with_typed_places(far_at_two);
    home.catch_up().await.unwrap();
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));
    (database, home)
}

/// Sweeps until the pass ends, and answers how many pages wrote.
async fn swept(writer: &mut ShardWriter) -> usize {
    let mut written = 0;
    for _ in 0..64 {
        if writer.sweep_expiry_page().await.unwrap() {
            written += 1;
        }
        if writer.expiry_due().is_some_and(|at| at > NOW) {
            return written;
        }
    }
    panic!("the pass did not end");
}

#[tokio::test]
async fn a_shard_s_sweep_touches_only_the_places_it_owns_at_its_cut() {
    let (database, mut home) = sweeping().await;
    // Both rows expire a microsecond after their commit, and each carries a deadline.
    let own = typed(&home, 2, Vec::new(), put_armed(b"home", b"mine", Instant::CommitTime { plus_micros: 1 }));
    assert!(applied(&judged(&mut home, own).await));
    let far = typed(&home, 3, Vec::new(), put_armed(b"far", b"theirs", Instant::CommitTime { plus_micros: 1 }));
    assert!(applied(&judged(&mut home, far).await));
    assert_eq!(database.log.row_deadlines().len(), 2);

    assert_eq!(swept(&mut home).await, 1, "one page, of the home place alone");
    let cancelled = database.log.cancelled_deadlines();
    assert_eq!(cancelled.iter().map(|due| due.row_key.clone()).collect::<Vec<_>>(), vec![row(b"home", b"mine")],
        "the sweep ended the deadline of the row it expired, in the append that deleted it (R12)");
    assert_eq!(database.log.row_deadlines().iter().map(|due| due.row_key.clone()).collect::<Vec<_>>(), vec![row(b"far", b"theirs")],
        "a place shard 2 owns is left to shard 2's sweep");
}

#[tokio::test]
async fn a_shard_arms_its_own_next_expiry_and_arms_again_after_a_split_or_a_new_seat() {
    let (database, mut home) = sweeping().await;
    let later = 9_000_000_000;
    let held = typed(&home, 2, Vec::new(), put_armed(b"home", b"later", Instant::At(later)));
    assert!(applied(&judged(&mut home, held).await));

    swept(&mut home).await;
    assert_eq!(home.expiry_due(), Some(later), "the shard arms the earliest future expiry among its own places");

    // A split moves places: the placement map's version changes, so the pass is inspected again.
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    home.catch_up().await.unwrap();
    assert_ne!(home.expiry_due(), Some(later), "a moved place ends the arming");
    swept(&mut home).await;
    assert_eq!(home.expiry_due(), Some(later), "the pass arms again from the places the shard holds now");

    // A receiver that adopts places, or a successor that takes the seat, begins with an inspection.
    home.invalidate_expiry();
    assert_ne!(home.expiry_due(), Some(later));
    swept(&mut home).await;
    assert_eq!(home.expiry_due(), Some(later));
}

#[tokio::test]
async fn a_sweep_is_judged_at_the_grant_and_never_at_the_wall_clock() {
    let (database, mut home) = sweeping().await;
    // The wall clock is far past this row's expiry, but the grant's time is not: the nominated page does not delete it.
    let held = typed(&home, 2, Vec::new(), put_armed(b"home", b"held", Instant::At(NOW - 1)));
    assert!(applied(&judged(&mut home, held).await));
    for _ in 0..4 {
        let _ = home.sweep_expiry_page().await;
    }
    assert!(database.log.cancelled_deadlines().is_empty(), "no decision reads the wall clock: the row is not yet expired at the grant");
    assert_eq!(database.log.row_deadlines().len(), 1);
}
