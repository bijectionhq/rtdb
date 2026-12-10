//! SHARD-v2 R40 and R45 at home and across owners: the reservation book's one FIFO sequence under home's authority, kept
//! across a home failover; the unique-key claims of every owner assembled at one pin for an `Xact`'s decision; and an
//! uncleared constraint domain refused before any hold. Unrun: the fixtures marked guessed are written against the helpers
//! of `tests.rs` and `tests/topology.rs` as they read today.

use std::{collections::BTreeMap, num::{NonZeroU32, NonZeroU64}};

use rtdb_index::section::IndexDelta;
use rtdb_typed::{
    filter::{Predicate, ValidSelect},
    model::{Row, TableName, ValidTime},
    reservation::{AfterConflict, ClassToken, Footprint, Turn},
    submit::TableChanges,
};

use super::*;
use super::topology::slot_places;
use crate::TurnAsk;

const DATABASE: [u8; 16] = [1; 16];

fn items() -> TableName { TableName::new("app", "items").unwrap() }

/// The conflict evidence of `principal`'s attempt, whose one guard reads the rows of `items` at `place`.
fn conflict(principal: u8, place: &[u8]) -> AfterConflict {
    let predicate = Predicate {
        table: items(), places: [place.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    };
    AfterConflict::new(DATABASE, [principal; 32], 0, Ok(vec![Footprint::Predicate(predicate)]))
}

/// A decision's candidate that writes one row of `items` at `place`.
fn writes_at(place: &[u8]) -> BTreeMap<TableName, TableChanges> {
    let row = Row {
        id: b"k".to_vec(), place: place.to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
        columns: Default::default(),
    };
    BTreeMap::from([(items(), TableChanges { images: vec![(Version(9), row)], wholesale: None, expiring: Vec::new() })])
}

fn ask<'a>(principal: u8, turn: &'a Turn, now: i64, changes: &'a BTreeMap<TableName, TableChanges>, delta: &'a IndexDelta) -> TurnAsk<'a> {
    TurnAsk { database: DATABASE, principal: [principal; 32], turn, now: Timestamp(now), changes, delta }
}

fn limits() -> rtdb_typed::reservation::Limits {
    rtdb_typed::reservation::Limits { outstanding: NonZeroU32::new(8).unwrap(), attempt_lease_micros: NonZeroU64::new(1_000).unwrap() }
}

/// A database whose shard 1 owns the quarter from `0x40` and writes its own log, so home holds a durable lease (guessed: the
/// first own-log port takes one), and whose book takes reservations.
async fn booked() -> Database {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.port(ShardId(1)).await;
    database.home.ensure_lease().await.unwrap();
    database.home.set_reservation_limits(limits());
    database
}

/// SHARD-v2 R40, K1 points 3 to 5: two owners' decisions are ordered by home's one sequence. A later attempt, decided by
/// shard 1, that yields to an earlier live turn and would change its footprint is deferred until that turn lapses or settles;
/// the earlier attempt, decided by home, goes on; once it settles the later goes on; a lapsed attempt ends `Expired`.
#[tokio::test]
async fn reservations_order_two_owners_by_homes_one_sequence() {
    let database = booked().await;
    let (early, late) = (ClassToken([1; 32]), ClassToken([2; 32]));
    let first = database.home.reserve(conflict(1, b"a"), early, Timestamp(10), Timestamp(500)).await.unwrap();
    let second = database.home.reserve(conflict(2, b"a"), late, Timestamp(11), Timestamp(500)).await.unwrap();
    assert!(first.ticket.sequence() < second.ticket.sequence(), "home issues the database's one sequence");
    let (home_port, own_port) = (database.port(ShardId::HOME).await, database.port(ShardId(1)).await);
    let delta = IndexDelta::new();
    let (at_a, at_b) = (writes_at(b"a"), writes_at(b"b"));

    let later = Turn { attempt: Some(second.ticket.clone()), yields_to: [early].into() };
    let deferred = own_port.order_turn(ask(2, &later, 20, &at_a, &delta)).await.unwrap();
    assert_eq!(deferred.defer, Some(Timestamp(500)), "the later attempt yields to the earlier live turn its decision would change");
    assert_eq!(own_port.order_turn(ask(2, &later, 20, &at_b, &delta)).await.unwrap().defer, None,
        "a decision that changes nothing the earlier turn holds is not deferred");
    assert!(own_port.order_turn(ask(1, &later, 20, &at_a, &delta)).await.is_err(), "another principal's ticket is refused");

    let earlier = Turn { attempt: Some(first.ticket.clone()), yields_to: [late].into() };
    let order = home_port.order_turn(ask(1, &earlier, 21, &at_a, &delta)).await.unwrap();
    assert_eq!((order.turn, order.defer), (Some(first.ticket.sequence()), None), "nothing earlier is live ahead of the first turn");

    let mut woken = database.home.turns_changed();
    home_port.finish_turn(&first.ticket).await.unwrap();
    assert!(woken.has_changed().unwrap(), "settling a turn wakes the submissions deferred behind it");
    assert_eq!(own_port.order_turn(ask(2, &later, 22, &at_a, &delta)).await.unwrap().defer, None, "the later attempt goes on");

    let lapsed = own_port.order_turn(ask(2, &later, 600, &at_a, &delta)).await.unwrap_err();
    assert_eq!(lapsed.code, rtdb_tx::errors::RESERVATION_EXPIRED, "a lapsed attempt ends Expired, with no effect");
}

/// SHARD-v2 R40, V9′: the reservation sequence is leased in home's Mark, so a home that takes over resumes above every
/// sequence the old home could issue and no ticket names two reservations. The old home's live turns are leases, not replayed:
/// a ticket the new home does not hold is refused, definitely. (Guessed fixture: the resumed home registers shard 1 and takes
/// its own lease before it reserves.)
#[tokio::test]
async fn a_resumed_home_keeps_the_reservation_sequence_above_its_durable_bound() {
    let database = booked().await;
    let old = database.home.reserve(conflict(1, b"a"), ClassToken([1; 32]), Timestamp(10), Timestamp(500)).await.unwrap();
    assert!(database.home.version_lease().is_some(), "the old home held a durable lease");
    let resumed = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    assert!(resumed.reservation_sequence() > old.ticket.sequence(), "the sequence resumes above the durable bound");
    let stale = Turn { attempt: Some(old.ticket.clone()), yields_to: Default::default() };
    let refused = resumed.order_turn(DATABASE, [1; 32], &stale, Timestamp(11), &BTreeMap::new(), &IndexDelta::new()).unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_INVALID, "a turn of the old home is not replayed");
    resumed.registered(ShardId(1));
    resumed.ensure_lease().await.unwrap();
    resumed.set_reservation_limits(limits());
    let new = resumed.reserve(conflict(1, b"a"), ClassToken([1; 32]), Timestamp(12), Timestamp(500)).await.unwrap();
    assert!(new.ticket.sequence() > old.ticket.sequence(), "every turn issued after the takeover is ordered after every one before it");
}

/// SHARD-v2 R45: every owner of the places of the keys at the pinned predecessor is asked once for its exact unique-key claims,
/// the set survives its canonical bytes to the `Xact`'s decision, rides on the request, and an owner whose head was not
/// collected refuses the whole set. (Fixture as `an_answer_guards_kept_total_sums_the_partials_of_the_places_owners_only`:
/// shard 1 owns `moved` by `slot_places`, home owns `other`.)
#[tokio::test]
async fn unique_claims_travel_from_every_owner_of_the_keys_to_the_xacts_decision() {
    use rtdb_tx::transact::{UniqueClaim, UniqueClaims};
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let home = database.writer(ShardId::HOME, HOME_EPOCH.0).await.with_typed_places(slot_places);
    let mut one = database.writer(ShardId(1), 1).await.with_typed_places(slot_places);
    one.catch_up().await.unwrap();
    let before = one.head().cut().basis.version();
    let users = TableRef::new("app", "users");
    let claim = |place: &[u8]| UniqueClaim {
        table: users.clone(), index: "email".into(), key: b"ada".to_vec(), place: place.to_vec(), row: b"r".to_vec(), version: Version(1),
    };
    let heads = vec![(ShardId::HOME, home.head().clone()), (ShardId(1), one.head().clone())];
    let locator = rtdb_tx::typed::placer::Locator::new(home.head(), slot_places);
    let keys = vec![(users.clone(), b"moved".to_vec()), (users.clone(), b"other".to_vec())];
    let mut asked = Vec::new();
    let claims = crate::assemble_unique_claims(&heads, &database.home.placement(), &locator, before, &keys, |owner, _| {
        asked.push(owner);
        Ok(if owner == ShardId(1) { vec![claim(b"moved")] } else { Vec::new() })
    }).unwrap();
    assert_eq!(asked, vec![ShardId::HOME, ShardId(1)], "each owner of a key's place is asked once");
    assert_eq!(claims.holders(&users, "email", b"ada").map(|(owner, _)| owner).collect::<Vec<_>>(), vec![1]);
    let carried = UniqueClaims::decode(&claims.encode()).unwrap();
    assert_eq!(carried, claims, "the claims cross to the Xact's decision unchanged");
    assert!(carried.lists(0), "an owner that holds none of the keys is evidence too");
    let missing = crate::assemble_unique_claims(&heads[..1], &database.home.placement(), &locator, before, &keys, |_, _| Ok(Vec::new()));
    assert!(missing.is_err(), "an owner whose head was not collected refuses the whole set");
}
