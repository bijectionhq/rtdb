//! SHARD-v2 R40 and R45 at home and across owners: the reservation book's one FIFO sequence under home's authority, kept
//! across a home failover; the unique-key claims of every owner assembled at one pin for an `Xact`'s decision; and an
//! uncleared constraint domain refused before any hold. Unrun: the fixtures marked guessed are written against the helpers
//! of `tests.rs` and `tests/topology.rs` as they read today.

use std::{collections::BTreeMap, num::{NonZeroU32, NonZeroU64}};

use rtdb_index::section::IndexDelta;
use rtdb_typed::{
    filter::{Predicate, ValidSelect},
    model::{Row, TableName, ValidTime},
    reservation::{AfterConflict, Requirement, Standing, Footprint, Turn},
    submit::TableChanges,
};

use rtdb_format::log_record::{Record, shard::{ReservationEvent, ShardRecord}};

use super::*;
use super::topology::slot_places;
use crate::TurnAsk;

const DATABASE: [u8; 16] = [1; 16];

fn items() -> TableName { TableName::new("app", "items").unwrap() }

/// The conflict evidence of `principal`'s attempt, whose one guard reads the rows of `items` at `place`.
fn conflict(principal: u8, place: &[u8]) -> AfterConflict { conflict_at(principal, place, 0) }

/// [`conflict`] of an attempt decided under the incarnation `incarnation`.
fn conflict_at(principal: u8, place: &[u8], incarnation: u64) -> AfterConflict {
    let predicate = Predicate {
        table: items(), places: [place.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    };
    AfterConflict::new(DATABASE, [principal; 32], incarnation, Ok(vec![Footprint::Predicate(predicate)]))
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

/// The deployment's policy: eight turns of one attempt lease each, which neither stock binds below.
fn limits() -> rtdb_writer::turns::ReservationLimitsSource {
    stocked(8, 8_000, 8, 8_000)
}

/// A fixed policy of a 1 000 µs attempt lease, `holder` turns and `holder_lease` µs per holder label, and `tier` turns and
/// `tier_lease` µs for the database.
fn stocked(holder: u32, holder_lease: u64, tier: u32, tier_lease: u64) -> rtdb_writer::turns::ReservationLimitsSource {
    use rtdb_typed::reservation::{ChargingLimits, StockLimit};
    let stock = |count, lease| StockLimit { count: NonZeroU32::new(count).unwrap(), lease_micros: NonZeroU64::new(lease).unwrap() };
    rtdb_writer::turns::ReservationLimitsSource::fixed(Some(ChargingLimits {
        attempt_lease_micros: NonZeroU64::new(1_000).unwrap(), holder: stock(holder, holder_lease), tier: stock(tier, tier_lease),
    }))
}

/// A database whose shard 1 owns the quarter from `0x40` and writes its own log, so home holds a durable lease (guessed: the
/// first own-log port takes one), and whose book takes reservations.
async fn booked() -> Database {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.port(ShardId(1)).await;
    database.home.ensure_lease().await.unwrap();
    database.home.set_reservation_policy(limits());
    database
}

/// SHARD-v2 R40, K1 points 3 to 5: two owners' decisions are ordered by home's one sequence. A later attempt, decided by
/// shard 1, that yields to an earlier live turn and would change its footprint is deferred until that turn lapses or settles;
/// the earlier attempt, decided by home, goes on; once it settles the later goes on; a lapsed attempt ends `Expired`.
#[tokio::test]
async fn reservations_order_two_owners_by_homes_one_sequence() {
    let database = booked().await;
    let (early, late) = (Requirement::clauses(&[[[1; 32]]], |set| set).unwrap(), Requirement::clauses(&[[[2; 32]]], |set| set).unwrap());
    let first = database.home.reserve(conflict(1, b"a"), early.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    let second = database.home.reserve(conflict(2, b"a"), late.clone(), Timestamp(11), Timestamp(500)).await.unwrap();
    assert!(first.ticket.sequence() < second.ticket.sequence(), "home issues the database's one sequence");
    let (home_port, own_port) = (database.port(ShardId::HOME).await, database.port(ShardId(1)).await);
    let delta = IndexDelta::new();
    let (at_a, at_b) = (writes_at(b"a"), writes_at(b"b"));

    let later = Turn { attempt: Some(second.ticket.clone()), standing: Standing::new(early.sets(), |set| set.tokens()).unwrap() };
    let deferred = own_port.order_turn(ask(2, &later, 20, &at_a, &delta)).await.unwrap();
    assert_eq!(deferred.defer, Some(Timestamp(500)), "the later attempt yields to the earlier live turn its decision would change");
    assert_eq!(own_port.order_turn(ask(2, &later, 20, &at_b, &delta)).await.unwrap().defer, None,
        "a decision that changes nothing the earlier turn holds is not deferred");
    assert!(own_port.order_turn(ask(1, &later, 20, &at_a, &delta)).await.is_err(), "another principal's ticket is refused");

    let earlier = Turn { attempt: Some(first.ticket.clone()), standing: Standing::new(late.sets(), |set| set.tokens()).unwrap() };
    let order = home_port.order_turn(ask(1, &earlier, 21, &at_a, &delta)).await.unwrap();
    assert_eq!((order.turn, order.defer), (Some(first.ticket.sequence()), None), "nothing earlier is live ahead of the first turn");

    let mut woken = database.home.turns_changed();
    home_port.finish_turn(&first.ticket).await.unwrap();
    assert!(woken.has_changed().unwrap(), "settling a turn wakes the submissions deferred behind it");
    assert_eq!(own_port.order_turn(ask(2, &later, 22, &at_a, &delta)).await.unwrap().defer, None, "the later attempt goes on");

    let lapsed = own_port.order_turn(ask(2, &later, 600, &at_a, &delta)).await.unwrap_err();
    assert_eq!(lapsed.code, rtdb_tx::errors::RESERVATION_EXPIRED, "a lapsed attempt ends Expired, with no effect");
}

/// SHARD-v2 R81: an owner reads home's book through its port's `check_turn` and judges its candidate itself, so it can add the
/// certified predecessor occupancy of its census probes; with none, the judgement is exactly the book's own `order_turn`.
/// (Fixture guessed, unrun: the census-premise rivals and split-place occupancy are covered by the owed end-to-end test.)
#[tokio::test]
async fn an_owner_judges_home_books_check_as_order_turn_does_without_occupancy() {
    let database = booked().await;
    let (early, late) = (Requirement::clauses(&[[[1; 32]]], |set| set).unwrap(), Requirement::clauses(&[[[2; 32]]], |set| set).unwrap());
    database.home.reserve(conflict(1, b"a"), early.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    let second = database.home.reserve(conflict(2, b"a"), late, Timestamp(11), Timestamp(500)).await.unwrap();
    let own_port = database.port(ShardId(1)).await;
    let delta = IndexDelta::new();
    let later = Turn { attempt: Some(second.ticket.clone()), standing: Standing::new(early.sets(), |set| set.tokens()).unwrap() };
    for changes in [writes_at(b"a"), writes_at(b"b")] {
        let asked = ask(2, &later, 20, &changes, &delta);
        let check = own_port.check_turn(asked.check()).await.unwrap();
        assert!(check.occupancy_probes(&delta).is_empty(), "an empty delta puts nothing inside a census interval");
        let judged = check.defer_with_occupancy(&changes, &delta, &std::collections::BTreeSet::new());
        assert_eq!(judged, own_port.order_turn(asked).await.unwrap().defer, "the owner's judgement is the book's");
    }
}

/// Waits until home's log holds a reservation record `wanted` accepts: home records a settled or lapsed turn in the background,
/// after the call that ended it answered.
async fn recorded(database: &Database, wanted: impl Fn(&ReservationEvent) -> bool) {
    for _ in 0..500 {
        let landed = database.log.frames().iter()
            .any(|(_, frame)| matches!(&frame.record, Record::Shard(ShardRecord::Reservation { event, .. }) if wanted(event)));
        if landed {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("home's log never held the reservation record");
}

/// A home that takes over `database`'s log: the book it rebuilds is the one its log's records hold. (Guessed fixture: as the
/// takeover of `a_resumed_home_keeps_the_reservation_sequence_above_its_durable_bound` was, plus the limits, which are not durable.)
async fn taken_over(database: &Database) -> Arc<Home> {
    let resumed = reseat_in_memory_home(&database.home, &database.log, DbHead::genesis([1; 16])).unwrap();
    resumed.registered(ShardId(1));
    resumed.ensure_lease().await.unwrap();
    resumed.set_reservation_policy(limits());
    resumed
}

/// SHARD-v2 R40, V9′, K1 point 3: the book is durable. Two reservations are turns of home's log; a home that takes over
/// rebuilds them in their FIFO order and honours the old ticket, so a holder is not requeued behind a turn issued after its own, and
/// the sequence resumes above every turn and every bound the old home could issue. (Guessed fixture: the resumed home registers
/// shard 1 and takes its own lease before it reserves.)
#[tokio::test]
async fn the_book_survives_home_failover_in_fifo_order_and_an_old_ticket_is_honoured() {
    let database = booked().await;
    let (early, late) = (Requirement::clauses(&[[[1; 32]]], |set| set).unwrap(), Requirement::clauses(&[[[2; 32]]], |set| set).unwrap());
    let first = database.home.reserve(conflict(1, b"a"), early.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    let second = database.home.reserve(conflict(2, b"a"), late.clone(), Timestamp(11), Timestamp(500)).await.unwrap();
    assert!(database.home.version_lease().is_some(), "the old home held a durable lease");
    let resumed = taken_over(&database).await;
    assert_eq!(resumed.live_turns(), vec![first.ticket.sequence(), second.ticket.sequence()], "the book is replayed in FIFO order");
    assert!(resumed.reservation_sequence() >= second.ticket.sequence(), "the sequence resumes above every turn");

    let delta = IndexDelta::new();
    let at_a = writes_at(b"a");
    let honoured = Turn { attempt: Some(first.ticket.clone()), standing: Standing::new(late.sets(), |set| set.tokens()).unwrap() };
    let order = resumed.order_turn(DATABASE, [1; 32], &honoured, Timestamp(20), &at_a, &delta).unwrap();
    assert_eq!((order.turn, order.defer), (Some(first.ticket.sequence()), None), "the old ticket is honoured, first in line");
    let queued = Turn { attempt: Some(second.ticket.clone()), standing: Standing::new(early.sets(), |set| set.tokens()).unwrap() };
    let behind = resumed.order_turn(DATABASE, [2; 32], &queued, Timestamp(20), &at_a, &delta).unwrap();
    assert_eq!(behind.defer, Some(Timestamp(500)), "the later holder still waits behind the earlier turn, as before the failover");
    let stranger = Turn { attempt: Some(first.ticket.clone()), standing: Default::default() };
    let refused = resumed.order_turn(DATABASE, [9; 32], &stranger, Timestamp(20), &BTreeMap::new(), &delta).unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_INVALID, "another principal's claim on the ticket is refused");

    let new = resumed.reserve(conflict(3, b"a"), late.clone(), Timestamp(21), Timestamp(500)).await.unwrap();
    assert!(new.ticket.sequence() > second.ticket.sequence(), "every turn issued after the takeover is ordered after every one before it");
}

/// SHARD-v2 R40: a turn that lapsed, and a turn that settled, are gone after a replay: home records each, once it learns of it,
/// and the book a later home rebuilds holds neither. A lapse is judged on the time the caller witnessed. (Guessed fixture.)
#[tokio::test]
async fn a_lapsed_or_settled_reservation_is_gone_after_replay() {
    let database = booked().await;
    let early = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let lapsing = database.home.reserve(conflict(1, b"a"), early.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    let settling = database.home.reserve(conflict(2, b"b"), early.clone(), Timestamp(11), Timestamp(900)).await.unwrap();
    let port = database.port(ShardId::HOME).await;
    port.finish_turn(&settling.ticket).await.unwrap();
    recorded(&database, |event| matches!(event, ReservationEvent::Ended)).await;
    let ticket = Turn { attempt: Some(lapsing.ticket.clone()), standing: Default::default() };
    let late = database.home.order_turn(DATABASE, [1; 32], &ticket, Timestamp(600), &BTreeMap::new(), &IndexDelta::new()).unwrap_err();
    assert_eq!(late.code, rtdb_tx::errors::RESERVATION_EXPIRED, "a lapsed attempt ends Expired");
    recorded(&database, |event| matches!(event, ReservationEvent::Lapsed)).await;
    let resumed = taken_over(&database).await;
    assert!(resumed.live_turns().is_empty(), "neither the lapsed turn nor the settled one is replayed");
    let stale = Turn { attempt: Some(lapsing.ticket.clone()), standing: Default::default() };
    let gone = resumed.order_turn(DATABASE, [1; 32], &stale, Timestamp(11), &BTreeMap::new(), &IndexDelta::new()).unwrap_err();
    assert_eq!(gone.code, rtdb_tx::errors::RESERVATION_INVALID, "the new home holds no turn for the ticket");
}

/// SHARD-v2 R40: a turn whose `Lapsed` record no home wrote (home stopped first) still lapses on replay at its own instant, judged
/// on the time the new home's callers witnessed, so no holder is requeued indefinitely. (Guessed fixture.)
#[tokio::test]
async fn an_unrecorded_lapse_ends_on_replay_at_the_turns_own_instant() {
    let database = booked().await;
    let held = database.home.reserve(conflict(1, b"a"), Requirement::clauses(&[[[1; 32]]], |set| set).unwrap(), Timestamp(10), Timestamp(500)).await.unwrap();
    let resumed = taken_over(&database).await;
    assert_eq!(resumed.live_turns(), vec![held.ticket.sequence()]);
    let turn = Turn { attempt: Some(held.ticket.clone()), standing: Default::default() };
    let lapsed = resumed.order_turn(DATABASE, [1; 32], &turn, Timestamp(500), &BTreeMap::new(), &IndexDelta::new()).unwrap_err();
    assert_eq!(lapsed.code, rtdb_tx::errors::RESERVATION_EXPIRED);
    assert!(resumed.live_turns().is_empty(), "the replayed turn lapsed at its own instant");
}

/// The conflict of `principal`'s attempt as a hosted redemption: the deciding identity `(predecessor 0, attempt)` its seal authenticates.
fn deciding(principal: u8, place: &[u8], attempt: u8) -> AfterConflict {
    conflict(principal, place).redeeming(rtdb_typed::reservation::ConflictId { predecessor: 0, attempt: [attempt; 32] })
}

/// SHARD-v2 R40: a ticket is single use across concurrent requests. Eight requests redeem one deciding conflict at home at once:
/// exactly one wins and holds the one turn; every other is either refused `reservation-redeemed` while the record is in flight or,
/// once it is durable, replays the winner's own grant (same attempt, same caller), and none issues a second turn. (Guessed
/// fixture: predecessor 0 is of the database's one incarnation, 0.)
#[tokio::test]
async fn concurrent_redemptions_of_one_conflict_have_exactly_one_winner() {
    let database = booked().await;
    let class = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let racers: Vec<_> = (0..8).map(|_| {
        let home = Arc::clone(&database.home);
        let requirement = class.clone();
        tokio::spawn(async move { home.redeem_conflict(deciding(1, b"a", 7), requirement, Timestamp(10), Timestamp(500)).await })
    }).collect();
    let mut won = Vec::new();
    let mut refused = 0;
    for racer in racers {
        match racer.await.unwrap() {
            Ok(grant) => won.push(grant),
            Err(error) => {
                assert_eq!(error.code, rtdb_tx::errors::RESERVATION_REDEEMED, "a loser is refused with the typed code");
                refused += 1;
            }
        }
    }
    assert_eq!(won.len() + refused, 8);
    assert!(won.iter().all(|grant| grant.ticket.sequence() == won[0].ticket.sequence()), "every success is the one turn: a replay is never a second");
    assert_eq!(database.home.live_turns(), vec![won[0].ticket.sequence()], "the one winner holds the one turn");
    let again = database.home.redeem_conflict(deciding(1, b"a", 8), class.clone(), Timestamp(11), Timestamp(500)).await.unwrap_err();
    assert_eq!(again.code, rtdb_tx::errors::RESERVATION_REDEEMED, "the same caller with a different attempt is refused");
    let other = database.home.redeem_conflict(deciding(3, b"a", 8), class.clone(), Timestamp(11), Timestamp(500)).await.unwrap();
    assert!(other.ticket.sequence() > won[0].ticket.sequence(), "another caller's conflict is its own redemption");
    let plain = database.home.redeem_conflict(conflict(1, b"a"), class.clone(), Timestamp(12), Timestamp(500)).await.unwrap_err();
    assert_eq!(plain.code, rtdb_tx::errors::RESERVATION_INVALID, "a conflict with no deciding identity cannot be redeemed");
}

/// SHARD-v2 R40, V9′: the consumption is home's record. A home that takes over replays the same attempt's original grant (a lost
/// reply), whether its turn is still live, settled or lapsed, never a fresh one, refuses a different caller of the identity, and
/// honours the winner's ticket in its original place. (Guessed fixture: `taken_over`.)
#[tokio::test]
async fn a_redeemed_conflict_stays_redeemed_across_a_failover() {
    let database = booked().await;
    let class = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let first = database.home.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    let settled = database.home.redeem_conflict(deciding(2, b"b", 9), class.clone(), Timestamp(11), Timestamp(900)).await.unwrap();
    database.port(ShardId::HOME).await.finish_turn(&settled.ticket).await.unwrap();
    recorded(&database, |event| matches!(event, ReservationEvent::Ended)).await;

    let resumed = taken_over(&database).await;
    assert_eq!(resumed.live_turns(), vec![first.ticket.sequence()], "the winner's turn is replayed, the settled one is not");
    for (principal, attempt, place, granted) in [(1, 7, b"a", &first), (2, 9, b"b", &settled)] {
        let again = resumed.redeem_conflict(deciding(principal, place, attempt), class.clone(), Timestamp(20), Timestamp(500)).await.unwrap();
        assert_eq!((again.ticket.sequence(), again.lapse, again.lease_micros), (granted.ticket.sequence(), granted.lapse, granted.lease_micros),
            "the new home replays the original grant, live turn or settled, never a fresh one");
        let stranger = resumed.redeem_conflict(deciding(principal + 10, place, attempt), class.clone(), Timestamp(20), Timestamp(500)).await.unwrap_err();
        assert_eq!(stranger.code, rtdb_tx::errors::RESERVATION_REDEEMED, "another caller of the identity is refused");
    }
    assert_eq!(resumed.live_turns(), vec![first.ticket.sequence()], "a replay reopens no settled turn and issues no turn");
    let honoured = Turn { attempt: Some(first.ticket.clone()), standing: Default::default() };
    let order = resumed.order_turn(DATABASE, [1; 32], &honoured, Timestamp(21), &BTreeMap::new(), &IndexDelta::new()).unwrap();
    assert_eq!(order.turn, Some(first.ticket.sequence()), "the winner's ticket is honoured by the new home");
    let fresh = resumed.redeem_conflict(deciding(3, b"a", 10), class.clone(), Timestamp(22), Timestamp(500)).await.unwrap();
    assert!(fresh.ticket.sequence() > settled.ticket.sequence(), "a new redemption is ordered after every turn before the takeover");

    let lapsed = taken_over(&database).await;
    let after = lapsed.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(5_000), Timestamp(9_000)).await.unwrap();
    assert_eq!(after.ticket.sequence(), first.ticket.sequence(), "a lapsed turn's conflict replays its original grant, not a fresh turn");
    let expired = Turn { attempt: Some(after.ticket.clone()), standing: Default::default() };
    assert!(lapsed.order_turn(DATABASE, [1; 32], &expired, Timestamp(5_000), &BTreeMap::new(), &IndexDelta::new()).is_err(),
        "the replayed ticket of a lapsed turn is refused Expired by the book: the turn is not reopened");
    assert!(lapsed.live_turns().is_empty(), "the replay did not reopen the lapsed turn");
}

/// SHARD-v2 R40: a lost reply replays. The same attempt of the same caller gets the original grant again, live and after its turn
/// settled (a settled turn is not reopened), and a second caller of the identity is refused.
#[tokio::test]
async fn a_lost_reply_replays_the_original_grant_and_another_caller_is_refused() {
    let database = booked().await;
    let class = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let first = database.home.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    let again = database.home.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(11), Timestamp(900)).await.unwrap();
    assert_eq!((again.ticket.sequence(), again.lapse, again.lease_micros), (first.ticket.sequence(), first.lapse, first.lease_micros));
    assert_eq!(database.home.live_turns(), vec![first.ticket.sequence()], "a replay holds no second turn");
    let stranger = database.home.redeem_conflict(deciding(2, b"a", 7), class.clone(), Timestamp(11), Timestamp(900)).await.unwrap_err();
    assert_eq!(stranger.code, rtdb_tx::errors::RESERVATION_REDEEMED, "a different caller of the identity is refused");
    let new_attempt = database.home.redeem_conflict(deciding(1, b"a", 8), class.clone(), Timestamp(11), Timestamp(900)).await.unwrap_err();
    assert_eq!(new_attempt.code, rtdb_tx::errors::RESERVATION_REDEEMED, "the same caller with a different attempt is refused");

    database.port(ShardId::HOME).await.finish_turn(&first.ticket).await.unwrap();
    recorded(&database, |event| matches!(event, ReservationEvent::Ended)).await;
    let settled = database.home.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(12), Timestamp(900)).await.unwrap();
    assert_eq!(settled.ticket.sequence(), first.ticket.sequence(), "a settled turn replays its grant, never a fresh one");
    assert!(database.home.live_turns().is_empty(), "the replay does not reopen the settled turn");
    let after_settle = database.home.redeem_conflict(deciding(1, b"a", 8), class.clone(), Timestamp(13), Timestamp(900)).await.unwrap_err();
    assert_eq!(after_settle.code, rtdb_tx::errors::RESERVATION_REDEEMED, "a settled turn does not free the caller for a new attempt");
}

/// SHARD-v2 R40: a redemption that home refuses before it grants (an incarnation that is not the database's, a footprint of more
/// than the one deciding guard) consumes nothing, so the same conflict redeems once it is whole. (Guessed fixture.)
#[tokio::test]
async fn a_refused_redemption_consumes_nothing() {
    let database = booked().await;
    let class = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let predicate = |place: &[u8]| Footprint::Predicate(Predicate {
        table: items(), places: [place.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    });
    let id = rtdb_typed::reservation::ConflictId { predecessor: 0, attempt: [7; 32] };
    let two = AfterConflict::new(DATABASE, [1; 32], 0, Ok(vec![predicate(b"a"), predicate(b"b")])).redeeming(id);
    let refused = database.home.redeem_conflict(two, class.clone(), Timestamp(10), Timestamp(500)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_FOOTPRINT, "a redemption holds the one guard it conflicted on");
    let stranger = AfterConflict::new(DATABASE, [1; 32], 9, Ok(vec![predicate(b"a")])).redeeming(id);
    let refused = database.home.redeem_conflict(stranger, class.clone(), Timestamp(10), Timestamp(500)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_INVALID, "another incarnation's evidence is refused");
    let granted = database.home.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    assert_eq!(database.home.live_turns(), vec![granted.ticket.sequence()], "the refusals consumed nothing");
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

/// SHARD-v2 R40 at N > 1: the writer's authority over home's durable book (`Plane::turns`, [`crate::HomeTurns`]) reserves,
/// checks and ends a turn in home's one sequence, on the authority's own clock: the requester names only its deadline, which
/// shortens its turn and never lengthens the lease; a lapsed turn is judged on the authority's time, not on anything the request
/// carried. (Guessed fixture: `booked()`'s home has witnessed nothing, so the ticked clock alone judges.)
#[tokio::test]
async fn the_writers_authority_reserves_checks_and_ends_a_turn_in_homes_book_on_its_own_time() {
    use rtdb_writer::turns::TurnAuthority;
    let database = booked().await;
    let ticks = Arc::new(std::sync::atomic::AtomicI64::new(10));
    let read = Arc::clone(&ticks);
    let authority = crate::HomeTurns::with_clock(
        Arc::clone(&database.home), Arc::new(move || Timestamp(read.load(std::sync::atomic::Ordering::SeqCst))),
    );
    let (early, late) = (Requirement::clauses(&[[[1; 32]]], |set| set).unwrap(), Requirement::clauses(&[[[2; 32]]], |set| set).unwrap());
    let first = authority.reserve(conflict(1, b"a"), early.clone(), Timestamp(50_000)).await.unwrap();
    assert_eq!(first.lapse, Timestamp(1_010), "a deadline past the attempt lease cannot lengthen the turn");
    let second = authority.reserve(conflict(2, b"a"), late.clone(), Timestamp(100)).await.unwrap();
    assert_eq!(second.lapse, Timestamp(100), "the requester's deadline shortens its own turn");
    assert_eq!(database.home.live_turns(), vec![first.ticket.sequence(), second.ticket.sequence()], "both turns are in home's book");

    let queued = Turn { attempt: Some(second.ticket.clone()), standing: Standing::new(early.sets(), |set| set.tokens()).unwrap() };
    let check = authority.check_turn([2; 32], &queued).unwrap();
    assert_eq!(check.rivals.iter().map(|rival| rival.sequence).collect::<Vec<_>>(), vec![first.ticket.sequence()],
        "home's book answers the earlier live turn the later attempt yields to");
    authority.end_turn(&first.ticket);
    assert_eq!(database.home.live_turns(), vec![second.ticket.sequence()], "EndTurn ends the settled attempt's turn in home's book");

    ticks.store(200, std::sync::atomic::Ordering::SeqCst);
    let lapsed = authority.check_turn([2; 32], &queued).unwrap_err();
    assert_eq!(lapsed.code, rtdb_tx::errors::RESERVATION_EXPIRED, "the authority's own time lapses the turn");
    recorded(&database, |event| matches!(event, ReservationEvent::Lapsed)).await;
}

/// SHARD-v2 R40: a turn lapses on the time the effects port gives floored at the keepers' witness. The runtime's authority
/// reads no clock (`HomeTurns::new`), so a caller cannot keep a turn alive past the witnessed bound whatever time it names.
/// (Guessed fixture: `booked()` over a home whose log's witnessed lower bound a test moves, as
/// `home_refuses_at_its_append_a_batch_whose_decision_the_witnessed_lower_bound_shows_late` does.)
#[tokio::test]
async fn a_caller_whose_clock_stands_still_cannot_keep_a_turn_alive_past_the_witnessed_bound() {
    use rtdb_writer::turns::TurnAuthority;
    let lower = Arc::new(std::sync::atomic::AtomicI64::new(10));
    let read = Arc::clone(&lower);
    let log = Arc::new(crate::MemoryHomeLog::starting_at(logkeeper_contract::Lsn(1))
        .with_lower(Arc::new(move || Timestamp(read.load(std::sync::atomic::Ordering::SeqCst)))));
    let home = Home::new(Arc::clone(&log) as Arc<dyn crate::HomeLog>, rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    let database = Database::over(home, log);
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    database.port(ShardId(1)).await;
    database.home.ensure_lease().await.unwrap();
    database.home.set_reservation_policy(limits());

    let authority = crate::HomeTurns::new(Arc::clone(&database.home));
    let held = authority.reserve(conflict(1, b"a"), Requirement::clauses(&[[[1; 32]]], |set| set).unwrap(), Timestamp(500)).await.unwrap();
    let turn = Turn { attempt: Some(held.ticket.clone()), standing: Default::default() };
    assert!(authority.check_turn([1; 32], &turn).is_ok(), "live below the witnessed bound");
    lower.store(600, std::sync::atomic::Ordering::SeqCst);
    let lapsed = authority.check_turn([1; 32], &turn).unwrap_err();
    assert_eq!(lapsed.code, rtdb_tx::errors::RESERVATION_EXPIRED, "the witnessed bound lapses a turn whatever clock the caller reads");
}

/// SHARD-v2 R40 (wr-order handoff): home charges each fresh redemption against both stocks of the live policy, after the replay
/// lookup. The holder label (principal and class) and the database tier each refuse in count and in lease time with the typed
/// stock exhaustion; a replay of a granted conflict is answered even with every stock spent; a settled turn releases its charge
/// once; and a home that takes over charges the original lease the `Redeemed` record carries. (Guessed fixture: predecessor 0 is of
/// the database's one incarnation; the policy is fixed rather than read from Control.) Unrun.
#[tokio::test]
async fn home_charges_both_stocks_after_the_replay_lookup_and_releases_them_once() {
    use rtdb_typed::reservation::Refusal;
    use rtdb_value::error::{ReservationLimit, ReservationStock, ReservationStockExhaustion};

    let exhausted = |error: rtdb_value::error::Anomaly, stock, limit| {
        let expected = rtdb_tx::transact::reservation_refused(Refusal::StockExhausted(ReservationStockExhaustion { stock, limit }));
        assert_eq!((&error.code, error.to_string()), (&expected.code, expected.to_string()),
            "the refusal names the exhausted stock and the limit that set it");
    };
    let class = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let other = Requirement::clauses(&[[[2; 32]]], |set| set).unwrap();

    // Holder count: one live turn per holder label, three for the database.
    let database = booked().await;
    database.home.set_reservation_policy(stocked(1, 8_000, 3, 8_000));
    let held = database.home.redeem_conflict(deciding(1, b"a", 1), class.clone(), Timestamp(10), Timestamp(5_000)).await.unwrap();
    exhausted(database.home.redeem_conflict(deciding(1, b"b", 2), class.clone(), Timestamp(11), Timestamp(5_000)).await.unwrap_err(),
        ReservationStock::Count, ReservationLimit::HolderLabel);
    database.home.redeem_conflict(deciding(1, b"c", 3), other.clone(), Timestamp(12), Timestamp(5_000)).await
        .expect("another class of the same principal is another holder label");
    database.home.redeem_conflict(deciding(2, b"d", 4), class.clone(), Timestamp(13), Timestamp(5_000)).await
        .expect("another principal of the same class is another holder label");
    // Tier count: the database's three turns are live.
    exhausted(database.home.redeem_conflict(deciding(3, b"e", 5), class.clone(), Timestamp(14), Timestamp(5_000)).await.unwrap_err(),
        ReservationStock::Count, ReservationLimit::Tier);
    // A replay is answered before any stock is judged, and spends nothing.
    let replayed = database.home.redeem_conflict(deciding(1, b"a", 1), class.clone(), Timestamp(15), Timestamp(5_000)).await.unwrap();
    assert_eq!(replayed.ticket.sequence(), held.ticket.sequence(), "a lost reply replays its grant with every stock spent");
    // Settlement releases the holder's charge once; the refusals above recorded nothing and hold no charge.
    database.port(ShardId::HOME).await.finish_turn(&held.ticket).await.unwrap();
    database.port(ShardId::HOME).await.finish_turn(&held.ticket).await.unwrap();
    database.home.redeem_conflict(deciding(1, b"b", 6), class.clone(), Timestamp(16), Timestamp(5_000)).await
        .expect("the settled turn released its holder and tier charge");
    exhausted(database.home.redeem_conflict(deciding(4, b"f", 7), class.clone(), Timestamp(17), Timestamp(5_000)).await.unwrap_err(),
        ReservationStock::Count, ReservationLimit::Tier);

    // Lease time: each turn is charged its admitted lease (at most the 1 000 µs attempt lease); the holder label holds 1 500 µs and
    // the tier 2 500 µs.
    let database = booked().await;
    database.home.set_reservation_policy(stocked(8, 1_500, 8, 2_500));
    let first = database.home.redeem_conflict(deciding(1, b"a", 1), class.clone(), Timestamp(10), Timestamp(50_000)).await.unwrap();
    assert_eq!(first.lease_micros, 1_000);
    exhausted(database.home.redeem_conflict(deciding(1, b"b", 2), class.clone(), Timestamp(11), Timestamp(50_000)).await.unwrap_err(),
        ReservationStock::LeaseTime, ReservationLimit::HolderLabel);
    database.home.redeem_conflict(deciding(1, b"b", 3), class.clone(), Timestamp(11), Timestamp(11 + 400)).await
        .expect("a deadline that shortens the lease to 400 µs fits the holder's remaining 500 µs");
    database.home.redeem_conflict(deciding(2, b"c", 4), class.clone(), Timestamp(12), Timestamp(12 + 1_000)).await
        .expect("another holder label: the tier holds 1 400 µs of 2 500 µs, so 1 000 µs more fits");
    exhausted(database.home.redeem_conflict(deciding(3, b"d", 5), class.clone(), Timestamp(13), Timestamp(13 + 200)).await.unwrap_err(),
        ReservationStock::LeaseTime, ReservationLimit::Tier);

    // A home that takes over charges each restored turn the original lease its `Redeemed` record carries, not what remains of it:
    // at 900 the first turn still holds its whole 1 000 µs, so 600 µs more exceeds the holder label (110 µs remaining would not).
    let resumed = taken_over(&database).await;
    resumed.set_reservation_policy(stocked(8, 1_500, 8, 2_500));
    exhausted(resumed.redeem_conflict(deciding(1, b"e", 6), class.clone(), Timestamp(900), Timestamp(900 + 600)).await.unwrap_err(),
        ReservationStock::LeaseTime, ReservationLimit::HolderLabel);

    let disabled = booked().await;
    disabled.home.set_reservation_policy(rtdb_writer::turns::ReservationLimitsSource::fixed(None));
    assert_eq!(disabled.home.redeem_conflict(deciding(1, b"a", 1), class.clone(), Timestamp(10), Timestamp(500)).await.unwrap_err().code,
        rtdb_tx::errors::RESERVATION_DISABLED, "a disabled policy grants nothing fresh");
}

/// Home's Pass B `Restored` of an in-place restore to `cap`. (Guessed fixture: home folds it at the version it lands at, which
/// is its marker, as the gate tests' restore entry is built.)
fn restore_entry(cap: i64) -> rtdb_history::Entry {
    rtdb_history::Entry::single(&rtdb_history::lineage::Restored {
        cap, position: Version(0), at: rtdb_value::coord::Lsn(0), root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    }).unwrap()
}

/// SHARD-v2 R60 §3, "Reservation book", at N > 1: home's `Restored` lapses every live turn at its own record and wakes their
/// waiters; every pre-restore ticket, live or settled, is refused `rtdb/reservation-restored` naming the marker, by the book and by
/// the seam a settlement calls; the same attempt's redemption is never replayed across the incarnation and an earlier
/// incarnation's conflict is refused the same; a new conflict redeems fresh, its sequence above the highest ever issued; and a
/// home that takes over holds the same fence. (Guessed fixture: a restore global commits through `begin_global_sections`, and the
/// renewal after the fence takes a lease as `booked` does.)
#[tokio::test]
async fn a_restore_lapses_every_live_turn_and_refuses_each_earlier_ticket_and_conflict_naming_its_marker() {
    let database = booked().await;
    let class = Requirement::clauses(&[[[1; 32]]], |set| set).unwrap();
    let live = database.home.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(10), Timestamp(500)).await.unwrap();
    let settled = database.home.reserve(conflict(2, b"b"), class.clone(), Timestamp(11), Timestamp(900)).await.unwrap();
    database.port(ShardId::HOME).await.finish_turn(&settled.ticket).await.unwrap();
    let mut woken = database.home.turns_changed();
    woken.mark_unchanged();
    database.home.begin_global_sections(restore_entry(5)).await.unwrap().commit().await.unwrap();
    assert!(database.home.live_turns().is_empty(), "the restore lapses every live turn at its own record");
    assert!(woken.has_changed().unwrap(), "the lapse wakes the submissions waiting behind the turns");
    let fence = database.home.reservation_fence().expect("the restore fenced the book");
    assert!(fence.through >= live.ticket.sequence().max(settled.ticket.sequence()));

    for ticket in [&live.ticket, &settled.ticket] {
        let turn = Turn { attempt: Some(ticket.clone()), standing: Default::default() };
        let refused = database.home.order_turn(DATABASE, [1; 32], &turn, Timestamp(20), &BTreeMap::new(), &IndexDelta::new()).unwrap_err();
        assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_RESTORED, "a pre-restore ticket names the restore, not a bare InvalidTicket");
        assert_eq!(refused.context.get("restored-marker").and_then(|marker| marker.as_u64()), Some(fence.marker));
        assert_eq!(database.home.require_current_turn(&turn).unwrap_err().code, rtdb_tx::errors::RESERVATION_RESTORED,
            "the settlement seam refuses it before any receipt is answered");
    }
    let replay = database.home.redeem_conflict(deciding(1, b"a", 7), class.clone(), Timestamp(21), Timestamp(500)).await.unwrap_err();
    assert_eq!(replay.code, rtdb_tx::errors::RESERVATION_RESTORED, "a redemption is never replayed across an incarnation");
    let earlier = database.home.reserve(conflict(3, b"c"), class.clone(), Timestamp(21), Timestamp(500)).await.unwrap_err();
    assert_eq!(earlier.code, rtdb_tx::errors::RESERVATION_RESTORED, "a conflict of the ended incarnation is refused naming the marker");

    let renewed = conflict_at(3, b"c", fence.marker)
        .redeeming(rtdb_typed::reservation::ConflictId { predecessor: fence.marker, attempt: [11; 32] });
    let fresh = database.home.redeem_conflict(renewed, class.clone(), Timestamp(22), Timestamp(500)).await.unwrap();
    assert!(fresh.ticket.sequence() > fence.through, "sequences resume above the highest ever issued");
    let admitted = Turn { attempt: Some(fresh.ticket.clone()), standing: Default::default() };
    assert_eq!(database.home.order_turn(DATABASE, [3; 32], &admitted, Timestamp(23), &BTreeMap::new(), &IndexDelta::new()).unwrap().turn,
        Some(fresh.ticket.sequence()), "a new conflict redeems fresh and its ticket is admitted");

    let resumed = taken_over(&database).await;
    assert_eq!(resumed.reservation_fence(), Some(fence), "the fence is the placement map's, folded at the Restored on every replay");
    assert_eq!(resumed.live_turns(), vec![fresh.ticket.sequence()]);
    let stale = Turn { attempt: Some(live.ticket.clone()), standing: Default::default() };
    assert_eq!(resumed.require_current_turn(&stale).unwrap_err().code, rtdb_tx::errors::RESERVATION_RESTORED);
}

/// SHARD-v2 R60 §3, a new database: a successor's home refuses a ticket and a conflict of the database it succeeded
/// `rtdb/reservation-succeeded`, naming itself and the cut, and another database's ticket `InvalidTicket` as before. (Guessed
/// fixture: the successor is `DATABASE`, and its opener sets the succession.)
#[tokio::test]
async fn a_successors_home_refuses_its_predecessors_ticket_naming_itself_and_the_cut() {
    let database = booked().await;
    let predecessor = [7; 16];
    database.home.succeed_reservations(rtdb_typed::reservation::Succession {
        predecessor, successor: DATABASE, cut: 4, cut_time: Some(40),
    });
    let old = Turn { attempt: Some(rtdb_typed::reservation::Ticket::new(predecessor, 3, Timestamp(900))), standing: Default::default() };
    let refused = database.home.order_turn(DATABASE, [1; 32], &old, Timestamp(20), &BTreeMap::new(), &IndexDelta::new()).unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_SUCCEEDED);
    assert_eq!(refused.context.get("cap-position").and_then(|cut| cut.as_u64()), Some(4), "the refusal names the cut");
    assert_eq!(database.home.require_current_turn(&old).unwrap_err().code, rtdb_tx::errors::RESERVATION_SUCCEEDED);
    let held = conflict(1, b"a");
    let inherited = AfterConflict::new(predecessor, held.principal(), 0, held.footprint().map(<[Footprint]>::to_vec));
    let refused = database.home.reserve(inherited, Requirement::Public, Timestamp(20), Timestamp(500)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_SUCCEEDED);
    let stranger = Turn { attempt: Some(rtdb_typed::reservation::Ticket::new([8; 16], 3, Timestamp(900))), standing: Default::default() };
    let invalid = database.home.order_turn(DATABASE, [1; 32], &stranger, Timestamp(20), &BTreeMap::new(), &IndexDelta::new()).unwrap_err();
    assert_eq!(invalid.code, rtdb_tx::errors::RESERVATION_INVALID);
}
