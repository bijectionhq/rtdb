use crate::standing::ReceiptKey;
use std::collections::BTreeMap;

use rtdb_store::register::RegisterStore;

use super::{transition::RouteWrite, *};
use crate::records::{Departure, RouteClaim};

fn records() -> (ControlRecords, Cell) {
    (ControlRecords::on(RegisterStore::in_memory()), Cell::new("c1"))
}

fn db(n: u128) -> Db { Db(Uuid::from_u128(n)) }

#[tokio::test]
async fn due_recovery_releases_a_recorded_move_loser_without_a_client_retry() {
    let (records, cell) = records();
    let (source, destination) = (Pool::new("p1"), Pool::new("p2"));
    let domain = rtdb_identity_records::issuer_records::StorageBinding::in_memory("storage");
    records.bind_pool_domain(&source, &domain).await.unwrap();
    records.bind_pool_domain(&destination, &domain).await.unwrap();
    let database = db(79);
    records.publish_unnamed_route(&cell, &source, database).await.unwrap();
    let retry = ReceiptKey { issued_at_millis: 10, principal: "operator".into(), key: "terminal-race".into() };
    let order = Relocation::Lifecycle(retry.clone());
    let fingerprint = [7; 32];
    records.begin_receipt(&source, &retry, &crate::records::ReceiptRecord {
        request_fingerprint: fingerprint, planned: Some(database), drop_plan: None, suspension_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
        outcome: None, issued_at_millis: retry.issued_at_millis,
    }).await.unwrap().unwrap();
    assert!(matches!(records.reserve_route_move(
        &cell, &source, &destination, database, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
    ).await.unwrap(), MoveReservation::Selected(_)));
    let page = records.recover_moves_page(&cell, None).await.unwrap();
    assert!(page.next.is_none());
    let source_route = records.read_route(&cell, database).await.unwrap().unwrap().value;
    assert_eq!(page.unfinished, [UnfinishedMove {
        source: source_route, to: destination.clone(), order: order.clone(), published: false,
    }]);
    assert!(records.holds_move_reservation(&cell, database, &order).await.unwrap());
    assert_eq!(records.retire_route_pool(&cell, &destination).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);

    let refused = LifecycleOutcome::Refused { code: crate::errors::MOVE_CONFLICT.name.into(), message: "Source ended".into() };
    records.finish_receipt(&source, &retry, fingerprint, refused.clone()).await.unwrap();
    records.advance_receipt_watermark(&source, retry.issued_at_millis).await.unwrap();
    assert!(records.holds_move_reservation(&cell, database, &order).await.unwrap());

    for _ in 0..2 {
        assert!(records.recover_moves_page(&cell, None).await.unwrap().unfinished.is_empty(), "a refused move is released, not resumed");
    }
    assert!(!records.holds_move_reservation(&cell, database, &order).await.unwrap());
    let route = records.read_route(&cell, database).await.unwrap().unwrap().value;
    assert_eq!((route.pool, route.generation), (source.clone(), RouteGeneration::FIRST.next()));
    let key = records.receipt_key(&source, &retry).unwrap();
    assert_eq!(records.receipts().read(&key).await.unwrap().unwrap().value.outcome, Some(refused));
    records.retire_route_pool(&cell, &destination).await.unwrap();
}

async fn page(records: &ControlRecords, cell: &Cell, pool: &Pool, after: RoutePosition, limit: usize) -> Vec<RouteEntry> {
    match records.route_changes(cell, pool, after, limit).await.unwrap() {
        RouteChanges::Page(changes) => changes,
        other => panic!("expected a page, got {other:?}"),
    }
}

/// `(database, change, generation)` of each entry.
fn changes(entries: &[RouteEntry]) -> Vec<(Db, RouteChange, RouteGeneration)> {
    entries
        .iter()
        .map(|entry| {
            let RouteEvent::Route { database, change, generation, .. } = &entry.event else {
                panic!("expected a database route");
            };
            (*database, change.clone(), *generation)
        })
        .collect()
}

/// A hint table kept from a snapshot and the feed: database -> (pool, generation, position).
#[derive(Default, Debug, PartialEq, Eq)]
struct Hints(BTreeMap<Db, (Pool, RouteGeneration, RoutePosition)>);

impl Hints {
    fn listed(&mut self, route: &RouteRecord) {
        self.0.insert(route.database, (route.pool.clone(), route.generation, route.position));
    }

    fn apply(&mut self, journal: &Pool, entry: &RouteEntry) {
        let RouteEvent::Route { database, change, generation } = &entry.event else { return };
        if self.0.get(database).is_some_and(|(pool, known, position)| {
            *known > *generation || (*known == *generation && pool == journal && *position >= entry.position)
        }) {
            return;
        }
        match change {
            RouteChange::Claimed { pool } | RouteChange::Moved { to: pool, .. } => {
                self.0.insert(*database, (pool.clone(), *generation, entry.position));
            }
            RouteChange::Gone { .. } => { self.0.remove(database); }
            RouteChange::MoveCancelled { from, .. } | RouteChange::MoveAborted { from, .. } => {
                if let Some((pool, observed, _)) = self.0.get_mut(database)
                    && pool == from
                {
                    *observed = *generation;
                }
            }
            RouteChange::MoveReserved { .. } | RouteChange::MoveAdmitted { .. } => {}
        }
    }

    fn of_register(routes: &[RouteRecord]) -> Self {
        let mut hints = Self::default();
        routes.iter().for_each(|route| hints.listed(route));
        hints
    }
}

async fn whole_register(records: &ControlRecords, cell: &Cell, pools: &[Pool]) -> Vec<RouteRecord> {
    let mut routes = Vec::new();
    for pool in pools {
        let snapshot = records.route_snapshot(cell, pool, None, 1024).await.unwrap();
        assert!(snapshot.after.is_none());
        routes.extend(snapshot.routes);
    }
    routes
}

fn retry() -> ReceiptKey {
    ReceiptKey { issued_at_millis: 1000, principal: "operator".into(), key: "move".into() }
}

async fn accepted_without_settlement(
    records: &ControlRecords, cell: &Cell, database: Db, pool: &Pool, write: RouteWrite,
) -> (RouteIntent, RouteEntry) {
    let observed = records.settled_route_tip(cell, pool).await.unwrap();
    let (intent, entry) = pending_route_entry(records, cell, database, pool, write, next_position(observed.as_ref()).unwrap()).await;
    let bounds = RouteJournalBounds {
        floor: RoutePosition(1), page: RouteJournalPage::new(entry.clone(), Vec::new()), tenure: None,
    };
    let tag = observed.as_ref().map(|bounds| &bounds.tag);
    records.route_journal_bounds().cas(Expected::at(&records.route_bounds_key(cell, pool).unwrap(), tag).unwrap(), &bounds)
        .await.unwrap().applied().unwrap();
    (intent, entry)
}

pub(super) async fn pending_route_entry(
    records: &ControlRecords, cell: &Cell, database: Db, pool: &Pool, write: RouteWrite, position: RoutePosition,
) -> (RouteIntent, RouteEntry) {
    let key = records.route_key(cell, database).unwrap();
    let slot = records.routes().read(&key).await.unwrap();
    let state = slot.as_ref().map_or(RouteState::Vacant, |slot| slot.value.state.clone());
    let intent = RouteIntent { nonce: Uuid::new_v4(), pool: pool.clone(), write };
    let pending = RouteSlot { state: state.clone(), intent: Some(intent.clone()), departed: Default::default() };
    let tag = slot.as_ref().map(|slot| &slot.tag);
    records.routes().cas(Expected::at(&key, tag).unwrap(), &pending).await.unwrap().applied().unwrap();
    let entry = intent.entry(database, &state, position).unwrap();
    (intent, entry)
}

#[tokio::test]
async fn a_crashed_page_commit_resumes_at_any_entry_and_settles_before_the_next_page() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    let mut entries = Vec::new();
    for n in 1..=3 {
        let write = RouteWrite::Claim { incarnation: Uuid::new_v4() };
        let (_, entry) = pending_route_entry(&records, &cell, db(n.into()), &pool, write, RoutePosition(n)).await;
        entries.push(entry);
    }
    let bounds = RouteJournalBounds {
        floor: RoutePosition(1),
        page: RouteJournalPage::new(entries[0].clone(), entries[1..].to_vec()),
        tenure: None,
    };
    let key = records.route_bounds_key(&cell, &pool).unwrap();
    records.route_journal_bounds().create(&key, &bounds).await.unwrap().applied().unwrap();
    records.settle_route_entry(&cell, &entries[0]).await.unwrap();

    let restarted = ControlRecords::on(records.store().clone());
    assert_eq!(restarted.route_snapshot(&cell, &pool, None, 16).await.unwrap().position, RoutePosition::ORIGIN);
    assert_eq!(page(&restarted, &cell, &pool, RoutePosition(1), 1).await, entries[1..2]);
    assert_eq!(page(&restarted, &cell, &pool, RoutePosition(2), 4).await, entries[2..]);

    let observed = restarted.settled_route_tip(&cell, &pool).await.unwrap();
    let (_, fourth) = pending_route_entry(&restarted, &cell, db(4), &pool,
        RouteWrite::Claim { incarnation: Uuid::new_v4() }, RoutePosition(4)).await;
    let (_, fifth) = pending_route_entry(&restarted, &cell, db(5), &pool,
        RouteWrite::Claim { incarnation: Uuid::new_v4() }, RoutePosition(5)).await;
    let next = RouteJournalPage::new(fourth, vec![fifth]);
    assert!(restarted.append_route_page(&cell, &pool, observed.as_ref(), next, None).await.unwrap());
    let snapshot = restarted.route_snapshot(&cell, &pool, None, 16).await.unwrap();
    assert_eq!(snapshot.position, RoutePosition(5));
    assert_eq!(snapshot.routes.len(), 5);
    let replayed = page(&restarted, &cell, &pool, RoutePosition(1), 16).await;
    assert_eq!(replayed[..2], entries[1..]);
    assert_eq!(replayed[2..].iter().map(|entry| entry.position).collect::<Vec<_>>(), [RoutePosition(4), RoutePosition(5)]);
    let prefix = restarted.route_journal_prefix(&cell, &pool).unwrap();
    let keys = restarted.store.list(prefix.as_str(), None, 16).await.unwrap().into_items();
    assert_eq!(keys.iter().map(|key| ControlRecords::route_page_tip(key).unwrap()).collect::<Vec<_>>(),
        [RoutePosition(3), RoutePosition(5)]);
    restarted.trim_route_journal(&cell, &pool, RoutePosition(2)).await.unwrap();
    assert!(restarted.route_journal().read(&restarted.route_page_key(&cell, &pool, RoutePosition(3)).unwrap()).await.unwrap().is_some());
}

#[tokio::test]
async fn a_page_with_a_position_gap_cannot_advance_bounds() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    let closed = |n| RouteEntry {
        position: RoutePosition(n), event: RouteEvent::PoolClosed { pool: pool.clone() }, projection: None,
    };
    let invalid = RouteJournalPage::new(closed(1), vec![closed(3)]);
    assert!(records.append_route_page(&cell, &pool, None, invalid, None).await.is_err());
    assert!(records.route_bounds(&cell, &pool).await.unwrap().is_none());
}

#[tokio::test]
async fn a_claim_journals_one_claimed_event_at_generation_one() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    records.bind_name(&cell, &pool, "orders", db(1), RouteClaim::Claim).await.unwrap();
    records.bind_name(&cell, &pool, "orders", db(1), RouteClaim::Claim).await.unwrap();

    let entries = page(&records, &cell, &pool, RoutePosition::ORIGIN, 16).await;
    assert_eq!(changes(&entries), [(db(1), RouteChange::Claimed { pool: pool.clone() }, RouteGeneration::FIRST)]);
    assert_eq!(entries[0].position, RoutePosition(1));
    let route = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value;
    assert_eq!(route.position, RoutePosition(1), "the route carries the position of the entry that wrote it");
}

#[tokio::test]
async fn a_reserved_birth_is_hidden_and_can_publish_once_after_drain_starts() {
    let (records, cell) = records();
    let destination = Pool::new("destination");
    let other = Pool::new("other");
    let child = db(1);
    assert_eq!(records.reserve_birth_pool(&cell, &destination, child).await.unwrap(), destination);
    assert_eq!(records.reserve_birth_pool(&cell, &other, child).await.unwrap(), destination);
    assert!(records.read_route(&cell, child).await.unwrap().is_none());
    assert!(records.route_snapshot(&cell, &destination, None, 16).await.unwrap().routes.is_empty());
    records.drain_route_pool(&cell, &destination).await.unwrap();
    assert_eq!(records.retire_route_pool(&cell, &destination).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
    assert_eq!(records.reserve_birth_pool(&cell, &destination, db(2)).await.unwrap_err().code, crate::errors::POOL_CLOSED);

    records.bind_name(&cell, &destination, "adopted-fork", child, RouteClaim::Claim).await.unwrap();
    records.bind_name(&cell, &destination, "adopted-fork", child, RouteClaim::Claim).await.unwrap();
    let page = page(&records, &cell, &destination, RoutePosition::ORIGIN, 16).await;
    assert_eq!(page[0].event, RouteEvent::BirthReserved { pool: destination.clone() });
    assert_eq!(page[1].event, RouteEvent::PoolDraining { pool: destination.clone() });
    assert_eq!(changes(&page[2..]), [(child, RouteChange::Claimed { pool: destination }, RouteGeneration::FIRST)]);
}

/// The parent of a prepared fork has left the pool, so only the fork's timer says that a node is still needed there.
#[tokio::test]
async fn a_pool_does_not_retire_over_an_armed_timer() {
    use crate::records::DueItemState;
    let (records, cell) = records();
    let (pool, fork) = (Pool::new("preparation"), db(1));
    let timer = ControlFamily::DueItemState.key(pool.as_str(), &[&fork.to_string()]).unwrap();
    let armed = records.due_items().create(&timer, &DueItemState::Pending { due_at_micros: 1 }).await.unwrap().applied().unwrap();
    let subject = fork.to_string();
    let queued = ControlFamily::DueTimeIndex.key(pool.as_str(), &["0000", "00000000000000000009", "fork", &subject, "a"]).unwrap();
    let need = |next_at_micros, draining| Some(PoolNeed {
        work: PoolWork::Timer, database: Some(*fork.0.as_bytes()), next_at_micros, draining,
    });
    let refused = records.retire_route_pool(&cell, &pool).await.unwrap_err();
    assert_eq!((PoolNeed::of(&refused), refused.code), (need(None, false), crate::errors::POOL_NOT_EMPTY));
    records.store().create(queued.as_str(), Vec::new()).await.unwrap().applied().unwrap();
    records.drain_route_pool(&cell, &pool).await.unwrap();
    let refused = records.retire_route_pool(&cell, &pool).await.unwrap_err();
    assert_eq!((PoolNeed::of(&refused), refused.code), (need(Some(9_000), true), crate::errors::POOL_NOT_EMPTY));
    records.due_items().delete_tagged(&armed).await.unwrap();
    assert_eq!(records.retire_route_pool(&cell, &pool).await.unwrap(), RoutePosition(2));
}

/// (Unrun.) What fails behind the drain that the order itself began cannot say that nothing was done.
#[tokio::test]
async fn a_retirement_that_fails_behind_its_drain_may_have_applied() {
    use rtdb_value::error::OutcomeEffect;

    let (records, cell) = records();
    let pool = Pool::new("closing");
    let mut drained = false;
    let tip = records.settled_route_tip(&cell, &pool).await.unwrap();
    assert!(records.retire_route_pool_at(&cell, &pool, tip.as_ref(), None, &mut drained).await.unwrap().is_none());
    assert!(drained && records.route_pool_draining(&cell, &pool).await.unwrap().is_some());
    for (drained, effect) in [(false, OutcomeEffect::NotApplied), (true, OutcomeEffect::MayHaveApplied)] {
        let refused = behind_what_stands::<()>(drained, Err(conflict(pool.as_str()))).unwrap_err();
        assert_eq!(refused.effect(), effect);
    }
}

#[tokio::test]
async fn a_pool_move_reserves_the_source_then_admits_and_publishes_on_the_destination() {
    let (records, cell) = records();
    let (from, to) = (Pool::new("p1"), Pool::new("p2"));
    records.bind_name(&cell, &from, "orders", db(1), RouteClaim::Claim).await.unwrap();
    records.bind_name(&cell, &to, "orders", db(1), RouteClaim::Keep).await.unwrap();
    let moved = records.move_route(&cell, "orders", &from, &to, db(1)).await.unwrap();
    assert_eq!(records.move_route(&cell, "orders", &from, &to, db(1)).await.unwrap(), moved);

    let source = page(&records, &cell, &from, RoutePosition(1), 16).await;
    assert_eq!(changes(&source), [(db(1), RouteChange::MoveReserved { from: from.clone(), to: to.clone() }, RouteGeneration::FIRST)]);
    let destination = page(&records, &cell, &to, RoutePosition::ORIGIN, 16).await;
    assert_eq!(changes(&destination), [
        (db(1), RouteChange::MoveAdmitted { from: from.clone(), to: to.clone() }, RouteGeneration::FIRST),
        (db(1), RouteChange::Moved { from, to }, RouteGeneration(2)),
    ]);
    assert_eq!(moved.position, destination[1].position);
    assert_eq!(moved.generation, RouteGeneration(2));
}

#[tokio::test]
async fn rebinding_changes_the_name_without_removing_the_old_database_route() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    records.bind_name(&cell, &pool, "orders", db(1), RouteClaim::Claim).await.unwrap();
    records.drop_name(&pool, "orders", db(1)).await.unwrap();
    records.bind_name(&cell, &pool, "orders", db(2), RouteClaim::Claim).await.unwrap();
    assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.database, db(2));
    let old = records.read_route(&cell, db(1)).await.unwrap().unwrap().value;
    let current = records.read_route(&cell, db(2)).await.unwrap().unwrap().value;
    records.forget_route(&cell, &pool, db(1), old.stamp()).await.unwrap();
    records.forget_route_name(&cell, "orders", db(1)).await.unwrap();
    assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value, current);
    records.forget_route(&cell, &pool, db(2), current.stamp()).await.unwrap();
    records.forget_route(&cell, &pool, db(2), current.stamp()).await.unwrap();

    let entries = page(&records, &cell, &pool, RoutePosition::ORIGIN, 16).await;
    assert_eq!(changes(&entries), [
        (db(1), RouteChange::Claimed { pool: pool.clone() }, RouteGeneration::FIRST),
        (db(2), RouteChange::Claimed { pool: pool.clone() }, RouteGeneration::FIRST),
        (db(1), RouteChange::Gone { pool: pool.clone() }, RouteGeneration::FIRST),
        (db(2), RouteChange::Gone { pool: pool.clone() }, RouteGeneration::FIRST),
    ]);
    assert!(records.read_named_route(&cell, "orders").await.unwrap().is_none());
}

#[tokio::test]
async fn resuming_from_any_cursor_delivers_every_later_change_once_and_in_order() {
    let (records, cell) = records();
    let (a, b) = (Pool::new("p1"), Pool::new("p2"));
    for n in 0..5u128 {
        let name = format!("db{n}");
        records.bind_name(&cell, &a, &name, db(n), RouteClaim::Claim).await.unwrap();
        records.bind_name(&cell, &b, &name, db(n), RouteClaim::Keep).await.unwrap();
        records.move_route(&cell, &name, &a, &b, db(n)).await.unwrap();
    }
    for pool in [&a, &b] {
        let all = page(&records, &cell, pool, RoutePosition::ORIGIN, 1024).await;
        assert_eq!(all.len(), 10);
        assert!(all.iter().enumerate().all(|(index, entry)| entry.position == RoutePosition(index as u64 + 1)));
        for limit in [1, 3, 4] {
            let mut cursor = RoutePosition::ORIGIN;
            let mut read = Vec::new();
            loop {
                let entries = page(&records, &cell, pool, cursor, limit).await;
                let Some(last) = entries.last() else { break };
                cursor = last.position;
                read.extend(entries);
            }
            assert_eq!(read, all);
        }
        assert!(page(&records, &cell, pool, RoutePosition(10), 16).await.is_empty());
        assert_eq!(records.route_changes(&cell, pool, RoutePosition(11), 16).await.unwrap(), RouteChanges::Ahead { tip: RoutePosition(10) });
    }
}

#[tokio::test]
async fn a_cursor_below_the_retained_floor_is_refused_with_the_floor() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    for n in 0..4u128 {
        records.bind_name(&cell, &pool, &format!("db{n}"), db(n), RouteClaim::Claim).await.unwrap();
    }
    let key = records.route_bounds_key(&cell, &pool).unwrap();
    let bounds = records.route_journal_bounds().read(&key).await.unwrap().unwrap();
    let raised = RouteJournalBounds { floor: RoutePosition(3), ..bounds.value };
    records.route_journal_bounds().cas(Expected::held(&bounds.tag), &raised).await.unwrap().applied().unwrap();
    for trimmed in [RoutePosition(1), RoutePosition(2)] {
        let page = records.route_page_key(&cell, &pool, trimmed).unwrap();
        let journal = rtdb_store::removable_family!(ControlFamily::RouteJournal.declaration());
        records.store().delete(&journal.removable_key(page.as_str()).unwrap()).await.unwrap();
    }

    for cursor in [RoutePosition::ORIGIN, RoutePosition(1)] {
        assert_eq!(records.route_changes(&cell, &pool, cursor, 16).await.unwrap(), RouteChanges::Expired { floor: RoutePosition(3) });
    }
    let resumed = page(&records, &cell, &pool, RoutePosition(2), 16).await;
    assert_eq!(resumed.iter().map(|entry| entry.position).collect::<Vec<_>>(), [RoutePosition(3), RoutePosition(4)]);
}

#[tokio::test]
async fn an_append_raises_the_floor_only_past_the_retained_window() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    records.bind_name(&cell, &pool, "orders", db(1), RouteClaim::Claim).await.unwrap();
    let bounds = records.route_bounds(&cell, &pool).await.unwrap().unwrap();
    assert_eq!(bounds.floor, RoutePosition(1));
    assert_eq!(bounds.page.tip(), RoutePosition(1));
}

#[tokio::test]
async fn a_snapshot_followed_by_the_feed_equals_the_route_register() {
    let (records, cell) = records();
    let (a, b) = (Pool::new("p1"), Pool::new("p2"));
    for n in 0..6u128 {
        records.bind_name(&cell, &a, &format!("db{n}"), db(n), RouteClaim::Claim).await.unwrap();
    }
    let first = records.route_snapshot(&cell, &a, None, 2).await.unwrap();
    assert_eq!(first.position, RoutePosition(6));
    let mut hints = Hints::default();
    first.routes.iter().for_each(|route| hints.listed(route));

    // The register changes while the listing pages: a move, a claim, a rebind and a forget.
    records.bind_name(&cell, &b, "db0", db(0), RouteClaim::Keep).await.unwrap();
    records.move_route(&cell, "db0", &a, &b, db(0)).await.unwrap();
    records.bind_name(&cell, &a, "db9", db(9), RouteClaim::Claim).await.unwrap();
    records.drop_name(&a, "db5", db(5)).await.unwrap();
    records.bind_name(&cell, &a, "db5", db(15), RouteClaim::Claim).await.unwrap();
    let stamp = records.read_named_route(&cell, "db3").await.unwrap().unwrap().value.stamp();
    records.forget_route(&cell, &a, db(3), stamp).await.unwrap();

    let mut after = first.after.clone();
    while let Some(key) = after {
        let next = records.route_snapshot(&cell, &a, Some((first.position, key)), 2).await.unwrap();
        assert_eq!(next.position, first.position, "every page carries the first page's position");
        next.routes.iter().for_each(|route| hints.listed(route));
        after = next.after;
    }
    for (pool, start) in [(&b, RoutePosition::ORIGIN), (&a, first.position)] {
        for entry in page(&records, &cell, pool, start, 1024).await {
            hints.apply(pool, &entry);
        }
    }
    assert_eq!(hints, Hints::of_register(&whole_register(&records, &cell, &[a, b]).await));
}

async fn damage(records: &ControlRecords, key: &str) {
    let (_, tag) = records.store().get_tagged(key).await.unwrap().unwrap();
    records.store().cas(Expected::held(&tag), b"{ no record".as_slice()).await.unwrap().applied().unwrap();
}

#[tokio::test]
async fn a_damaged_route_is_told_as_unread_and_hides_no_other() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    for n in 1..=3u128 {
        records.bind_name(&cell, &pool, &format!("db{n}"), db(n), RouteClaim::Claim).await.unwrap();
    }
    damage(&records, records.route_key(&cell, db(2)).unwrap().as_str()).await;
    let snapshot = records.route_snapshot(&cell, &pool, None, 16).await.unwrap();
    assert_eq!(snapshot.routes.iter().map(|route| route.database).collect::<Vec<_>>(), [db(1), db(3)]);
    assert_eq!(snapshot.unread, [UnreadRoute { database: db(2), why: Undecoded::Damaged }]);

    // The key of an index entry says all that it says, so its bytes are not needed.
    let reference = records.store().list(records.pool_reference_prefix(&cell, &pool).unwrap().as_str(), None, 1).await.unwrap();
    damage(&records, &reference.as_slice()[0]).await;
    assert_eq!(records.route_snapshot(&cell, &pool, None, 16).await.unwrap(), snapshot);
}

#[tokio::test]
async fn the_databases_of_a_pool_are_listed_in_order_from_any_of_them() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    for n in [3u128, 1, 2] {
        records.bind_name(&cell, &pool, &format!("db{n}"), db(n), RouteClaim::Claim).await.unwrap();
    }
    let page = async |after, limit| records.pool_databases_after(&cell, &pool, after, limit).await.unwrap();
    assert_eq!(page(None, 2).await, (vec![db(1), db(2)], true));
    assert_eq!(page(Some(db(2)), 2).await, (vec![db(3)], false));
    assert_eq!(page(Some(db(3)), 2).await, (Vec::new(), false));
    assert_eq!(records.pool_databases_after(&cell, &Pool::new("p2"), None, 2).await.unwrap(), (Vec::new(), false));
}

#[tokio::test]
async fn a_pool_stays_while_a_route_that_may_name_it_does_not_decode() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    records.bind_name(&cell, &pool, "db1", db(1), RouteClaim::Claim).await.unwrap();
    damage(&records, records.route_key(&cell, db(1)).unwrap().as_str()).await;
    assert_eq!(records.route_in_pool(&cell, &pool).await.unwrap(), Some(db(1)));
    assert_eq!(records.retire_route_pool(&cell, &pool).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
}

#[tokio::test]
async fn a_snapshot_starts_at_a_settled_position_while_a_control_cas_is_pending() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    accepted_without_settlement(&records, &cell, db(1), &pool,
        RouteWrite::Claim { incarnation: Uuid::from_u128(5) }).await;

    let snapshot = records.route_snapshot(&cell, &pool, None, 16).await.unwrap();
    assert_eq!(snapshot.position, RoutePosition::ORIGIN);
    assert!(snapshot.routes.is_empty());

    let pending = page(&records, &cell, &pool, snapshot.position, 16).await;
    assert_eq!(changes(&pending), [(db(1), RouteChange::Claimed { pool: pool.clone() }, RouteGeneration::FIRST)]);
    assert_eq!(records.settled_route_tip(&cell, &pool).await.unwrap().unwrap().value.page.tip(), RoutePosition(1));
    assert_eq!(page(&records, &cell, &pool, snapshot.position, 16).await, pending);
}

#[tokio::test]
async fn a_late_settler_never_applies_its_entry_over_a_later_state() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    records.bind_name(&cell, &pool, "orders", db(1), RouteClaim::Claim).await.unwrap();
    let claimed = page(&records, &cell, &pool, RoutePosition::ORIGIN, 1).await.remove(0);
    let stamp = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.stamp();
    records.drop_name(&pool, "orders", db(1)).await.unwrap();
    let dropped = records.name(&pool, "orders").await.unwrap().unwrap();
    records.forget_name(&pool, "orders", &dropped).await.unwrap();
    records.forget_route(&cell, &pool, db(1), stamp).await.unwrap();
    let gone = page(&records, &cell, &pool, RoutePosition(1), 1).await.remove(0);

    records.settle_route_entry(&cell, &claimed).await.unwrap();
    assert!(records.read_named_route(&cell, "orders").await.unwrap().is_none(), "the claim's vacancy is gone; it is not re-created");

    records.bind_name(&cell, &pool, "orders", db(2), RouteClaim::Claim).await.unwrap();
    records.settle_route_entry(&cell, &claimed).await.unwrap();
    records.settle_route_entry(&cell, &gone).await.unwrap();
    let route = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value;
    assert_eq!((route.database, route.position), (db(2), RoutePosition(3)), "stale entries leave the new claim alone");
}

#[tokio::test]
async fn a_name_routed_to_another_pool_is_taken_and_journals_nothing() {
    let (records, cell) = records();
    let (from, to) = (Pool::new("p1"), Pool::new("p2"));
    records.bind_name(&cell, &from, "orders", db(1), RouteClaim::Claim).await.unwrap();
    let taken = records.claim_route(&cell, "orders", &to, db(2), true).await.unwrap_err();
    assert_eq!(taken.code.name, "rtdb/name-taken");
    assert!(page(&records, &cell, &to, RoutePosition::ORIGIN, 16).await.is_empty());
}


#[tokio::test]
async fn pool_retirement_refuses_a_nonempty_pool_without_appending_a_closure() {
    let (records, cell) = records();
    let pool = Pool::new("p1");
    records.bind_name(&cell, &pool, "orders", db(1), RouteClaim::Claim).await.unwrap();
    records.drop_name(&pool, "orders", db(1)).await.unwrap();
    assert_eq!(records.retire_route_pool(&cell, &pool).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
    assert!(page(&records, &cell, &pool, RoutePosition(1), 16).await.is_empty());

    let stamp = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value.stamp();
    records.forget_route(&cell, &pool, db(1), stamp).await.unwrap();
    let retired = records.retire_route_pool(&cell, &pool).await.unwrap();
    let entries = page(&records, &cell, &pool, RoutePosition(2), 16).await;
    assert_eq!(entries, [
        RouteEntry { position: RoutePosition(3), event: RouteEvent::PoolDraining { pool: pool.clone() }, projection: None },
        RouteEntry { position: retired, event: RouteEvent::PoolClosed { pool: pool.clone() }, projection: None },
    ]);
    let snapshot = records.route_snapshot(&cell, &pool, None, 16).await.unwrap();
    assert_eq!(snapshot.closed_pools, [ClosedRoutePool { pool, position: retired }]);
}

#[tokio::test]
async fn pool_standing_uses_the_captured_tip_when_both_marks_race_the_listing() {
    let (records, cell) = records();
    let pool = Pool::new("source");
    let open = records.snapshot_route_tip(&cell, &pool).await.unwrap();
    records.drain_route_pool(&cell, &pool).await.unwrap();
    let draining = records.snapshot_route_tip(&cell, &pool).await.unwrap();
    let closed = records.retire_route_pool(&cell, &pool).await.unwrap();

    // Pause page one immediately after capturing each tip. Resume it
    // after closure, when both permanent projections are already visible.
    assert_eq!(records.pool_standing(&cell, &pool, open).await.unwrap(), (vec![], vec![]));
    assert_eq!(records.pool_standing(&cell, &pool, draining).await.unwrap(),
        (vec![], vec![ClosedRoutePool { pool: pool.clone(), position: draining }]));
    assert_eq!(records.pool_standing(&cell, &pool, closed).await.unwrap(),
        (vec![ClosedRoutePool { pool: pool.clone(), position: closed }], vec![]));
    let suffix = page(&records, &cell, &pool, open, 16).await;
    assert_eq!(suffix, [
        RouteEntry { position: draining, event: RouteEvent::PoolDraining { pool: pool.clone() }, projection: None },
        RouteEntry { position: closed, event: RouteEvent::PoolClosed { pool: pool.clone() }, projection: None },
    ]);
    assert_eq!(page(&records, &cell, &pool, draining, 16).await, suffix[1..]);
}

#[tokio::test]
async fn an_expired_reader_rebuilds_a_drain_after_its_journal_page_is_trimmed() {
    let (records, cell) = records();
    let pool = Pool::new("source");
    records.bind_name(&cell, &pool, "orders", db(1), RouteClaim::Claim).await.unwrap();
    let stamp = records.read_route(&cell, db(1)).await.unwrap().unwrap().value.stamp();
    let before = records.snapshot_route_tip(&cell, &pool).await.unwrap();
    records.drain_route_pool(&cell, &pool).await.unwrap();
    let drain = records.snapshot_route_tip(&cell, &pool).await.unwrap();
    records.drop_name(&pool, "orders", db(1)).await.unwrap();
    records.forget_route(&cell, &pool, db(1), stamp).await.unwrap();
    let floor = records.snapshot_route_tip(&cell, &pool).await.unwrap();
    assert!(drain < floor);
    let key = records.route_bounds_key(&cell, &pool).unwrap();
    let bounds = records.route_journal_bounds().read(&key).await.unwrap().unwrap();
    let raised = RouteJournalBounds { floor, ..bounds.value };
    records.route_journal_bounds().cas(Expected::held(&bounds.tag), &raised).await.unwrap().applied().unwrap();
    records.trim_route_journal(&cell, &pool, floor).await.unwrap();
    assert_eq!(records.route_changes(&cell, &pool, before, 16).await.unwrap(), RouteChanges::Expired { floor });
    let snapshot = records.route_snapshot(&cell, &pool, None, 16).await.unwrap();
    assert_eq!(snapshot.position, floor);
    assert_eq!(snapshot.draining_pools, [ClosedRoutePool { pool, position: drain }]);
    assert!(snapshot.closed_pools.is_empty());
}

#[tokio::test]
async fn closing_a_pool_blocks_new_admission_and_keeps_source_moves_and_disposal_available() {
    let (records, cell) = records();
    let (source, destination) = (Pool::new("source"), Pool::new("destination"));
    let database = db(1);
    records.bind_name(&cell, &source, "orders", database, RouteClaim::Claim).await.unwrap();
    for pool in [&source, &destination] {
        records.bind_pool_domain(pool, &rtdb_identity_records::issuer_records::StorageBinding::in_memory("one")).await.unwrap();
    }
    let draining = records.drain_route_pool(&cell, &source).await.unwrap();
    assert_eq!(draining, appender::JournalReply::Draining(RoutePosition(2)));
    assert_eq!(records.drain_route_pool(&cell, &source).await.unwrap(), draining);
    assert_eq!(records.route_snapshot(&cell, &source, None, 16).await.unwrap().draining_pools,
        [ClosedRoutePool { pool: source.clone(), position: RoutePosition(2) }]);
    assert_eq!(records.publish_unnamed_route(&cell, &source, db(2)).await.unwrap_err().code, crate::errors::POOL_CLOSED);
    assert_eq!(records.retire_route_pool(&cell, &source).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);

    let retry = retry();
    let MoveReservation::Selected(admission) = records.reserve_route_move(&cell, &source, &destination, database, RouteGeneration::FIRST, &Relocation::Lifecycle(retry.clone()), MoveAdmission::Order { name: None }).await.unwrap() else { panic!("expected a selected move"); };
    assert_eq!(admission.source, records.read_route(&cell, database).await.unwrap().unwrap().value.stamp());
    let observed = records.read_route(&cell, database).await.unwrap().unwrap().value;
    assert!(matches!(
        records.select_named_move(&cell, "orders", &destination, &retry.principal).await.unwrap(),
        NamedMove::Selected { source, receipt } if source == observed && receipt == retry
    ));
    assert_eq!(records.select_named_move(&cell, "orders", &source, &retry.principal).await.unwrap_err().code, crate::errors::MOVE_CONFLICT);
    assert_eq!(records.select_named_move(&cell, "orders", &destination, "another operator").await.unwrap_err().code, crate::errors::MOVE_CONFLICT);
    assert!(records.publish_route_move(&cell, &source, database, &Relocation::Lifecycle(retry.clone())).await.unwrap().is_some());
    records.release_route_move(&cell, &source, database, &Relocation::Lifecycle(retry.clone())).await.unwrap();
    assert_eq!(records.read_route(&cell, database).await.unwrap().unwrap().value.pool, destination);
    assert_eq!(records.retire_route_pool(&cell, &source).await.unwrap(), RoutePosition(4));
    assert_eq!(records.drain_route_pool(&cell, &source).await.unwrap(), appender::JournalReply::Retired(RoutePosition(4)));
}

#[tokio::test]
async fn class_relocation_is_fenced_by_source_generation_and_work_identity() {
    let (records, cell) = records();
    let (from, to) = (Pool::new("source"), Pool::new("destination"));
    let database = db(1);
    records.publish_unnamed_route(&cell, &from, database).await.unwrap();
    let owner = Relocation::Balance(Uuid::new_v4());
    let foreign = Relocation::Balance(Uuid::new_v4());
    let generation = RouteGeneration::FIRST;

    let early = records.reserve_route_move(
        &cell, &from, &to, database, generation.next(), &owner, MoveAdmission::Order { name: None },
    ).await.unwrap_err();
    assert_eq!(early.code, crate::errors::LIFECYCLE_CONFLICT,
        "the route can still reach the generation, so a recorded loss could be followed by the move");
    let MoveReservation::Selected(admission) = records.reserve_route_move(&cell, &from, &to, database, generation, &owner, MoveAdmission::Order { name: None }).await.unwrap() else { panic!("expected a selected move"); };
    assert_eq!(admission.source, records.read_route(&cell, database).await.unwrap().unwrap().value.stamp());
    let stale = MoveAuthority::Route(RouteMoveAdmission { destination: Uuid::nil(), ..admission });
    let selected = MoveAuthority::Route(admission);
    let guard = |authority, phase| MoveGuard { records: &records, cell: &cell, database, from: &from, to: &to, authority, phase };
    assert_eq!(guard(&stale, MovePhase::Adopt).check().await.unwrap_err().code, crate::errors::MOVE_CONFLICT);
    guard(&selected, MovePhase::Adopt).check().await.unwrap();
    assert!(records.holds_move_reservation(&cell, database, &owner).await.unwrap());
    assert!(!records.holds_move_reservation(&cell, database, &foreign).await.unwrap());
    assert!(records.publish_route_move(&cell, &from, database, &foreign).await.unwrap().is_none());
    assert_eq!(records.read_route(&cell, database).await.unwrap().unwrap().value.pool, from);
    assert_eq!(records.publish_route_move(&cell, &from, database, &owner).await.unwrap(), Some(admission));
    assert_eq!(guard(&stale, MovePhase::MarkSource).check().await.unwrap_err().code, crate::errors::MOVE_CONFLICT);
    guard(&selected, MovePhase::MarkSource).check().await.unwrap();
    assert!(records.publish_route_move(&cell, &from, database, &owner).await.unwrap().is_some());
    records.release_route_move(&cell, &from, database, &owner).await.unwrap();
    assert!(records.has_move_from(&cell, &from, database).await.unwrap());
    assert!(!records.has_move_from(&cell, &to, database).await.unwrap());
    records.release_route_move(&cell, &from, database, &owner).await.unwrap();
    assert!(!records.holds_move_reservation(&cell, database, &owner).await.unwrap());
    assert_eq!(records.read_route(&cell, database).await.unwrap().unwrap().value.pool, to);
}

/// A second move is planned while the first is published and its source is not marked: the route already names the
/// destination at the next generation. The order used to hear that it had lost, its work was dropped, and a late attempt of
/// it could then still take the route.
#[tokio::test]
async fn an_order_for_a_published_destination_asks_again_until_the_first_move_is_released() {
    let (records, cell) = records();
    let (from, to, third) = (Pool::new("source"), Pool::new("destination"), Pool::new("third"));
    let database = db(1);
    records.publish_unnamed_route(&cell, &from, database).await.unwrap();
    let (first, second) = (Relocation::Balance(Uuid::new_v4()), Relocation::Balance(Uuid::new_v4()));
    records.reserve_route_move(
        &cell, &from, &to, database, RouteGeneration::FIRST, &first, MoveAdmission::Order { name: None },
    ).await.unwrap();
    assert!(records.publish_route_move(&cell, &from, database, &first).await.unwrap().is_some());
    let planned = records.read_route(&cell, database).await.unwrap().unwrap().value;
    assert_eq!((&planned.pool, planned.generation), (&to, RouteGeneration::FIRST.next()));

    let reserve = || records.reserve_route_move(
        &cell, &to, &third, database, planned.generation, &second, MoveAdmission::Order { name: None },
    );
    assert_eq!(reserve().await.unwrap_err().code, crate::errors::LIFECYCLE_CONFLICT);
    let page = records.recover_moves_page(&cell, None).await.unwrap();
    assert!(matches!(page.unfinished.as_slice(), [found] if found.order == first && found.published));
    records.release_route_move(&cell, &from, database, &first).await.unwrap();
    assert!(matches!(reserve().await.unwrap(), MoveReservation::Selected(_)));
    records.abort_admitted_move(&cell, database, &to, &second).await.unwrap();
    assert_eq!(reserve().await.unwrap(), MoveReservation::Lost, "the abort used the generation up");
}

#[tokio::test]
async fn aborting_an_admitted_balance_releases_only_the_owning_destination_reference() {
    let (records, cell) = records();
    let (from, to) = (Pool::new("source"), Pool::new("destination"));
    let child = db(1);
    records.publish_unnamed_route(&cell, &from, child).await.unwrap();
    let order = Uuid::new_v4();
    let owner = Relocation::Balance(order);
    records.reserve_route_move(&cell, &from, &to, child, RouteGeneration::FIRST, &owner, MoveAdmission::Order { name: None }).await.unwrap();
    records.abort_admitted_move(&cell, child, &from, &Relocation::Balance(Uuid::new_v4())).await.unwrap();
    assert!(records.holds_move_reservation(&cell, child, &owner).await.unwrap());
    assert_eq!(records.route_in_pool(&cell, &to).await.unwrap(), Some(child));

    records.abort_admitted_move(&cell, child, &from, &Relocation::Balance(order)).await.unwrap();
    records.abort_admitted_move(&cell, child, &from, &Relocation::Balance(order)).await.unwrap();
    assert!(!records.holds_move_reservation(&cell, child, &owner).await.unwrap());
    assert_eq!(records.route_in_pool(&cell, &to).await.unwrap(), None);
    assert_eq!(records.read_route(&cell, child).await.unwrap().unwrap().value.pool, from);
    assert_eq!(changes(&page(&records, &cell, &to, RoutePosition(1), 16).await), [
        (child, RouteChange::MoveAborted { from, to }, RouteGeneration(2)),
    ]);
}

#[tokio::test]
async fn pool_retirement_loses_the_cas_to_a_concurrent_destination_admission() {
    let (records, cell) = records();
    let (from, to) = (Pool::new("p1"), Pool::new("p2"));
    records.bind_name(&cell, &from, "orders", db(1), RouteClaim::Claim).await.unwrap();
    let observed = records.settled_route_tip(&cell, &to).await.unwrap();
    assert_eq!(records.route_in_pool(&cell, &to).await.unwrap(), None);
    let close = RouteEntry {
        position: next_position(observed.as_ref()).unwrap(),
        event: RouteEvent::PoolClosed { pool: to.clone() },
        projection: None,
    };

    for pool in [&from, &to] {
        records.bind_pool_domain(pool, &rtdb_identity_records::issuer_records::StorageBinding::in_memory("one")).await.unwrap();
    }
    let retry = retry();
    records.reserve_route_move(&cell, &from, &to, db(1), RouteGeneration::FIRST, &Relocation::Lifecycle(retry.clone()), MoveAdmission::Order { name: None }).await.unwrap();
    assert!(!records.append_route_page(&cell, &to, observed.as_ref(), RouteJournalPage::new(close, Vec::new()), None).await.unwrap());
    assert_eq!(records.retire_route_pool(&cell, &to).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
}

#[tokio::test]
async fn a_closed_destination_cancels_the_source_reservation_and_refuses_new_claims() {
    let (records, cell) = records();
    let (from, to) = (Pool::new("p1"), Pool::new("p2"));
    let retry = retry();
    records.bind_name(&cell, &from, "orders", db(1), RouteClaim::Claim).await.unwrap();
    accepted_without_settlement(&records, &cell, db(1), &from,
        RouteWrite::Reserve { to: to.clone(), relocation: Relocation::Lifecycle(retry.clone()) }).await;
    let closed = records.retire_route_pool(&cell, &to).await.unwrap();
    assert_eq!(closed, RoutePosition(2));
    assert_eq!(
        records.reserve_route_move(&cell, &from, &to, db(1), RouteGeneration::FIRST, &Relocation::Lifecycle(retry.clone()), MoveAdmission::Order { name: None }).await.unwrap(),
        MoveReservation::Lost,
    );
    assert_eq!(
        records.bind_name(&cell, &to, "billing", db(2), RouteClaim::Claim).await.unwrap_err().code,
        crate::errors::POOL_CLOSED,
    );
    let source = page(&records, &cell, &from, RoutePosition(2), 16).await;
    assert_eq!(changes(&source), [(db(1), RouteChange::MoveCancelled { from: from.clone(), to }, RouteGeneration(2))]);
    let route = records.read_named_route(&cell, "orders").await.unwrap().unwrap().value;
    assert_eq!(route.pool, from);
    records.forget_route(&cell, &from, db(1), route.stamp()).await.unwrap();
    assert!(records.read_named_route(&cell, "orders").await.unwrap().is_none());
}

/// The holder of the class work checks that the destination is open, and stops before it sends its reservation. A second
/// holder takes the work, finds the destination closed and nothing reserved, and drops the work. Then the reservation lands.
#[tokio::test]
async fn due_recovery_cancels_a_balance_reservation_that_landed_after_its_work_was_dropped() {
    let (records, cell) = records();
    let (from, to, open) = (Pool::new("source"), Pool::new("destination"), Pool::new("open"));
    let (stranded, waiting) = (db(1), db(2));
    for database in [stranded, waiting] {
        records.publish_unnamed_route(&cell, &from, database).await.unwrap();
    }
    let order = Relocation::Balance(Uuid::new_v4());
    records.retire_route_pool(&cell, &to).await.unwrap();
    let dropped = records.reserve_route_move(
        &cell, &from, &to, stranded, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
    ).await.unwrap_err();
    assert_eq!(dropped.code, crate::errors::POOL_CLOSED);
    assert!(!records.holds_move_reservation(&cell, stranded, &order).await.unwrap(), "the second holder drops the work here");

    accepted_without_settlement(&records, &cell, stranded, &from,
        RouteWrite::Reserve { to: to.clone(), relocation: order.clone() }).await;
    records.settled_route_tip(&cell, &from).await.unwrap();
    assert!(records.holds_move_reservation(&cell, stranded, &order).await.unwrap());
    let route = records.read_route(&cell, stranded).await.unwrap().unwrap().value;
    assert_eq!((&route.pool, route.generation), (&from, RouteGeneration::FIRST));
    let later = Relocation::Balance(Uuid::new_v4());
    assert_eq!(records.reserve_route_move(
        &cell, &from, &open, stranded, route.generation, &later, MoveAdmission::Order { name: None },
    ).await.unwrap(), MoveReservation::Lost, "the reservation refuses every later move");
    assert!(records.forget_route(&cell, &from, stranded, route.stamp()).await.is_err(), "and the end of the database");

    accepted_without_settlement(&records, &cell, waiting, &from,
        RouteWrite::Reserve { to: open.clone(), relocation: later.clone() }).await;
    records.settled_route_tip(&cell, &from).await.unwrap();
    let held = UnfinishedMove {
        source: records.read_route(&cell, waiting).await.unwrap().unwrap().value, to: open.clone(), order: later.clone(),
        published: false,
    };
    for _ in 0..2 {
        assert_eq!(records.recover_moves_page(&cell, None).await.unwrap().unfinished, [held.clone()],
            "whether class work names it is for the balancer to read");
    }
    assert!(!records.holds_move_reservation(&cell, stranded, &order).await.unwrap());
    assert!(records.holds_move_reservation(&cell, waiting, &later).await.unwrap(), "a move to an open pool can still be made");
    let route = records.read_route(&cell, stranded).await.unwrap().unwrap().value;
    assert_eq!((&route.pool, route.generation), (&from, RouteGeneration::FIRST.next()));
    assert!(matches!(records.reserve_route_move(
        &cell, &from, &open, stranded, route.generation, &Relocation::Balance(Uuid::new_v4()), MoveAdmission::Order { name: None },
    ).await.unwrap(), MoveReservation::Selected(_)));
}

#[tokio::test]
async fn another_pools_claims_and_disposals_do_not_compete_with_retirement() {
    let (records, cell) = records();
    let (active, empty) = (Pool::new("active"), Pool::new("empty"));
    let observed = records.settled_route_tip(&cell, &empty).await.unwrap();
    let close = RouteEntry {
        position: next_position(observed.as_ref()).unwrap(),
        event: RouteEvent::PoolClosed { pool: empty.clone() },
        projection: None,
    };
    records.claim_route(&cell, "billing", &active, db(2), true).await.unwrap();
    let route = records.read_named_route(&cell, "billing").await.unwrap().unwrap().value;
    records.forget_route(&cell, &active, db(2), route.stamp()).await.unwrap();
    assert!(records.append_route_page(&cell, &empty, observed.as_ref(), RouteJournalPage::new(close, Vec::new()), None).await.unwrap());
    assert_eq!(records.route_tip(&cell, &active).await.unwrap(), RoutePosition(2));
    assert_eq!(records.route_tip(&cell, &empty).await.unwrap(), RoutePosition(1));
}

#[tokio::test]
async fn retry_helps_a_move_after_either_partitions_cas_without_another_admission() {
    for crash_after_source in [true, false] {
        let (records, cell) = records();
        let (from, to) = (Pool::new("p1"), Pool::new("p2"));
        let retry = retry();
        records.claim_route(&cell, "orders", &from, db(1), true).await.unwrap();
        let (source_intent, _) = accepted_without_settlement(&records, &cell, db(1), &from,
            RouteWrite::Reserve { to: to.clone(), relocation: Relocation::Lifecycle(retry.clone()) }).await;
        let mut old_intents = vec![source_intent];
        if !crash_after_source {
            records.settled_route_tip(&cell, &from).await.unwrap();
            let (destination_intent, _) = accepted_without_settlement(&records, &cell, db(1), &to, RouteWrite::Admit).await;
            old_intents.push(destination_intent);
        }

        let restarted = ControlRecords::on(records.store().clone());
        let different_retry = ReceiptKey { key: "another".into(), ..retry.clone() };
        assert_eq!(restarted.reserve_route_move(&cell, &from, &to, db(1), RouteGeneration::FIRST, &Relocation::Lifecycle(different_retry.clone()), MoveAdmission::Order { name: None }).await.unwrap(),
            MoveReservation::Lost);
        let MoveReservation::Selected(admission) = restarted.reserve_route_move(&cell, &from, &to, db(1), RouteGeneration::FIRST, &Relocation::Lifecycle(retry.clone()), MoveAdmission::Order { name: None }).await.unwrap() else { panic!("expected a selected move"); };
        assert_eq!(admission.source, restarted.read_route(&cell, db(1)).await.unwrap().unwrap().value.stamp());
        for old in old_intents {
            restarted.commit_route_intent(&cell, db(1), &old).await.unwrap();
        }
        assert_eq!(restarted.route_tip(&cell, &from).await.unwrap(), RoutePosition(2));
        assert_eq!(restarted.route_tip(&cell, &to).await.unwrap(), RoutePosition(1));
        assert_eq!(restarted.read_named_route(&cell, "orders").await.unwrap().unwrap().value.pool, from);
        assert_eq!(restarted.retire_route_pool(&cell, &to).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
        assert!(restarted.publish_route_move(&cell, &to, db(1), &Relocation::Lifecycle(retry.clone())).await.unwrap().is_none());
        assert!(restarted.publish_route_move(&cell, &from, db(1), &Relocation::Lifecycle(retry.clone())).await.unwrap().is_some());
        assert!(restarted.publish_route_move(&cell, &from, db(1), &Relocation::Lifecycle(retry.clone())).await.unwrap().is_some());
        assert_eq!(restarted.route_tip(&cell, &to).await.unwrap(), RoutePosition(2));
        assert_eq!(restarted.retire_route_pool(&cell, &from).await.unwrap_err().code, crate::errors::POOL_NOT_EMPTY);
        restarted.release_route_move(&cell, &from, db(1), &Relocation::Lifecycle(retry.clone())).await.unwrap();
        assert_eq!(restarted.retire_route_pool(&cell, &from).await.unwrap(), RoutePosition(4));
        assert!(restarted.publish_route_move(&cell, &from, db(1), &Relocation::Lifecycle(retry.clone())).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn regional_publication_cannot_reclaim_a_vacancy_or_adopt_a_second_enrollment() {
    let (records, cell) = records();
    let pool = Pool::new("recovery");
    let database = db(601);
    let first = records.reserve_import(&cell, &pool, database).await.unwrap();
    assert_eq!(records.reserve_import(&cell, &pool, database).await.unwrap(), first);
    assert!(records.reserve_import(&cell, &Pool::new("other"), database).await.is_err());
    records.publish_import(&cell, database, &first).await.unwrap();
    records.publish_import(&cell, database, &first).await.unwrap();
    let route = records.read_route(&cell, database).await.unwrap().unwrap().value;
    assert_eq!(route.incarnation, first.incarnation());
    records.forget_route(&cell, &pool, database, route.stamp()).await.unwrap();
    assert!(records.publish_import(&cell, database, &first).await.is_err());
    let second = records.reserve_import(&cell, &pool, database).await.unwrap();
    assert_ne!(second, first);
    assert!(!records.import_enrolled(&cell, database, &first).await.unwrap());
    assert!(records.publish_import(&cell, database, &first).await.is_err());
    assert!(records.read_route(&cell, database).await.unwrap().is_none());
    records.publish_unnamed_route(&cell, &pool, db(602)).await.unwrap();
    assert!(records.reserve_import(&cell, &pool, db(602)).await.is_err());
}

#[tokio::test]
async fn a_departed_database_is_gone_only_at_its_end_and_a_stale_pool_learns_the_current_one() {
    use logkeeper_contract::{GroupId, OwnerGroup, ScopeId};
    use rtdb_log::physical::{DurablePoint, EMPTY_CHAIN, EndCause, Head, HeadVersion, Lsn, SealedCut, Versioned};

    let (records, cell) = records();
    let (from, middle, to) = (Pool::new("p1"), Pool::new("p2"), Pool::new("p3"));
    let database = db(9);
    let cut = SealedCut { through: Lsn(0), chain: EMPTY_CHAIN, opaque_root_digest: [0; 32] };
    let head_in = |pool: &str, ended: bool| Versioned {
        owner: GroupId::new(ScopeId::new("domain").unwrap(), OwnerGroup::new(pool).unwrap()),
        version: HeadVersion(9),
        annex: Default::default(),
        value: if ended {
            Head::Ended { cut, cause: EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo: Default::default() } }
        } else {
            Head::Sealed { cut, proof: DurablePoint::Empty }
        },
    };
    let code = |answer: Result<Departure>| answer.unwrap_err().code;
    let (records, cell) = (&records, &cell);
    let relocate = |source: Pool, target: Pool, generation: RouteGeneration| async move {
        let owner = Relocation::Balance(Uuid::new_v4());
        records.reserve_route_move(cell, &source, &target, database, generation, &owner, MoveAdmission::Order { name: None }).await.unwrap();
        records.publish_route_move(cell, &source, database, &owner).await.unwrap().unwrap();
        records.release_route_move(cell, &source, database, &owner).await.unwrap();
    };

    records.publish_unnamed_route(cell, &from, database).await.unwrap();
    assert_eq!(code(records.departure(cell, &from, database, &head_in("p2", false)).await), crate::errors::MOVE_IN_FLIGHT,
        "the route still names the pool the database left");
    relocate(from.clone(), middle.clone(), RouteGeneration::FIRST).await;
    assert_eq!(code(records.departure(cell, &from, database, &head_in("p3", false)).await), crate::errors::MOVE_IN_FLIGHT,
        "the head is one move ahead of the route, and the database is alive");
    relocate(middle, to.clone(), RouteGeneration(2)).await;

    let route = records.read_route(cell, database).await.unwrap().unwrap().value;
    let departure = records.departure(cell, &from, database, &head_in("p3", false)).await.unwrap();
    assert_eq!(departure, Departure::Moved(route), "a pool two moves behind learns the current pool");
    assert_eq!(departure.refusal().moved_to(), Some(("p3", 3)));
    assert_eq!(records.departure(cell, &from, database, &head_in("p3", true)).await.unwrap(), Departure::Gone);

    let stranger = records.departure(cell, &Pool::new("p4"), database, &head_in("p3", false)).await.unwrap_err();
    assert_eq!(stranger.code, rtdb_history::attachment::errors::DATABASE_NOT_HELD);
    assert!(!stranger.to_string().contains("p3"), "a pool that never held the database does not name the one that does");
}
