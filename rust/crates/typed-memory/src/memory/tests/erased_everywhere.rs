//! After the purge of an erase, a snapshot of the database holds none of the erased content except the keys of rows, in either
//! form and in any cut. A key goes as the retained floor reaches the commit of the erase, and the erase is purged from then on.
//!
//! A snapshot is written without compression or encryption, so the search looks for the markers in its bytes. It sees no value
//! that is stored only in a computed form, and nothing of a snapshot that a client exported before the erase.

use rtdb_typed::{instant::{Edit, Op, Sample}, model::ValidMode, purge::ErasureState};

use super::*;

const UNIT: &[u8] = b"unit/q7w8e9r0t1y2";
const KEPT: &str = "kept0u1i2o3p4";
/// The value of a row, the value that replaces it, the value and the unit of a deleted row, and each part of a sample.
const ERASED: [&str; 9] = [
    "row0a1s2d3f4g5", "next0h1j2k3l4z", "gone0x1c2v3b4n", "unit/q7w8e9r0t1y2", "place0m1n2b3v4", "series0c1x2z3l4", "keyof0k1j2h3g4",
    "sample0f1d2s3a4", "label0p1o2i3u4",
];

fn samples() -> TableName { TableName::new("app", "samples").unwrap() }

fn sample() -> Mutation {
    let [.., place, series, key, value, label] = ERASED.map(|marker| marker.as_bytes().to_vec());
    Mutation::InstantSeries(Edit {
        table: samples(), place, series_id: series, key_payload: key, label: label.clone(),
        op: Op::Put(Sample {
            at_micros: 4, accepted_micros: None, expires_after_micros: None, expires_micros: None, value, label, units: [UNIT.to_vec()].into(),
        }),
    })
}

/// A trim of the same series that hits no sample. It names the series all the same.
fn empty_trim() -> Mutation {
    let Mutation::InstantSeries(edit) = sample() else { unreachable!() };
    Mutation::InstantSeries(Edit { op: Op::Span { from: 40, to: Some(50) }, ..edit })
}

/// A database whose retained cuts hold each marker.
fn written() -> MemoryDatabase {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let series = Mutation::Define(TableDef {
        table: samples(), valid_mode: ValidMode::Instant, expires: true, indexes: vec![], place_by: None, domain: None, rewind_exempt: false,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(),
    });
    let steps = [
        vec![definition(), series],
        vec![put(1, ERASED[0], UNIT), put(2, ERASED[2], UNIT), put(3, KEPT, b"unit/kept"), sample()],
        vec![put(1, ERASED[1], UNIT), Mutation::Delete {
            table: table(), place: b"one".to_vec(), id: vec![2], units: [UNIT.to_vec()].into(),
        }, empty_trim()],
    ];
    for (time, ops) in (1..).zip(steps) { assert!(matches!(apply(&mut db, time, ops), Evidence::Applied { .. })); }
    db
}

fn found(bytes: &[u8]) -> Vec<&'static str> {
    ERASED.into_iter().chain([KEPT])
        .filter(|marker| holds(bytes, marker)).collect()
}

/// A receipt is stored as JSON, which writes a byte string as a list of numbers.
fn holds(bytes: &[u8], marker: &str) -> bool {
    let listed = marker.bytes().map(|byte| byte.to_string()).collect::<Vec<_>>().join(",");
    [marker, &listed].iter().any(|form| bytes.windows(form.len()).any(|window| window == form.as_bytes()))
}

fn erase(db: &mut MemoryDatabase, time: u8) -> [u8; 16] {
    let Evidence::Applied { erasures, .. } = apply(db, time, vec![erase_unit(UNIT)]) else { panic!("applied erase") };
    erasures[0]
}

#[test]
fn a_full_snapshot_holds_nothing_erased_except_the_keys_that_keep_the_erase_pending() {
    let mut db = written();
    let all: Vec<_> = ERASED.into_iter().chain([KEPT]).collect();
    assert_eq!(found(&db.export_full_snapshot_bytes().unwrap()), all, "the search is blind");

    let id = erase(&mut db, 4);
    let (full, materialized) = (db.export_full_snapshot_bytes().unwrap(), db.export_snapshot_bytes().unwrap());
    let key = rtdb_value::place::row_key(b"one", &[1]);
    let holds_key = |bytes: &[u8]| bytes.windows(key.len()).any(|window| window == key);
    for bytes in [&full, &materialized] { assert_eq!(found(bytes), [KEPT]); }
    assert!(holds_key(&full), "without the key the erase could settle");
    assert!(!holds_key(&materialized), "a materialized snapshot keeps what a reclaim to the head keeps");
    let state = db.erase_status(&id).unwrap();
    assert!(matches!(state, ErasureState::Pending { family_masked: true, .. }));
    assert_eq!(MemoryDatabase::from_full_snapshot_bytes(db.key, &full).unwrap().erase_status(&id).unwrap(), state);
    assert!(purged(&MemoryDatabase::from_snapshot_bytes(db.key, &materialized).unwrap(), &id));
}

const PLACE: &str = "person4f5g6h7j8k";
const ID: &str = "email3d4f5g6h7j";

fn named(body: &str, unit: &[u8]) -> Mutation {
    let Mutation::Put { table, row } = put(1, body, unit) else { unreachable!() };
    Mutation::Put { table, row: PutRow { place: PLACE.into(), id: ID.into(), ..row } }
}

/// A database whose rows have a key that names a person, with the erase of one of them as its commit 4.
fn named_and_erased() -> (MemoryDatabase, [u8; 16]) {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![named(ERASED[0], UNIT), put(3, KEPT, b"unit/kept")]);
    apply(&mut db, 3, vec![named(ERASED[1], UNIT)]);
    let id = erase(&mut db, 4);
    assert_eq!(db.head, 4);
    (db, id)
}

fn names_the_row(db: &MemoryDatabase) -> bool {
    let bytes = db.export_full_snapshot_bytes().unwrap();
    assert_eq!(found(&bytes), [KEPT]);
    holds_key(&bytes)
}

fn holds_key(bytes: &[u8]) -> bool {
    [PLACE, ID].iter().any(|part| holds(bytes, part))
}

fn standing_rows(db: &MemoryDatabase) -> usize {
    db.state.tables[&table()].rows.values().filter(|events| events.iter().any(|event| event.row().is_some())).count()
}

fn purged(db: &MemoryDatabase, id: &[u8; 16]) -> bool { matches!(db.erase_status(id).unwrap(), ErasureState::Purged { .. }) }

/// The first event of the commit `at`, which leaves the rest of the commit unread.
fn inside(at: u64) -> ChangeCursor {
    ChangeCursor::Event { version: Version(at), ordinal: std::num::NonZeroU64::MIN }
}

fn read(db: &MemoryDatabase, after: ChangeCursor) -> Changes {
    let selection = Selection {
        table: table(), places: BTreeSet::new(), families: BTreeSet::new(), filter: None,
        projection: rtdb_typed::interest::ChangeProjection::Full,
    };
    db.changes(after, None, ChangeLimits::default(), &selection, &ScopeFilter::Unrestricted).unwrap()
}

#[test]
fn the_key_of_an_erased_row_goes_as_the_floor_reaches_the_erase_and_no_further_commit_is_needed() {
    let (mut db, id) = named_and_erased();
    db.reclaim(Version(3)).unwrap();
    assert!(names_the_row(&db) && !purged(&db, &id));
    assert!(matches!(read(&db, ChangeCursor::Commit(Version(3))), Changes::Page { .. }));

    db.witness_time(Timestamp(9));
    assert_eq!(db.reclaim(Version(4)).unwrap().floor.basis.version(), Version(4));
    assert!(!names_the_row(&db));
    let state = db.erase_status(&id).unwrap();
    let ErasureState::Purged { observed, .. } = &state else { panic!("no key is left") };
    assert_eq!(*observed, Timestamp(9), "the purge took until the key went");
    let Changes::Expired(ended) = read(&db, inside(4)) else { panic!("the commit of the erase is told no more") };
    assert_eq!(ended.end, rtdb_typed::changes::FeedEnd::Retired { floor: 4 });
    assert!(matches!(read(&db, ChangeCursor::Commit(Version(4))), Changes::Page { .. }));
    assert_eq!(standing_rows(&db), 1);

    let between = db.export_full_snapshot_bytes().unwrap();
    assert_eq!(MemoryDatabase::from_full_snapshot_bytes(db.key, &between).unwrap().erase_status(&id).unwrap(), state);
    let again = erase(&mut db, 10);
    assert!(purged(&db, &again) && purged(&db, &id));
}

#[test]
fn the_key_of_an_erased_row_goes_with_a_floor_above_the_erase() {
    let (mut db, id) = named_and_erased();
    apply(&mut db, 5, vec![put(5, KEPT, b"unit/kept")]);
    assert!(names_the_row(&db));
    db.reclaim(Version(5)).unwrap();
    assert!(!names_the_row(&db) && purged(&db, &id));
    assert!(matches!(read(&db, inside(5)), Changes::Page { .. }), "a commit that erased nothing is told on");
}

/// The answer is about the engine. A file from before still holds the key, so whoever opens it gets the erase as pending again.
#[test]
fn an_older_checkpoint_brings_the_key_and_the_pending_erase_back_until_its_own_reclaim() {
    let (mut db, id) = named_and_erased();
    let older = db.export_full_snapshot_bytes().unwrap();
    db.reclaim(Version(4)).unwrap();
    assert!(purged(&db, &id));

    let mut reopened = MemoryDatabase::from_full_snapshot_bytes(db.key, &older).unwrap();
    assert!(names_the_row(&reopened) && !purged(&reopened, &id));
    reopened.reclaim(Version(4)).unwrap();
    assert!(!names_the_row(&reopened) && purged(&reopened, &id));
}

#[test]
fn a_pin_inside_the_erase_keeps_the_key_and_a_pin_after_it_does_not() {
    let (mut db, id) = named_and_erased();
    let mut pin = db.enroll_cursor(inside(4), 7, b"reader", Timestamp(5), None).unwrap();
    assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().floor.basis.version(), Version(4));
    assert!(names_the_row(&db) && !purged(&db, &id));
    assert!(matches!(read(&db, inside(4)), Changes::Page { .. }));

    db.advance_cursor_pin(&mut pin, ChangeCursor::Commit(Version(4)), Timestamp(6)).unwrap();
    assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().floor.basis.version(), Version(4));
    assert!(!names_the_row(&db) && purged(&db, &id));
    assert!(db.enroll_cursor(inside(4), 8, b"reader", Timestamp(7), None).is_err());
}

#[test]
fn materialization_keeps_a_retained_key_with_its_own_erase() {
    let (mut db, first) = named_and_erased();
    let _pin = db.enroll_cursor(ChangeCursor::Commit(Version(3)), 7, b"reader", Timestamp(5), None).unwrap();
    let Evidence::Applied { erasures, .. } = apply(&mut db, 6, vec![erase_unit(b"unit/never-held")]) else {
        panic!("applied second erase")
    };
    let second = erasures[0];
    assert!(!purged(&db, &first));
    assert!(purged(&db, &second));
    let ready = db.ready_for_publication();
    let image = db.export_snapshot_bytes().unwrap();
    let db = MemoryDatabase::from_snapshot_bytes(db.key, &image).unwrap();
    assert!(!purged(&db, &first));
    assert!(purged(&db, &second));
    assert_eq!(db.ready_for_publication(), ready);
}

#[test]
fn a_pin_before_the_erase_keeps_it_pending_until_its_release() {
    let (mut db, id) = named_and_erased();
    let pin = db.enroll_cursor(ChangeCursor::Commit(Version(3)), 7, b"reader", Timestamp(5), None).unwrap();
    assert_eq!(db.reclaim(db.cut().basis.version()).unwrap().floor.basis.version(), Version(3));
    assert!(names_the_row(&db) && !purged(&db, &id));
    db.release_cursor_pin(pin, Timestamp(6)).unwrap();
    db.reclaim(db.cut().basis.version()).unwrap();
    assert!(!names_the_row(&db) && purged(&db, &id));
}

#[test]
fn a_wakeup_lane_keeps_the_key_until_it_has_read_the_erase() {
    use rtdb_history::row_deadline::RowRange;
    use rtdb_typed::{
        changes::{WriterChangeCursor, lanes::{LaneCommit, LaneCount, LaneGuard}},
        submit::wakeup_lane::{WakeupInterest, WakeupLaneMutation, WakeupMutation},
    };

    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let wakeup = uuid::Uuid::from_u128(75);
    let members = Some(rtdb_value::place::Selector::Places(BTreeSet::from([PLACE.into()])));
    let interest = WakeupInterest::new_keyed(wakeup, table(), members, KeySelector::RowId, LaneCount::ONE).unwrap();
    apply(&mut db, 2, vec![named(ERASED[0], UNIT), put(3, KEPT, b"unit/kept"), Mutation::Wakeup(WakeupMutation::Enroll(interest))]);
    let advance = |db: &mut MemoryDatabase, time: u8, revised_at, through| {
        db.fire_due_deadlines(Timestamp(i64::from(time) - 1)).unwrap();
        let due = db.fired_deadlines(RowRange { table: None, start: &[], end: None }, None, 1).unwrap();
        let commit = LaneCommit::Advance {
            lane: LaneGuard { start: 0, layout_generation: Version(2), revised_at }, firing: due[0].slot.armed.event_id, through, lost: None,
        };
        let mutation = WakeupMutation::Lane(WakeupLaneMutation { wakeup, place: PLACE.into(), commit });
        assert!(matches!(apply(db, time, vec![Mutation::Wakeup(mutation)]), Evidence::Applied { .. }));
    };
    advance(&mut db, 3, Version(2), WriterChangeCursor::commit(Version(2)));
    let id = erase(&mut db, 4);
    assert_eq!(db.reclaim(Version(4)).unwrap().floor.basis.version(), Version(3), "the erase woke the lane, which has not read it");
    assert!(!purged(&db, &id));

    let through = db.writer_change_cursor(inside(4)).unwrap();
    advance(&mut db, 5, Version(3), through);
    assert_eq!(db.reclaim(Version(4)).unwrap().floor.basis.version(), Version(4));
    assert!(purged(&db, &id), "the lane has read the erase and is owed nothing");

    apply(&mut db, 6, vec![named(KEPT, b"unit/kept")]);
    assert_eq!(db.state.wakeup_history_after(), Some(Version(5)), "the next wake moves the lane out of the commit that is told no more");
}

/// The drop of a table answers with the key of each row whose deadline it ended.
#[test]
fn an_erase_takes_the_key_out_of_the_receipt_that_dropped_the_table() {
    use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    let due = Mutation::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress {
            key: Key { table: table().table_ref(), bytes: rtdb_value::place::row_key(PLACE.as_bytes(), ID.as_bytes()).into() },
            role: "due".into(),
        },
        edit: rtdb_history::row_deadline::Edit::Set { at_micros: 40 },
    });
    apply(&mut db, 2, vec![named(ERASED[0], UNIT), due]);
    let dropped = apply(&mut db, 3, vec![Mutation::DropTable { table: table(), permit: [7; 32] }]);
    let Evidence::Applied { cancelled, .. } = dropped else { panic!("applied drop") };
    assert_eq!(cancelled.len(), 1);
    db.reclaim(Version(3)).unwrap();
    assert!(holds_key(&db.export_full_snapshot_bytes().unwrap()), "only a receipt can name it now");

    let id = erase(&mut db, 4);
    assert!(purged(&db, &id));
    let slot = rtdb_typed::submit::receipt_key(&[4; 32], &perpetual_key(3));
    assert!(matches!(db.receipts[&slot], MemoryReceipt::Redacted { position: Version(3) }));
    assert!(!holds_key(&db.export_full_snapshot_bytes().unwrap()));
}

#[test]
fn a_row_written_again_keeps_its_key_and_the_erase_is_purged() {
    let (mut db, id) = named_and_erased();
    apply(&mut db, 5, vec![named(KEPT, b"unit/kept")]);
    db.reclaim(Version(5)).unwrap();
    assert!(names_the_row(&db) && purged(&db, &id));
    assert_eq!(standing_rows(&db), 2);
}

#[test]
fn an_open_fork_keeps_the_key_in_its_parent_and_loses_its_own() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    apply(&mut db, 2, vec![named(ERASED[0], UNIT), put(3, KEPT, b"unit/kept")]);
    let mut fork = db.fork([2; 16], db.head, db.key, ForkShare::Branch(None)).unwrap();
    let id = erase(&mut db, 4);
    assert!(db.has_pending_settlement());
    assert_eq!(db.erasures.lock().unwrap().pending_members(), BTreeSet::from([fork.id]));
    fork.purge(Timestamp(5)).unwrap();
    assert!(!db.has_pending_settlement());
    assert!(db.erasures.lock().unwrap().pending_members().is_empty());
    assert!(!purged(&db, &id));
    fork.reclaim(Version(fork.head)).unwrap();
    assert!(!names_the_row(&fork));
    assert_eq!(db.reclaim(Version(db.head)).unwrap().floor.basis.version(), Version(2));
    assert!(names_the_row(&db) && !purged(&db, &id));
    assert_eq!(db.erasures.lock().unwrap().key_targets().get(&db.id), Some(&Version(db.head)));

    drop(fork);
    db.reclaim(Version(db.head)).unwrap();
    assert!(!names_the_row(&db) && purged(&db, &id));
    assert!(db.erasures.lock().unwrap().key_targets().is_empty());
}

#[test]
fn a_fork_after_an_erase_holds_no_key_of_it() {
    let (db, _) = named_and_erased();
    let fork = db.fork([2; 16], db.head, db.key, ForkShare::Branch(None)).unwrap();
    assert!(names_the_row(&db) && !names_the_row(&fork));
}

#[test]
fn the_next_deadline_is_the_earliest_that_still_has_to_fire() {
    use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineEdit};
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    apply(&mut db, 1, vec![definition()]);
    assert_eq!(db.next_deadline().unwrap(), None);
    let set = |id: u8, at_micros| Mutation::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress {
            key: Key { table: table().table_ref(), bytes: rtdb_value::place::row_key(b"one", &[id]).into() }, role: "due".into(),
        },
        edit: rtdb_history::row_deadline::Edit::Set { at_micros },
    });
    apply(&mut db, 2, vec![put(1, ERASED[0], UNIT), set(1, 40), put(3, KEPT, b"unit/kept"), set(3, 50)]);
    assert_eq!(db.next_deadline().unwrap(), Some(Timestamp(40)));
    erase(&mut db, 4);
    assert_eq!(db.next_deadline().unwrap(), Some(Timestamp(50)));
    db.fire_due_deadlines(Timestamp(50)).unwrap();
    assert_eq!(db.next_deadline().unwrap(), None, "a deadline that fired is not armed");
}

/// A second erase of the unit finds no version, and the key that the first one left is still there.
#[test]
fn an_erase_repeated_over_a_kept_key_is_not_purged_either() {
    let mut db = written();
    erase(&mut db, 4);
    let again = erase(&mut db, 5);
    assert!(matches!(db.erase_status(&again).unwrap(), ErasureState::Pending { .. }));
}

#[test]
fn an_erase_that_reached_only_samples_is_purged_in_every_member() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let series = Mutation::Define(TableDef {
        table: samples(), valid_mode: ValidMode::Instant, expires: true, indexes: vec![], place_by: None, domain: None, rewind_exempt: false,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(),
    });
    for (time, ops) in (1..).zip([vec![definition(), series], vec![put(3, KEPT, b"unit/kept"), sample()]]) {
        assert!(matches!(apply(&mut db, time, ops), Evidence::Applied { .. }));
    }
    let mut fork = db.fork([2; 16], db.head, db.key, ForkShare::Branch(None)).unwrap();
    let id = erase(&mut db, 4);
    assert!(matches!(db.erase_status(&id).unwrap(), ErasureState::Pending { .. }));
    fork.purge(Timestamp(5)).unwrap();
    let state = db.erase_status(&id).unwrap();
    let ErasureState::Purged { observed, evidence, .. } = &state else { panic!("purged family") };
    assert_eq!((*observed, &evidence.databases[..]), (Timestamp(5), &[DatabaseId(db.id), DatabaseId(fork.id)][..]));
    let reopened = MemoryDatabase::from_full_snapshot_bytes(db.key, &db.export_full_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(reopened.erase_status(&id).unwrap(), state);
}

/// The control: a fork that has not settled the erase of its parent still holds the content.
#[test]
fn a_fork_holds_erased_content_until_its_purge() {
    let mut db = written();
    let mut fork = db.fork([2; 16], db.head, db.key, ForkShare::Branch(None)).unwrap();
    let id = erase(&mut db, 4);
    assert_eq!(db.purged_members(&id), [(DatabaseId(db.id), Some(Timestamp(4))), (DatabaseId(fork.id), None)]);
    assert!(found(&fork.export_full_snapshot_bytes().unwrap()).contains(&ERASED[1]), "the search is blind");

    fork.purge(Timestamp(5)).unwrap();
    assert_eq!(db.purged_members(&id)[1].1, Some(Timestamp(5)));
    for member in [&db, &fork] { assert_eq!(found(&member.export_full_snapshot_bytes().unwrap()), [KEPT]); }
}

#[test]
fn family_reclaims_a_descendant_key_at_the_same_floor_after_cursor_release() {
    use crate::memory::family::{Families, KeptCopy};

    let (parent, child) = ([1; 16], [2; 16]);
    let mut directory = Families::default();
    let mut db = MemoryDatabase::create(parent, [8; 32]);
    apply(&mut db, 1, vec![definition()]);
    directory.register_root(&db, None).unwrap();
    let mut branch = directory.fork(&db, 1, KeptCopy { id: child, token_key: [7; 32] }, ForkShare::Branch(None)).unwrap();
    directory.attach_fork(&branch).unwrap();
    apply(&mut branch, 3, vec![named(ERASED[0], UNIT)]);
    directory.begin().unwrap().observe(child, branch.head, branch.retained_floor().0).unwrap();
    let mut members = BTreeMap::from([(parent, db), (child, branch)]);
    let id = erase(members.get_mut(&parent).unwrap(), 4);
    let mut turn = directory.begin().unwrap();
    let report = turn.settle(parent, &mut members).unwrap();
    assert_eq!(report.resolved.len(), 1);
    let at = report.resolved[0].basis.version();
    assert_eq!(at, Version(4));
    let pin = directory.control(members.get_mut(&child).unwrap(), |db| {
        db.enroll_cursor(inside(at.0), 11, b"subscriber", Timestamp(5), None)
    }).unwrap().unwrap();
    let before = directory.epoch();
    let waiting = directory.progress(parent, &mut members).unwrap();
    assert_eq!(directory.epoch(), before);
    assert_eq!(waiting.collections.len(), 1);
    assert_eq!(waiting.collections[0].database, child);
    assert_eq!(waiting.collections[0].requested, at);
    assert!(waiting.collections[0].keys_retained);
    assert_eq!(members[&child].retained_floor(), at);
    assert!(!purged(&members[&parent], &id));
    assert!(!directory.progress(parent, &mut members).unwrap().advanced);

    directory.control(members.get_mut(&child).unwrap(), |db| {
        db.release_cursor_pin(pin, Timestamp(6))
    }).unwrap().unwrap();
    directory.simulate_remaining_turns(0);
    let head = members[&child].cut();
    let released = directory.progress(parent, &mut members).unwrap();
    assert!(released.advanced);
    assert!(!released.collections[0].keys_retained);
    assert_eq!(members[&child].retained_floor(), at);
    assert_eq!(members[&child].cut(), head);
    assert!(purged(&members[&parent], &id));
    assert!(directory.progress(parent, &mut members).unwrap().collections.is_empty());
    assert_eq!(directory.epoch(), u64::MAX);
}

#[test]
fn inherited_purge_cannot_extend_a_sealed_fork_ceiling() {
    use crate::memory::{family::{Families, KeptCopy}, family::transition::ForkCut};

    let (parent, child) = ([1; 16], [2; 16]);
    let mut directory = Families::default();
    let mut db = MemoryDatabase::create(parent, [8; 32]);
    apply(&mut db, 1, vec![definition()]);
    directory.register_root(&db, None).unwrap();
    let mut branch = directory.fork(&db, 1, KeptCopy { id: child, token_key: [7; 32] }, ForkShare::Branch(None)).unwrap();
    directory.attach_fork(&branch).unwrap();
    apply(&mut branch, 3, vec![named(ERASED[0], UNIT)]);
    directory.begin().unwrap().observe(child, branch.head, branch.retained_floor().0).unwrap();
    let next = [3; 16];
    let successor = directory.fork(
        &branch, branch.head, KeptCopy { id: next, token_key: [6; 32] }, ForkShare::Continue,
    ).unwrap();
    let hold = crate::memory::family::transition::TerminalRetention::new(
        Timestamp(3), std::time::Duration::from_micros(10), 10,
    ).unwrap();
    let cut = branch.family_cut();
    directory.attach_fork(&successor).unwrap();
    let closing = directory.seal_successor(branch.standalone_writer(), cut, successor.standalone_writer(), hold).unwrap();
    let mut members = BTreeMap::from([(parent, db), (child, branch), (next, successor)]);
    erase(members.get_mut(&parent).unwrap(), 4);
    let report = directory.begin().unwrap().settle(parent, &mut members).unwrap();
    assert!(report.resolved.iter().any(|at| at.basis.database_id() == child));
    let db = &members[&child];
    assert!(db.head > closing.basis.position());
    assert_eq!(db.terminal_cut(), Some(closing));
    assert_eq!(db.fork_cut(db.head, Timestamp(12)), ForkCut::PastSeal);
    assert!(db.fork([4; 16], db.head, [6; 32], ForkShare::Branch(None)).is_err());
    let bytes = directory.export_full_snapshot_bytes(members.values()).unwrap();
    let keys = BTreeMap::from([(parent, [8; 32]), (child, [7; 32]), (next, [6; 32])]);
    let (_, reopened) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
    let sealed = &reopened[&child];
    assert_eq!(sealed.terminal_cut(), Some(closing));
    assert!(matches!(sealed.terminal().unwrap().route,
        crate::memory::family::transition::TerminalRoute::Successor { child, .. } if child == next));
    assert_eq!(sealed.fork_cut(cut.position, Timestamp(12)), ForkCut::Open);
    assert_eq!(sealed.fork_cut(cut.position, Timestamp(13)), ForkCut::HoldEnded);
}
