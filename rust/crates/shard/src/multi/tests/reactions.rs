//! Reaction dues at N > 1 (SHARD-v2 R73): each owner projects its own ordered decision, or its own share of a cross-shard
//! transaction, into the reaction custody slots of its own database, in the append that holds the frame; a stale cursor
//! guard refuses the owner's append before any of it commits; a reaction custody address resolves by its member place.
//!
//! Fixtures are GUESSED where marked: these tests are written unrun, under the implement-first rule.

use crate::write::placement::PlacementFold;
use rtdb_fold_persisted::row_deadlines::enrollments::ReactionEnrollment;
use rtdb_history::row_deadline::{REACTION_PURPOSE, Slot};
use rtdb_typed::submit::{self as adapter, reaction::{ReactionAddress, ReactionInterest, ReactionMutation}};

use super::{
    executor::{id_on, orders, placed, plain},
    expiring::{PRINCIPAL, applied, judged, lasting, lasting_definition, put_lasting, typed},
    *,
};

const INTEREST: u128 = 0x7e;

fn interest() -> uuid::Uuid { uuid::Uuid::from_u128(INTEREST) }

/// The enrollment of every row of `lasting`, by `PRINCIPAL`, enrolled at `at`.
fn enrollment(at: u64) -> ReactionEnrollment {
    ReactionEnrollment::new(PRINCIPAL, ReactionInterest::new(interest(), lasting(), None, None).unwrap(), Version(at))
}

/// A database whose home writer holds `lasting` defined, its custody root holding the enrollment of every `lasting` row.
async fn enrolled() -> (Database, ShardWriter) {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));
    database.log.adopt_reaction_enrollments(vec![enrollment(0)]).await.unwrap();
    (database, home)
}

/// The custody address of the cursor of `lasting` at the member place `home`.
fn custody() -> ReactionAddress { ReactionAddress::new(lasting().table_ref(), b"home", interest()).unwrap() }

#[tokio::test]
async fn an_owner_s_decision_stages_the_matched_wake_in_the_append_that_holds_it() {
    let (database, mut home) = enrolled().await;
    let before = database.log.append_sizes().len();
    let put = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut home, put).await));
    let slots = database.log.reaction_slots();
    assert_eq!(slots.keys().cloned().collect::<Vec<_>>(), vec![custody().row().clone()], "one custody slot per cursor, at its address");
    assert!(matches!(slots[custody().row()].get(REACTION_PURPOSE), Some(Slot::Armed(armed)) if armed.at_micros == 0),
        "the matched wake is armed at once");
    assert_eq!(database.log.append_sizes().len(), before + 1, "the wake settled in the one append that held the frame");
}

/// A refused or unmatched write sets no wake: the projection reads the owner's own effects alone.
#[tokio::test]
async fn a_write_of_another_table_sets_no_wake() {
    let (database, mut home) = enrolled().await;
    let define = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Define(rtdb_typed::model::TableDef {
        table: rtdb_typed::model::TableName::new("app", "other").unwrap(), ..lasting_definition()
    })]);
    assert!(applied(&judged(&mut home, define).await));
    assert!(database.log.reaction_slots().is_empty());
}

/// SHARD-v2 R73: the in-memory owner append refuses a stale cursor guard before any of it commits. GUESSED: the refusal reaches
/// the caller as the request's error, and the writer's stream holds no frame of it.
#[tokio::test]
async fn a_stale_cursor_guard_refuses_the_owner_s_append_before_it_commits() {
    let (database, mut home) = enrolled().await;
    let put = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut home, put).await));
    let slots = database.log.reaction_slots();
    let frames = database.log.frames().len();

    let stale = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: interest(), place: b"home".to_vec(), event: uuid::Uuid::from_u128(0xdead), through: Version(1),
    })]);
    let reply = home.run(std::slice::from_ref(&stale)).await.remove(0);
    assert!(reply.is_err(), "a cursor naming no pending firing is stale");
    assert_eq!(database.log.frames().len(), frames, "nothing of the refused append committed");
    assert_eq!(database.log.reaction_slots(), slots, "the custody slot is as it was");
}

/// SHARD-v2 R73: each participant of a cross-shard transaction projects its own share alone. Home's copy observes the `lasting`
/// row home owns; the coordinator, shard 1, whose custody root holds no enrollment, observes nothing. GUESSED: the `placed`
/// fixture's shard 1 coordinates a write anchored at `ONE`.
#[tokio::test]
async fn each_owner_projects_only_its_own_share_of_a_cross_shard_transaction() {
    let (database, mut writers) = placed(3, plain, Arc::new(NoClaims)).await;
    let define = typed(&writers[0], 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut writers[0], define).await));
    let put = typed(&writers[0], 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut writers[0], put).await));
    database.log.adopt_reaction_enrollments(vec![enrollment(0)]).await.unwrap();

    let order = id_on(&writers[2], ShardId(2));
    let removal = GuardedWrite {
        then: vec![
            RowEffect::Delete { table: lasting().table_ref(), ids: vec![EntityId::Binary(rtdb_value::place::row_key(b"home", b"r1"))], valid: None },
            RowEffect::Delete { table: orders(), ids: vec![EntityId::Integer(order)], valid: None },
        ].into(),
        ..delete(b"cross-reaction", ONE)
    };
    writers[1].catch_up().await.unwrap();
    writers[1].transact(&[removal]).await.remove(0).unwrap();
    let slots = database.log.reaction_slots();
    assert!(slots.contains_key(custody().row()), "home's copy observed the row home owns, in home's own custody root");
}

/// SHARD-v2 R73: a reaction custody address resolves by its member place, never as an ordinary row's key: a place at home
/// is home's.
#[tokio::test]
async fn a_synthetic_reaction_address_resolves_by_its_member_place() {
    let (database, home) = enrolled().await;
    let reads = super::reads::reads_of(&database, [home.reader()]);
    let holders = reads.deadline_holders(uuid::Uuid::from_u128(1), &lasting().table_ref(), &custody().row().row_key).unwrap();
    assert_eq!(holders.one().map(|owner| owner.shard), Some(ShardId::HOME));
}

/// SHARD-v2 R73, R57 §1: a member place several shards own names each of them as a custodian of the cursor, each judged
/// adopted on a cell it owns of the place, never one holder by the address alone; a place one shard owns whole names that
/// shard alone; a custodian that has not adopted the `Place` that gave it its cells is refused retryably. GUESSED fixture:
/// shard 1, with no stream of its own, took the upper half of the cells of place 0x50 from home at version 10.
#[test]
fn a_split_member_place_names_each_of_its_owners_as_a_custodian_of_the_cursor() {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_fold_persisted::history::ShardPlacement;
    use crate::{DeadlineHolders, reaction_holders_in};
    let home = uuid::Uuid::from_u128(1);
    let cells = |start: u64, end: u64| PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) };
    let (low, high) = (0x50u64 << 56, 0x51u64 << 56);
    let placement = ShardPlacement::default()
        .fold_record(&ShardRecord::Place { places: vec![cells(low | 0x8000_0000, high)], shard: ShardId(1), epoch: 1, seat: None }, 10)
        .unwrap();
    let split = rtdb_value::id::Place::At([0x50, 0, 0, 0]);

    let holders = reaction_holders_in(&placement, &[], home, split, |_, _| true).unwrap();
    let DeadlineHolders::Custodians(custodians) = &holders else { panic!("a split place names its custodians: {holders:?}") };
    assert_eq!(custodians.iter().map(|owner| owner.shard).collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(1)]);
    assert_eq!(custodians[1].place, Some(Version(10)), "shard 1 is judged on a cell the Place at 10 gave it");
    assert!(holders.one().is_none());
    assert_eq!(holders.owners().len(), 2);

    let whole = rtdb_value::id::Place::At([0x60, 0, 0, 0]);
    let one = reaction_holders_in(&placement, &[], home, whole, |_, _| true).unwrap();
    assert_eq!(one.one().map(|owner| owner.shard), Some(ShardId::HOME), "a place one shard owns whole names it alone");

    let unadopted = reaction_holders_in(&placement, &[], home, split, |_, _| false).unwrap_err();
    assert_eq!(unadopted.code, crate::errors::DEADLINE_HOLDER_UNADOPTED, "until the custodian adopts, the giver's slot may be the exact one");
}

/// SHARD-v2 R60 P1 §4, D-a: a birth at `u` resolves a deadline's holder at `u`, never at the map's head: the owner of the cell
/// at `u`, answered once it adopted the `Place` that gave it the cell at or below `u`, and refused retryably while it had not;
/// an owner change after `u` changes nothing. A member place several shards held at `u` names each as a custodian. GUESSED
/// fixture: shard 1 took the upper half of place 0x50 from home at version 10 and home recorded its `Adoption` at 14; shard 2
/// took the same cells from shard 1 at 20, adopted at 22.
#[test]
fn a_birth_resolves_each_deadline_holder_at_its_version_not_at_the_head() {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_fold_persisted::history::ShardPlacement;
    use crate::{DeadlineHolders, Unadopted, deadline_owner_in, deadline_owner_in_at, reaction_holders_in_at};
    let home = uuid::Uuid::from_u128(1);
    let cells = |start: u64, end: u64| PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) };
    let (low, high) = (0x50u64 << 56, 0x51u64 << 56);
    let moved = cells(low | 0x8000_0000, high);
    let placement = ShardPlacement::default()
        .fold_record(&ShardRecord::Place { places: vec![moved.clone()], shard: ShardId(1), epoch: 1, seat: None }, 10).unwrap()
        .fold_record(&ShardRecord::Adoption { place: 10, shard: ShardId(1) }, 14).unwrap()
        .fold_record(&ShardRecord::Place { places: vec![moved], shard: ShardId(2), epoch: 1, seat: None }, 20).unwrap()
        .fold_record(&ShardRecord::Adoption { place: 20, shard: ShardId(2) }, 22).unwrap();
    let cell = rtdb_value::cell::Cell::At(low | 0x8000_0000);

    assert_eq!(deadline_owner_in_at(&placement, &[], home, cell, Version(9), Unadopted::Refuse).unwrap().shard, ShardId::HOME, "before the Place, home's");
    let unadopted = deadline_owner_in_at(&placement, &[], home, cell, Version(12), Unadopted::Refuse).unwrap_err();
    assert_eq!(unadopted.code, crate::errors::DEADLINE_HOLDER_UNADOPTED, "at 12 shard 1 owned the cell but had not adopted it");
    let at_u = deadline_owner_in_at(&placement, &[], home, cell, Version(15), Unadopted::Refuse).unwrap();
    assert_eq!((at_u.shard, at_u.place), (ShardId(1), Some(Version(10))), "at 15 the holder is shard 1, though shard 2 holds it now");
    assert_eq!(deadline_owner_in(&placement, &[], home, cell, |_, _| false).unwrap().shard, ShardId(2), "the head's holder is shard 2");

    let split = rtdb_value::id::Place::At([0x50, 0, 0, 0]);
    let holders = reaction_holders_in_at(&placement, &[], home, split, Version(15), Unadopted::Refuse).unwrap();
    let DeadlineHolders::Custodians(custodians) = &holders else { panic!("a place split at u names its custodians: {holders:?}") };
    assert_eq!(custodians.iter().map(|owner| owner.shard).collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(1)]);
    let whole = rtdb_value::id::Place::At([0x60, 0, 0, 0]);
    assert_eq!(reaction_holders_in_at(&placement, &[], home, whole, Version(15), Unadopted::Refuse).unwrap().one().map(|owner| owner.shard), Some(ShardId::HOME));
    assert_eq!(reaction_holders_in_at(&placement, &[], home, split, Version(12), Unadopted::Refuse).unwrap_err().code, crate::errors::DEADLINE_HOLDER_UNADOPTED);
}

/// A root of `shard`'s own at `frontier` home lists, with no file: the adoption evidence a birth at `u` reads from roots at or
/// below `u`.
fn listed_root(shard: ShardId, frontier: u64) -> rtdb_fold_persisted::catalog::ShardRoot {
    use rtdb_fold_persisted::catalog::{root_name, shard_catalog_id};
    rtdb_fold_persisted::catalog::ShardRoot {
        shard, places: Vec::new(),
        root: rtdb_value::object::ObjectRef {
            name: root_name(shard_catalog_id(rtdb_value::coord::SpaceId([0; 32]), shard), rtdb_value::coord::Lsn(frontier)), digest: [7; 32],
        },
        frontier: Version(frontier), through: rtdb_value::coord::Lsn(frontier),
    }
}

/// SHARD-v2 R60 P1 §4, the owner's ruling on `DEADLINE_HOLDER_UNADOPTED` at D′: an owner holds a cell's deadline slots at `C`
/// only if it had adopted its `Place` by `C`; otherwise they are the giver's, the shard that held the cell just below that
/// `Place`, judged by the same rule at `C`. Adoption is judged at `C`, never at the map's head. GUESSED fixture as
/// [`a_birth_resolves_each_deadline_holder_at_its_version_not_at_the_head`]: shard 1 took the upper half of place 0x50 from home
/// at 10 (home recorded its `Adoption` at 14), shard 2 took it from shard 1 at 20 (recorded at 22).
#[test]
fn at_d_prime_an_unadopted_owner_s_cells_take_the_giver_s_slots_judged_at_c() {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_fold_persisted::history::ShardPlacement;
    use crate::{DeadlineHolders, Unadopted, deadline_owner_in_at, reaction_holders_in_at};
    let home = uuid::Uuid::from_u128(1);
    let cells = |start: u64, end: u64| PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) };
    let (low, high) = (0x50u64 << 56, 0x51u64 << 56);
    let moved = cells(low | 0x8000_0000, high);
    let placement = ShardPlacement::default()
        .fold_record(&ShardRecord::Place { places: vec![moved.clone()], shard: ShardId(1), epoch: 1, seat: None }, 10).unwrap()
        .fold_record(&ShardRecord::Adoption { place: 10, shard: ShardId(1) }, 14).unwrap()
        .fold_record(&ShardRecord::Place { places: vec![moved], shard: ShardId(2), epoch: 1, seat: None }, 20).unwrap()
        .fold_record(&ShardRecord::Adoption { place: 20, shard: ShardId(2) }, 22).unwrap();
    let cell = rtdb_value::cell::Cell::At(low | 0x8000_0000);

    let at_12 = deadline_owner_in_at(&placement, &[], home, cell, Version(12), Unadopted::Giver).unwrap();
    assert_eq!(at_12.shard, ShardId::HOME, "at C = 12 shard 1 had not adopted the Place at 10: home, its giver, held the slots");
    let at_21 = deadline_owner_in_at(&placement, &[], home, cell, Version(21), Unadopted::Giver).unwrap();
    assert_eq!((at_21.shard, at_21.place), (ShardId(1), Some(Version(10))),
        "at C = 21 shard 2 had not adopted the Place at 20 (recorded at 22): shard 1, its giver, adopted at 14, held them");
    assert_eq!(deadline_owner_in_at(&placement, &[], home, cell, Version(21), Unadopted::Refuse).unwrap_err().code,
        crate::errors::DEADLINE_HOLDER_UNADOPTED, "a fork at the same u refuses retryably instead");
    assert_eq!(deadline_owner_in_at(&placement, &[], home, cell, Version(23), Unadopted::Giver).unwrap().shard, ShardId(2),
        "adopted at 22: by C = 23 the owner holds them");
    // Adoption is judged at C, never at the head: the map's head records both adoptions, yet at C = 13 neither had landed.
    assert_eq!(deadline_owner_in_at(&placement, &[], home, cell, Version(13), Unadopted::Giver).unwrap().shard, ShardId::HOME);

    // A root of shard 2's own at or below C above its Place proves its adoption there; one above C proves nothing at C.
    let adopted_by_root = deadline_owner_in_at(&placement, &[listed_root(ShardId(2), 21)], home, cell, Version(21), Unadopted::Giver);
    assert_eq!(adopted_by_root.unwrap().shard, ShardId(2));
    let root_above_c = deadline_owner_in_at(&placement, &[listed_root(ShardId(2), 30)], home, cell, Version(21), Unadopted::Giver);
    assert_eq!(root_above_c.unwrap().shard, ShardId(1));

    let split = rtdb_value::id::Place::At([0x50, 0, 0, 0]);
    let holders = reaction_holders_in_at(&placement, &[], home, split, Version(12), Unadopted::Giver).unwrap();
    assert!(matches!(&holders, DeadlineHolders::One(owner) if owner.shard == ShardId::HOME),
        "both runs of the split place resolve to home at C = 12, named once: {holders:?}");
    let holders = reaction_holders_in_at(&placement, &[], home, split, Version(21), Unadopted::Giver).unwrap();
    let DeadlineHolders::Custodians(custodians) = &holders else { panic!("home and shard 1 held the cursor at 21: {holders:?}") };
    assert_eq!(custodians.iter().map(|owner| owner.shard).collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(1)]);
}

/// SHARD-v2 R60 P1 §4, the owner's ruling: a holder that cannot be determined at `C` (the trail no longer reaches the version it
/// is judged at) is refused retryably at D′, never guessed; a fork keeps the trail's own error. GUESSED fixture: a map read back
/// from its serialized form holds no trail, and answers cuts from its own version on.
#[test]
fn at_d_prime_an_undeterminable_holder_is_refused_retryably() {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_fold_persisted::history::ShardPlacement;
    use crate::{BirthDeadlines, Unadopted, deadline_owner_in_at};
    let home = uuid::Uuid::from_u128(1);
    let moved = PlaceRange::Cells { start: (0x50u64 << 56).to_be_bytes(), end: Some((0x51u64 << 56).to_be_bytes()) };
    let live = ShardPlacement::default()
        .fold_record(&ShardRecord::Place { places: vec![moved], shard: ShardId(1), epoch: 1, seat: None }, 10).unwrap();
    let restored: ShardPlacement = serde_json::from_slice(&serde_json::to_vec(&live).unwrap()).unwrap();
    let cell = rtdb_value::cell::Cell::At(0x50u64 << 56);
    let refused = deadline_owner_in_at(&restored, &[], home, cell, Version(9), Unadopted::Giver).unwrap_err();
    assert_eq!(refused.code, crate::errors::DEADLINE_HOLDER_UNADOPTED, "the trail does not reach 9");
    assert_eq!(BirthDeadlines::at(&restored, &[], home, Version(9), Unadopted::Giver).unwrap_err().code,
        crate::errors::DEADLINE_HOLDER_UNADOPTED);
    assert_eq!(BirthDeadlines::at(&restored, &[], home, Version(10), Unadopted::Giver).unwrap_err().code,
        crate::errors::DEADLINE_HOLDER_UNADOPTED, "unadopted at 10, its giver lies below the trail: undeterminable");
    assert_eq!(deadline_owner_in_at(&restored, &[], home, cell, Version(9), Unadopted::Refuse).unwrap_err().code,
        rtdb_fold_persisted::errors::PLACEMENT_TRIMMED, "a fork keeps the trail's own error");
}

/// SHARD-v2 R60 P1 §4, seam D: a birth's deadline holders tile the cell space at `u`, each cell's slots taken from the one database
/// that held them: an adopted owner's own, else (D′) its giver's; a place several holders held names each as a custodian of the
/// cursor; with no shard holding a cell at `u` there is nothing to compose, and an owner change after `u` changes nothing. GUESSED
/// fixture: shard 1 (its own database `A`) took `[0x50.., 0x51..)` at 10, adopted at 14; shard 2 (database `B`) took the upper
/// half of place 0x60 at 20, not adopted.
#[test]
fn a_birth_s_deadline_holders_tile_the_cells_at_u_each_from_the_database_that_held_them() {
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;
    use rtdb_fold_persisted::history::ShardPlacement;
    use rtdb_value::{cell::Cell, id::Place};
    use crate::{BirthDeadlines, Unadopted};
    let (home, a, b) = (uuid::Uuid::from_u128(1), uuid::Uuid::from_u128(0xa), uuid::Uuid::from_u128(0xb));
    let cells = |start: u64, end: u64| PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) };
    let placement = ShardPlacement::default()
        .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: a, capacity: 16 }, 1).unwrap()
        .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: a }, 2).unwrap()
        .fold_record(&ShardRecord::Place { places: vec![cells(0x50 << 56, 0x51 << 56)], shard: ShardId(1), epoch: 1, seat: None }, 10).unwrap()
        .fold_record(&ShardRecord::Adoption { place: 10, shard: ShardId(1) }, 14).unwrap()
        .fold_record(&ShardRecord::Prepare { shard: ShardId(2), database: b, capacity: 16 }, 15).unwrap()
        .fold_record(&ShardRecord::Stream { shard: ShardId(2), database: b }, 16).unwrap()
        .fold_record(&ShardRecord::Place { places: vec![cells((0x60 << 56) | 0x8000_0000, 0x61 << 56)], shard: ShardId(2), epoch: 1, seat: None }, 20)
        .unwrap();

    assert!(BirthDeadlines::at(&ShardPlacement::default(), &[], home, Version(30), Unadopted::Refuse).unwrap().is_none(), "N = 1: nothing to compose");
    assert!(BirthDeadlines::at(&placement, &[], home, Version(5), Unadopted::Refuse).unwrap().is_none(), "no shard held a cell at 5");
    assert_eq!(BirthDeadlines::at(&placement, &[], home, Version(21), Unadopted::Refuse).unwrap_err().code,
        crate::errors::DEADLINE_HOLDER_UNADOPTED, "a fork refuses an owner that had not adopted at u");

    let at_c = BirthDeadlines::at(&placement, &[], home, Version(21), Unadopted::Giver).unwrap().expect("placed at 21");
    let listed: Vec<(ShardId, uuid::Uuid, bool)> = at_c.listings.iter().map(|listing| (listing.shard, listing.database, listing.home)).collect();
    assert_eq!(listed, vec![(ShardId::HOME, home, true), (ShardId(1), a, false)], "shard 2's unadopted cells are home's, its giver's");
    let in_place = |place: u8, coordinate: u32| Cell::in_place(Place::At([place, 0, 0, 0]), coordinate);
    assert!(at_c.listings[1].share.holds(in_place(0x50, 7)), "shard 1's adopted cells are its own");
    assert!(at_c.listings[0].share.holds(in_place(0x60, 0x8000_0001)), "shard 2's unadopted cells go to the giver");
    assert!(!at_c.listings[0].share.holds(in_place(0x50, 7)), "each cell lies in exactly one share");
    assert_eq!(at_c.reaction_holders(Place::At([0x50, 0, 0, 0])), [ShardId(1)].into());
    assert_eq!(at_c.reaction_holders(Place::Home), [ShardId::HOME].into());

    let adopted = placement.fold_record(&ShardRecord::Adoption { place: 20, shard: ShardId(2) }, 22).unwrap();
    let at_u = BirthDeadlines::at(&adopted, &[], home, Version(23), Unadopted::Refuse).unwrap().expect("placed at 23");
    assert_eq!(at_u.listings.iter().map(|listing| (listing.shard, listing.database)).collect::<Vec<_>>(),
        vec![(ShardId::HOME, home), (ShardId(1), a), (ShardId(2), b)]);
    assert_eq!(at_u.reaction_holders(Place::At([0x60, 0, 0, 0])), [ShardId::HOME, ShardId(2)].into(),
        "a place two holders held at u names both as custodians");
    let moved_on = adopted
        .fold_record(&ShardRecord::Place { places: vec![cells(0x50 << 56, 0x51 << 56)], shard: ShardId(2), epoch: 1, seat: None }, 40).unwrap();
    assert_eq!(BirthDeadlines::at(&moved_on, &[], home, Version(23), Unadopted::Refuse).unwrap(), Some(at_u),
        "an owner change after u changes nothing at u");
}

/// Shard 1's port, reading every owner's custody as a pool read of its index answers it (SHARD-v2 R73): home's database from
/// home's log, an owner's own database from the shard databases. The in-memory logs read no other database themselves.
struct CustodyReads {
    inner: Arc<dyn ShardPort>,
    home: Arc<MemoryHomeLog>,
    databases: Arc<MemoryShardDatabases>,
}

#[async_trait::async_trait]
impl crate::OwnerPort for CustodyReads {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> { self.inner.grant(ask).await }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> { self.inner.submit(batch).await }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        self.inner.forwarded(shard, after, globals_after).await
    }

    async fn stream_round(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch) -> Result<StreamRound> {
        self.inner.stream_round(shard, epoch, home_epoch).await
    }

    fn witnessed_lower(&self) -> Timestamp { self.inner.witnessed_lower() }

    fn carried_witness(&self) -> Option<Timestamp> { self.inner.carried_witness() }

    async fn reopen(&self, shard: ShardId, epoch: u64, home_epoch: WriterEpoch, after: Version, owed: Vec<Version>) -> Result<Reopened> {
        self.inner.reopen(shard, epoch, home_epoch, after, owed).await
    }

    async fn custody_firing(&self, custodian: Option<uuid::Uuid>, interest: uuid::Uuid, place: &[u8]) -> Result<Option<uuid::Uuid>> {
        Ok(match custodian {
            None => self.home.custody_firing_here(interest, place),
            Some(database) => self.databases.custody_firing(database, interest, place),
        })
    }
}

#[async_trait::async_trait]
impl ShardPort for CustodyReads {
    async fn ask_erase_turn(&self, ask: crate::AskEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.ask_erase_turn(ask).await }
    async fn await_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<crate::EraseTurnAnswer> { self.inner.await_erase_turn(ask).await }
    async fn withdraw_erase_turn(&self, ask: crate::AwaitEraseTurn) -> Result<()> { self.inner.withdraw_erase_turn(ask).await }

    async fn grant_erase_xact(&self, ask: crate::EraseXactAsk) -> Result<crate::EraseGrant> {
        self.inner.grant_erase_xact(ask).await
    }


    async fn completeness(&self, shard: ShardId, through: Version) -> Result<bool> { self.inner.completeness(shard, through).await }

    async fn mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> { self.inner.mark(through, principal).await }

    async fn grant_xact(&self, ask: XactAsk) -> Result<Granted> { self.inner.grant_xact(ask).await }

    async fn xact_ready(&self, v: Version) -> Result<()> { self.inner.xact_ready(v).await }

    async fn xact_end(&self, v: Version) -> Result<XactEnd> { self.inner.xact_end(v).await }

    async fn adopt_reaction_enrollments(&self, enrollments: Vec<ReactionEnrollment>) -> Result<()> {
        self.inner.adopt_reaction_enrollments(enrollments).await
    }
}

fn custody_reads(database: &Database, base: Arc<dyn ShardPort>, shard: ShardId) -> Arc<dyn ShardPort> {
    if shard != ShardId(1) { return base; }
    Arc::new(CustodyReads { inner: base, home: Arc::clone(&database.log), databases: Arc::clone(&database.databases) })
}

/// Two owners in two databases, home and shard 1, both holding the enrollment of every `lasting` row; home's custody slot of
/// the cursor at the place `home` owns holds a pending firing of the row home wrote. Answers the database, the writers, the
/// firing's event and the position the row's write observed. GUESSED: the `placed` fixture's place `home` lies at home, and
/// shard 1's custody root takes the enrollment through its own port.
async fn fired_at_home() -> (Database, Vec<ShardWriter>, uuid::Uuid, Version) {
    let (database, mut writers) = placed(2, custody_reads, Arc::new(NoClaims)).await;
    let define = typed(&writers[0], 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut writers[0], define).await));
    database.log.adopt_reaction_enrollments(vec![enrollment(0)]).await.unwrap();
    database.own_port(ShardId(1)).await.adopt_reaction_enrollments(vec![enrollment(0)]).await.unwrap();
    let put = typed(&writers[0], 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut writers[0], put).await));
    let observed = Version(writers[0].head().cut().basis.position());
    let Some(Slot::Armed(wake)) = database.log.reaction_slots()[custody().row()].get(REACTION_PURPOSE) else {
        panic!("home's custody slot holds the matched wake");
    };
    assert!(database.log.fire_reaction(custody().row(), wake.event_id, Timestamp(200)), "the pool fires home's wake");
    assert_eq!(database.log.custody_firing_here(interest(), b"home"), Some(wake.event_id));
    writers[1].catch_up().await.unwrap();
    (database, writers, wake.event_id, observed)
}

fn advance(writer: &ShardWriter, retry: u8, event: uuid::Uuid, through: Version) -> ShardRequest {
    typed(writer, retry, Vec::new(), vec![adapter::Mutation::Reaction(ReactionMutation::Advance {
        interest: interest(), place: b"home".to_vec(), event, through,
    })])
}

/// SHARD-v2 R73: a cursor advance coordinated by shard 1 whose pending firing lies at home's custody slot is guarded there,
/// not at the coordinator's own slot: the `Xact` commits, and home's copy consumes the firing it holds, the cursor covering
/// every change it observed.
#[tokio::test]
async fn a_cursor_advance_whose_firing_a_participant_holds_commits_and_the_participant_consumes_it() {
    let (database, mut writers, event, observed) = fired_at_home().await;
    let request = advance(&writers[1], 3, event, observed);
    let reply = writers[1].run(std::slice::from_ref(&request)).await.remove(0);
    assert!(reply.is_ok(), "the firing a held participant holds guards the advance: {reply:?}");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(!database.log.reaction_slots().contains_key(custody().row()), "home's copy consumed the firing it held");
    assert_eq!(database.log.custody_firing_here(interest(), b"home"), None);
}

/// SHARD-v2 R73: an advance naming a firing no custody owner holds is stale wherever it is coordinated: the coordinator's own
/// guard refuses its append, the `Xact` is a `Refuse`, and no owner's custody slot changes.
#[tokio::test]
async fn a_cursor_advance_whose_firing_no_owner_holds_is_refused_stale_and_nothing_commits() {
    let (database, mut writers, _, observed) = fired_at_home().await;
    let home_slots = database.log.reaction_slots();
    let request = advance(&writers[1], 4, uuid::Uuid::from_u128(0xdead), observed);
    let reply = writers[1].run(std::slice::from_ref(&request)).await.remove(0);
    assert!(reply.is_err(), "no custody slot holds the firing: {reply:?}");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert_eq!(database.log.reaction_slots(), home_slots, "home's pending firing is as it was");
}

/// Home's `Restored` record of a restore to `position` capped at `cap`, with an empty census for home and shards 1 and 2.
async fn restored_at(database: &Database, cap: Timestamp, position: Version) -> rtdb_history::Entry {
    let census = database.persist_empty_census(cap, &[ShardId::HOME, ShardId(1), ShardId(2)]).await;
    rtdb_history::Entry::new(vec![
        rtdb_value::schema::Framed::encode(&rtdb_history::lineage::Restored {
            cap: cap.0, position, at: rtdb_value::coord::Lsn(0), root: [0; 32], kept: None, scope_change: None, previous_marker: None,
        }).unwrap().into_untyped(),
        rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot { entries: census }).unwrap().into_untyped(),
    ]).unwrap()
}

/// A database of shards whose shard 1 owns a quarter from before the enrollment, and whose home custody root enrolled every
/// `lasting` row through an ordinary Submit, so a checkpoint records every edit of it and no `Place` lies above them.
/// GUESSED: the `home` member place of `lasting` lies outside shard 1's quarter, so home decides its rows alone, and a writer
/// with no peers runs a reaction edit at home alone.
async fn placed_and_enrolled() -> (Database, ShardWriter, ShardWriter) {
    let database = Database::new();
    database.home.place(vec![quarter(0x40)], ShardId(1), 1).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let one = database.writer(ShardId(1), 1).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));
    let enroll = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Reaction(ReactionMutation::Enroll(enrollment(0).interest))]);
    assert!(applied(&judged(&mut home, enroll).await));
    (database, home, one)
}

/// SHARD-v2 R73 at N > 1, R60 §4: a restore in place of a database of shards adopts each owner's exact reaction checkpoint at the
/// cut. Home's custody gets back the enrollment and the wake a later withdrawal ended; shard 1, which holds no custody of its own,
/// has nothing to adopt.
#[tokio::test]
async fn a_restore_of_shards_adopts_each_owner_s_exact_reaction_checkpoint_at_the_cut() {
    let (database, mut home, mut one) = placed_and_enrolled().await;
    let put = typed(&home, 3, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut home, put).await));
    let cut = Version(home.head().cut().basis.position());
    let cap = home.head().cut().system_time;
    let enrolled_at_cut = database.log.reaction_enrollments().await.unwrap();
    let slots_at_cut = database.log.reaction_slots();
    assert!(slots_at_cut.contains_key(custody().row()), "the wake is armed at the cut");

    let withdraw = typed(&home, 4, Vec::new(), vec![adapter::Mutation::Reaction(ReactionMutation::Withdraw(interest()))]);
    assert!(applied(&judged(&mut home, withdraw).await));
    assert!(database.log.reaction_slots().is_empty() && database.log.reaction_enrollments().await.unwrap().is_empty());
    assert_eq!(one.reaction_restore_basis(cut).await.unwrap(), None, "shard 1 holds no reaction custody of its own");

    super::topology::restore_with_fixture(&database, std::slice::from_mut(&mut one), restored_at(&database, cap, cut).await).await.unwrap();

    assert_eq!(database.log.reaction_enrollments().await.unwrap(), enrolled_at_cut, "the enrollment and its stock are the checkpoint's");
    let slots = database.log.reaction_slots();
    assert_eq!(slots.keys().collect::<Vec<_>>(), slots_at_cut.keys().collect::<Vec<_>>(), "no custody slot from above the cut is kept");
    assert!(matches!(slots[custody().row()].get(REACTION_PURPOSE), Some(Slot::Armed(_))), "the wake is reinstated");
}

/// SHARD-v2 R73 at N > 1, R60 §4: a restore whose custody at the cut is not exactly recorded is refused before its record is
/// begun, keeping the custody as it was: an enrollment adopted with no checkpoint, an owner of its own database not running
/// here, and a `Place` above the checkpoint the restore would adopt.
#[tokio::test]
async fn a_restore_of_shards_refuses_reaction_custody_it_cannot_adopt_exactly() {
    // An enrollment a handoff joined, in no checkpoint at the cut.
    let (database, mut home) = enrolled().await;
    let cut = Version(home.head().cut().basis.position());
    let cap = home.head().cut().system_time;
    let put = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", None)]);
    assert!(applied(&judged(&mut home, put).await));
    let before = database.log.reaction_slots();
    let refused = super::topology::restore_with_fixture(&database, &mut [], restored_at(&database, cap, cut).await).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::REACTION_RESTORE_INEXACT);
    assert_eq!(database.log.reaction_slots(), before, "nothing of the refused restore was adopted");

    // An owner whose custody lies in its own database, with no writer here; then a `Place` above home's checkpoint.
    let (database, home, one) = placed_and_enrolled().await;
    let cut = Version(home.head().cut().basis.position());
    let cap = home.head().cut().system_time;
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let mut writers = vec![one];
    let refused = super::topology::restore_with_fixture(&database, &mut writers, restored_at(&database, cap, cut).await).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::REACTION_RESTORE_INEXACT, "shard 2's own custody root cannot be read here");
    writers.push(database.writer(ShardId(2), 1).await);
    let home_enrolled = database.log.reaction_enrollments().await.unwrap();
    // SHARD-v2 R73, R60 §4: a `Place` above home's checkpoint is no longer refused; the restore carries the custody it moved again.
    super::topology::restore_with_fixture(&database, &mut writers, restored_at(&database, cap, cut).await).await
        .expect("a restore at a cut a handoff touched rebuilds the custody the handoff moved");
    assert_eq!(database.log.reaction_enrollments().await.unwrap(), home_enrolled, "home's custody is its checkpoint's");
    // GUESSED: shard 2 runs its own custody root, so the handoff's receiver now holds home's enrollments with their stock.
    assert!(writers[1].reaction_restore_basis(cut).await.unwrap().is_some(), "the receiver holds the custody the handoff carried");
    drop(home);
}

/// SHARD-v2 R73 over §5.1 K6 and R52: rows an erase ends at an owner without a row effect naming them (a scoped erase's closure
/// the owner folded, an inherited family mask) wake the interest whose selection holds one in the owner's custody, published
/// before the owner decides above them; published again (a replay, a successor's catch-up) they arm no second wake. GUESSED:
/// the erased row's key `row_key("home", "r9")` lies at the member place `home` of `lasting`.
#[tokio::test]
async fn rows_an_erase_ends_without_a_row_effect_wake_the_owner_s_custody_before_it_decides_above_them() {
    let (database, mut home) = enrolled().await;
    let erased = || vec![rtdb_fold_persisted::head::ErasedRow {
        table: lasting().table_ref(), key: rtdb_value::place::row_key(b"home", b"r9"),
    }];
    home.note_erased(Version(5), erased());
    home.publish_folded_expiries().await.unwrap();
    let slots = database.log.reaction_slots();
    assert_eq!(slots.keys().cloned().collect::<Vec<_>>(), vec![custody().row().clone()], "the erase wakes the cursor's custody slot");
    assert!(matches!(slots[custody().row()].get(REACTION_PURPOSE), Some(Slot::Armed(_))), "the erase's wake is armed");

    home.note_erased(Version(5), erased());
    home.publish_folded_expiries().await.unwrap();
    assert_eq!(database.log.reaction_slots(), slots, "the erase observed again arms no second wake");
    home.note_erased(Version(6), Vec::new());
    home.publish_folded_expiries().await.unwrap();
    assert_eq!(database.log.reaction_slots(), slots, "an erase that ended no row here observes nothing");
}

#[tokio::test]
async fn first_place_refuses_multiple_keyed_lanes_without_changing_custody() {
    use rtdb_typed::changes::{KeySelector, lanes::LaneCount};
    use rtdb_value::error::{Kind, UnsupportedKind};

    let database = Database::new();
    let enrollment = ReactionEnrollment::new(
        PRINCIPAL,
        ReactionInterest::new_keyed(interest(), lasting(), None, KeySelector::RowId, LaneCount::try_from(2).unwrap()).unwrap(),
        Version(1),
    );
    database.log.adopt_reaction_enrollments(vec![enrollment.clone()]).await.unwrap();
    let before = database.home.placement();
    let error = database.home.place(vec![
        rtdb_format::log_record::shard::PlaceRange::of_cells(1 << 62, 1 << 63),
    ], ShardId(1), 1).await.unwrap_err();
    assert!(error.is(&Kind::Unsupported(UnsupportedKind::Unsupported)));
    assert_eq!(database.home.placement().version(), before.version());
    assert_eq!(database.home.placement().ranges_of(ShardId(1)), before.ranges_of(ShardId(1)));
    assert_eq!(database.log.reaction_enrollments().await.unwrap(), [enrollment]);
}
