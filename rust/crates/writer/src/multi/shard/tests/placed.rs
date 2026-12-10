//! A typed table placed across shards by its keys' place (SHARD-v2): a single-owner submission is decided on the shard that
//! owns the place its rows lie at, a stale route answers `Moved`, and one that reaches the places of several owners is
//! refused until typed cross-shard transactions land. A table with no `place_by` stays home's, which every other typed
//! test of this crate exercises.
//!
//! The expected places are those the one placer gives the table's placement ([`place_in`]), so no test names a place by
//! hand: each picks a logical place name that hashes into the quarter it wants.

use rtdb_keys::lineage::LineageKeys;
use rtdb_tx::typed::{placer::place_in, spread::reach};
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName, Value}};
use rtdb_value::{error::{ConflictKind, Kind, UnsupportedKind}, id::PlacementClass};

use super::{expiring::{applied, judged, typed}, *};
use crate::multi::shard::{errors::SHARD_CROSS_SHARD, port::is_moved};

fn placed() -> TableName { TableName::new("app", "placed").unwrap() }

fn definition() -> TableDef {
    TableDef {
        table: placed(),
        columns: vec![ColumnDef { name: "owner".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: true,
        place_by: Some(PlaceBy::place()),
    }
}

fn class() -> PlacementClass { PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.to_owned() } }

/// A put of the row `id` at the logical place `place`.
fn put(place: &[u8], id: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: placed(),
        row: adapter::PutRow {
            id: id.to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [("owner".to_owned(), adapter::Term::Value(Value::Utf8("ada".to_owned())))].into(),
        },
    }
}

/// A logical place name the placer puts in the quarter that starts at `first`.
fn name_in(keys: &LineageKeys, first: u8) -> Vec<u8> {
    (0u32..).map(|number| format!("place-{number}").into_bytes())
        .find(|name| matches!(place_in(keys, &class(), name), Place::At(prefix) if prefix[0] >= first && prefix[0] - first < 0x40))
        .expect("a quarter of the places holds a name")
}

/// `request` anchored at the place of its single owner, as the database's admission anchors a typed submission.
fn anchored(writer: &ShardWriter, mut request: ShardRequest) -> ShardRequest {
    let ShardRequest::Plain(transact) = &mut request else { panic!("a plain request") };
    let (_, submit) = transact.adapter_submit().expect("a typed submission");
    let anchor = reach(writer.head().snapshot(), submit).anchor(writer.head().meta.shard_placement()).expect("one owner");
    transact.anchor = anchor;
    request
}

/// Home and shard 2, which owns the quarter from `0x80`, each reading the other (a shard other than home reads the definition
/// registry, which is home's, through its peers), with the placed table defined.
async fn defined() -> (Database, ShardWriter, ShardWriter) {
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let registry = Arc::new(super::executor::Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    registry.join(&mut home);
    home.catch_up().await.unwrap();
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(definition())]);
    assert!(applied(&judged(&mut home, define).await), "home decides the definition, which declares the placement");
    let mut two = database.writer(ShardId(2), 1).await;
    registry.join(&mut two);
    two.catch_up().await.unwrap();
    (database, home, two)
}

#[tokio::test]
async fn a_single_owner_typed_submission_is_decided_on_its_owner_and_its_receipt_lies_at_the_place() {
    let (_database, _home, mut two) = defined().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1")]));
    let ShardRequest::Plain(transact) = &request else { panic!("a plain request") };
    assert_eq!(transact.anchor, place_in(&keys, &class(), &far), "the anchor is the place of its row");
    assert_eq!(two.head().meta.shard_placement().owner(transact.anchor).shard, ShardId(2));
    assert!(applied(&judged(&mut two, request).await), "shard 2 decides the write of its own place");
}

#[tokio::test]
async fn a_stale_route_of_a_placed_typed_submission_answers_moved() {
    let (_database, mut home, two) = defined().await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1")]));
    // Routed by its anchor to home, which does not own the place, the request is answered Moved to the owner.
    let error = home.run(std::slice::from_ref(&request)).await.remove(0).unwrap_err();
    assert!(is_moved(&error), "{error:?}");
    assert!(error.is(&Kind::Conflict(ConflictKind::ShardMoved)));
}

#[tokio::test]
async fn a_typed_submission_over_an_unplaced_table_anchors_at_home_and_stays_home_s_work() {
    let (_database, mut home, _two) = defined().await;
    let unplaced = TableDef { table: TableName::new("app", "plain").unwrap(), place_by: None, ..definition() };
    let define = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Define(unplaced)]);
    assert!(applied(&judged(&mut home, define).await));
    let ShardRequest::Plain(transact) = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Delete {
        table: TableName::new("app", "plain").unwrap(), place: b"home".to_vec(), id: b"r1".to_vec(),
    }]) else { panic!("a plain request") };
    let reached = reach(home.head().snapshot(), transact.adapter_submit().unwrap().1);
    assert!(reached.is_home(), "the submission names only a table that no place_by places");
    assert_eq!(reached.single_owner(home.head().meta.shard_placement()), Some(ShardId::HOME));
    assert!(transact.anchor.is_home());
}

#[tokio::test]
async fn a_typed_submission_that_spans_owners_is_refused_until_typed_cross_shard_transactions_land() {
    let (_database, mut home, _two) = defined().await;
    let keys = home.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0x00));
    let request = typed(&home, 2, Vec::new(), vec![put(&far, b"r1"), put(&near, b"r2")]);
    let ShardRequest::Plain(transact) = &request else { panic!("a plain request") };
    assert_eq!(
        reach(home.head().snapshot(), transact.adapter_submit().unwrap().1).anchor(home.head().meta.shard_placement()), None,
        "no single owner anchors it",
    );
    let error = home.run(std::slice::from_ref(&request)).await.remove(0).unwrap_err();
    assert_eq!(error.code, SHARD_CROSS_SHARD);
    assert!(error.is(&Kind::Unsupported(UnsupportedKind::Unsupported)), "{error:?}");
}

#[tokio::test]
async fn an_erase_by_unit_over_a_database_that_places_a_table_across_owners_is_refused_until_the_owners_run_it() {
    let (_database, mut home, _two) = defined().await;
    let erase = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [b"u1".to_vec()].into(), permit: [1; 32], hold: None,
    })]);
    let ShardRequest::Plain(transact) = &erase else { panic!("a plain request") };
    let reached = reach(home.head().snapshot(), transact.adapter_submit().unwrap().1);
    assert!(reached.is_open(), "an erase reaches every table's versions of its units");
    assert_eq!(reached.single_owner(home.head().meta.shard_placement()), None);
    let error = home.run(std::slice::from_ref(&erase)).await.remove(0).unwrap_err();
    assert_eq!(error.code, SHARD_CROSS_SHARD);
}

#[tokio::test]
async fn a_typed_submission_reaches_no_place_where_no_table_is_placed() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let unplaced = TableDef { place_by: None, ..definition() };
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(unplaced.clone())]);
    assert!(applied(&judged(&mut home, define).await));
    let ShardRequest::Plain(transact) = typed(&home, 2, Vec::new(), vec![put(b"home", b"r1")]) else { panic!("a plain request") };
    assert!(reach(home.head().snapshot(), transact.adapter_submit().unwrap().1).is_home(), "N = 1 and unplaced tables are as before");
}

#[tokio::test]
async fn a_handoff_of_a_place_moves_the_deadline_slot_kept_count_and_epoch_of_a_placed_row_with_it() {
    use rtdb_fold_persisted::row_deadlines::RowAddress;
    use rtdb_tx::typed::placer::{Locator, declared_place};
    use rtdb_value::id::TableRef;

    let (_database, home, _two) = defined().await;
    let keys = home.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0x00));
    let moved = MovedPlaces::new(&[quarter(0x80)], Locator::new(home.head(), declared_place));
    let address = |table: TableRef, place: &[u8]| RowAddress { table, row_key: rtdb_value::place::row_key(place, b"r1") };
    let plain = TableRef::new("app", "plain");
    assert!(moved.holds(&address(placed().table_ref(), &far)), "the deadline slot of a row at a moved place moves with it");
    assert!(!moved.holds(&address(placed().table_ref(), &near)), "a row at a place that stays keeps its slot");
    assert!(!moved.holds(&address(plain.clone(), &far)), "a table no place_by places lies at Home whatever its rows' names hash to");
    assert!(moved.holds_carry(&placed().table_ref(), &far), "a kept count and an epoch set follow the place of their table");
    assert!(!moved.holds_carry(&placed().table_ref(), &near));
    assert!(!moved.holds_carry(&plain, &far));
}
