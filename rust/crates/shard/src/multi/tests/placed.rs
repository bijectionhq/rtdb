//! A typed table placed across shards by its keys' place (SHARD-v2): a single-owner submission is decided on the shard that
//! owns the place its rows lie at, a stale route answers `Moved`, and one that reaches the places of several owners is a
//! cross-shard transaction (§4) its anchor's owner coordinates: it commits on every owner or refuses on every owner. A
//! definition, a drop and an erase by unit are global records (V6') decided at home. A table with no `place_by` stays
//! home's, which every other typed test of this crate exercises.
//!
//! The expected places are those the one placer gives the table's placement ([`place_in`]), so no test names a place by
//! hand: each picks a logical place name that hashes into the quarter it wants.

use crate::HeadPlacement as _;
use rtdb_keys::lineage::LineageKeys;
use rtdb_tx::typed::{placer::place_in, spread::reach};
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName, Value}};
use rtdb_value::{error::{ConflictKind, ForbiddenKind, Kind}, id::PlacementClass, unit_digest::UnitAnchorKey};

use super::{expiring::{applied, judged, typed}, *};
use rtdb_shard_proof::record::XactOutcome;

use super::executor::{cross_frames, first_xact, streams_of};
use crate::is_moved;

pub(super) fn placed() -> TableName { TableName::new("app", "placed").unwrap() }

pub(super) fn definition() -> TableDef {
    TableDef {
        table: placed(),
        columns: vec![ColumnDef { name: "owner".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: true,
        place_by: Some(PlaceBy::place()),
    }
}

pub(super) fn class() -> PlacementClass { PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.to_owned() } }

/// A put of the row `id` at the logical place `place`.
pub(super) fn put(place: &[u8], id: &[u8]) -> adapter::Mutation { put_with(place, id, &[], None) }

/// A put of the row `id` at `place`, carrying `units` and expiring at `expires`.
pub(super) fn put_with(place: &[u8], id: &[u8], units: &[&[u8]], expires: Option<adapter::Instant>) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: placed(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(), place: place.to_vec(), units: units.iter().map(|unit| unit.to_vec()).collect(), valid_from: None, valid_to: None,
            expires,
            columns: [("owner".to_owned(), adapter::Term::Value(Value::Utf8("ada".to_owned())))].into(),
        },
    }
}

/// Whether `writer`, the owner of the logical place `place`, holds a put of the row `id` there.
pub(super) async fn written_at(writer: &ShardWriter, place: &[u8], id: &[u8]) -> bool {
    let memory = MemoryBudget::new(1 << 20);
    let key = rtdb_value::place::row_key(place, id);
    let events = writer.read_point(&placed().table_ref(), &EntityId::Binary(key), Some(&EntityId::Binary(place.to_vec())), &memory).await.unwrap();
    events.iter().any(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_)))
}

/// The two logical place names a spanning submission names: `far` lies in shard 2's quarter from `0x80`, and `near` in the
/// places home keeps above it. The least place of the two is `far`'s, so shard 2 coordinates and home participates.
fn across(keys: &LineageKeys) -> (Vec<u8>, Vec<u8>) { (name_in(keys, 0x80), name_in(keys, 0xC0)) }

/// A logical place name the placer puts in the quarter that starts at `first`.
pub(super) fn name_in(keys: &LineageKeys, first: u8) -> Vec<u8> {
    (0u32..).map(|number| format!("place-{number}").into_bytes())
        .find(|name| matches!(place_in(keys, &class(), name), Place::At(prefix) if prefix[0] >= first && prefix[0] - first < 0x40))
        .expect("a quarter of the places holds a name")
}

/// `request` anchored at the place of its single owner, as the database's admission anchors a typed submission.
pub(super) fn anchored(writer: &ShardWriter, mut request: ShardRequest) -> ShardRequest {
    let ShardRequest::Plain(transact) = &mut request else { panic!("a plain request") };
    let (_, submit) = transact.adapter_submit().expect("a typed submission");
    let anchor = reach(writer.head().snapshot(), submit).anchor(writer.head().meta.shard_placement()).expect("one owner");
    transact.anchor = anchor;
    request
}

/// Home and shard 2, which owns the quarter from `0x80`, each reading the other (a shard other than home reads the definition
/// registry, which is home's, through its peers), with the placed table defined.
pub(super) async fn defined() -> (Database, ShardWriter, ShardWriter) {
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let (home, two) = defined_over(&database, None).await;
    (database, home, two)
}

/// [`defined`] over a `database` whose shard 2 is already placed: its writer runs on `port` where one is given (an owner whose stream
/// lives in a database of its own, as a seat's does), else on the in-process port.
pub(super) async fn defined_over(database: &Database, port: Option<Arc<dyn ShardPort>>) -> (ShardWriter, ShardWriter) {
    let registry = Arc::new(super::executor::Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    registry.join(&mut home);
    home.catch_up().await.unwrap();
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(definition())]);
    assert!(applied(&judged(&mut home, define).await), "home decides the definition, which declares the placement");
    let mut two = match port {
        Some(port) => database.writer_on(ShardId(2), 1, port).await,
        None => database.writer(ShardId(2), 1).await,
    };
    registry.join(&mut two);
    two.catch_up().await.unwrap();
    (home, two)
}

#[tokio::test]
async fn a_single_owner_typed_submission_is_decided_on_its_owner_and_its_receipt_lies_at_the_place() {
    let (_database, _home, mut two) = defined().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1")]));
    let ShardRequest::Plain(transact) = &request else { panic!("a plain request") };
    assert_eq!(transact.anchor, place_in(&keys, &class(), &far), "the anchor is the place of its row");
    assert_eq!(two.head().meta.shard_placement().owner(transact.anchor.anchor_cell()).shard, ShardId(2));
    assert!(applied(&judged(&mut two, request).await), "shard 2 decides the write of its own place");
}

/// SHARD-v2 R61 (unrun; the fixture's admission of the family is a guess): a placed typed write appends, with its commit, the
/// payload-free address of its row (its table, its cell, the shard that owned it at the cut; no key, no label), which the scan reads back as an event
/// that routes to the owner and holds no cell value.
#[tokio::test]
async fn a_placed_typed_write_appends_the_payload_free_address_of_its_row_with_the_owner_at_its_cut() {
    use rtdb_fold_persisted::sections::RowAddresses;
    let (database, _home, mut two) = defined().await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1")]));
    assert!(applied(&judged(&mut two, request).await));
    let addresses: Vec<RowAddresses> = database.own_frames(ShardId(2)).into_iter()
        .filter_map(|(_, frame)| frame.sections.decode_section::<RowAddresses>().ok().flatten()).collect();
    assert_eq!(addresses.len(), 1, "the commit carries one address section");
    let [row] = addresses[0].rows() else { panic!("one row event") };
    assert_eq!(row.owner, 2, "the owner at the commit's cut");
    assert_eq!(two.head().meta.shard_placement().owner(row.cell).shard, ShardId(2), "its cell routes to the owner");
    assert!(!row.governed);
    let found = crate::address_events(&addresses);
    assert!(found.unpositioned.is_empty(), "a placed write signs its addresses with the original writer receipts");
    let events = found.events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].address.cell, row.cell);
}

// Unrun fixture assumes the scoped erase copies the exact version marks to the writing owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placed_exact_erase_copies_both_keyed_receipts_at_the_erase_version() {
    use rtdb_format::event::{ChangeEventOrder, change_event_key};
    use rtdb_typed::changes::KeySelector;
    use rtdb_value::cell::{KeyHashRange, PLACE_CELLS};

    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let table = placed().table_ref();
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let unit = unit_anchored_at(&two, ShardId::HOME);
    let write = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&unit], None)]));
    let put = two.run(&[write]).await.remove(0).unwrap();
    home.catch_up().await.unwrap();

    let erase = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit].into(), permit: [1; 32], hold: None,
    })]);
    let erased = home.run(&[erase]).await.remove(0).unwrap();
    assert!(applied(erased.adapter.as_ref().unwrap()));
    two.catch_up().await.unwrap();

    let start = put.basis.version();
    let at = erased.basis.version();
    let keys = two.head().snapshot().lineage_keys();
    let index = two.head().meta.index();
    let digest = keys.change_place(&table, &far);
    let starting = std::ops::Bound::Excluded((start, [u8::MAX; 32]));
    let range = KeyHashRange::new(0, PLACE_CELLS).unwrap();
    let routes: Vec<_> = index.keyed_row_addresses(&table, digest, range, &KeySelector::RowId, starting, at).collect();
    assert_eq!(routes.len(), 2);
    let iid = routes[0].1.iid;
    let expected = [ChangeEventOrder::Ledger, ChangeEventOrder::ExactImage]
        .map(|order| (at, change_event_key(&table, order, &[&iid.0])));
    assert_eq!(routes.iter().map(|(version, route)| (*version, route.writer_receipt)).collect::<Vec<_>>(), expected);
    assert_eq!(routes[1].1.iid, iid);
    let record = index.row_addresses(at..=at).next().unwrap();
    assert!(record.positioned_rows().unwrap().filter(|(row, _)| row.table == table)
        .all(|(row, _)| row.owner == 2 && row.cell == rtdb_value::cell::Cell::At(iid.cell())));
    assert_eq!(record.positioned_writer_rows_from(None).unwrap().count(), 0);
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
    assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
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
    assert_eq!(reached.anchor(home.head().meta.shard_placement()), Some(Place::Home));
    assert!(transact.anchor.is_home());
}

/// SHARD-v2 §4: a typed submission over two owners is one transaction. Shard 2 owns its least place, so it coordinates, decides
/// through the typed judge reading home at `v - 1`, and appends one `Xact`; home copies its share. Both rows commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_typed_submission_across_two_owners_commits_atomically_on_both() {
    let (database, mut home, mut two) = defined().await;
    let (far, near) = across(two.head().snapshot().lineage_keys());
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1"), put(&near, b"r2")]));
    let ShardRequest::Plain(transact) = &request else { panic!("a plain request") };
    assert_eq!(two.head().meta.shard_placement().owner(transact.anchor.anchor_cell()).shard, ShardId(2), "the owner of its least place coordinates");

    let receipt = two.run(std::slice::from_ref(&request)).await.remove(0).expect("the transaction commits");
    assert!(applied(receipt.adapter.as_ref().expect("a typed submission answers its evidence")));
    let v = first_xact(&database);
    assert_eq!(receipt.basis.position(), v, "the receipt is the transaction's version");
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Commit);
    assert_eq!(streams_of(&database, v), (vec![2], vec![0], Vec::new()), "shard 2's stream holds the Xact, home copies its share");

    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(written_at(&two, &far, b"r1").await, "shard 2 folded the row of its own place");
    assert!(written_at(&home, &near, b"r2").await, "home folded the row of its own place");
}

/// One refusal of the decision, answered by the coordinator, is a `Refuse` every participant copies: no owner writes a row.
async fn refused_everywhere(database: &Database, home: &mut ShardWriter, two: &mut ShardWriter, far: &[u8], near: &[u8]) {
    let v = first_xact(database);
    assert_eq!(database.home.xact_end(Version(v)).await.unwrap(), XactEnd::Refuse);
    assert_eq!(streams_of(database, v), (vec![2], vec![0], Vec::new()), "the coordinator's Refuse, copied by home");
    assert!(cross_frames(database).iter().any(|(stream, _, record)| *stream == 2
        && matches!(record, ShardRecord::Xact { outcome: XactOutcome::Refuse, .. })));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(!written_at(two, far, b"r1").await && !written_at(home, near, b"r2").await, "no owner wrote its row");
}

/// A placed database registers the units every write lands and scopes its erases, from its first `Place` on, with no switch
/// (SHARD-v2 §5.1 K1, K3): every writer folded the fixture's `Place`.
pub(super) async fn register_units(home: &mut ShardWriter, two: &mut ShardWriter) {
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    for writer in [&*home, &*two] {
        let placement = writer.head().meta.shard_placement();
        assert!(placement.registers_units() && placement.scopes_erasure(), "a placed database is scoped");
    }
}

/// A unit whose anchor cell `owner` owns by `writer`'s placement map.
pub(super) fn unit_anchored_at(writer: &ShardWriter, owner: ShardId) -> Vec<u8> {
    let placement = writer.head().meta.shard_placement();
    (0u8..=u8::MAX).map(|prefix| {
        let mut unit = vec![0; 8];
        unit[0] = prefix;
        unit
    }).find(|unit| placement.owner(UnitAnchorKey::of(unit).unwrap().cell()).shard == owner)
        .expect("the fixture assigns a cell to every owner")
}

/// SHARD-v2 §5.1 K2, K3 (R56): once the database registers units, the first write of a unit into a place at its owner
/// attaches it. Where the unit's anchor lies at another shard, the write runs as an `Xact` with that shard, which registers
/// the place at the anchor, and the writing owner takes the marker; a second write of the unit there attaches nothing and
/// stays the owner's own write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k3_a_first_write_of_a_unit_into_a_place_attaches_it_at_its_anchor_in_one_xact() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let unit = unit_anchored_at(&two, ShardId::HOME);
    let digest = rtdb_value::unit_digest::UnitDigest::of(&unit).0;
    let before = cross_frames(&database).len();
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&unit], None)]));
    assert!(applied(&judged(&mut two, request).await), "the attach commits with the write");
    assert!(cross_frames(&database).len() > before, "the write and its attach are one Xact with the anchor's owner");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let place = place_in(&keys, &class(), &far);
    assert!(home.head().meta.shard_placement().unit_scopes().anchor(&UnitAnchorKey::of(&unit).unwrap()).is_some_and(|anchor| anchor.places.contains(&place)),
        "the anchor's owner registered the place");
    assert!(two.head().meta.shard_placement().unit_scopes().is_marked(&digest, place), "the writing owner holds the marker");
    assert!(!home.head().meta.shard_placement().unit_scopes().is_marked(&digest, place), "no other owner holds it");

    let after = cross_frames(&database).len();
    let again = anchored(&two, typed(&two, 3, Vec::new(), vec![put_with(&far, b"r2", &[&unit], None)]));
    assert!(applied(&judged(&mut two, again).await));
    assert_eq!(cross_frames(&database).len(), after, "a unit the owner marked at the place attaches nothing");
}

/// The held copies `writer` holds readable at its head, each with the digests of the units an erase selects it by: the one
/// selector ([`rtdb_fold_persisted::catalog::erasure_units_of`]) the scoped closure's mask (K6) and the K11 rewrite read.
async fn held_copies(writer: &ShardWriter) -> Vec<(Vec<u8>, Vec<[u8; 32]>)> {
    let memory = MemoryBudget::new(1 << 20);
    let held = rtdb_typed::model::legal_hold_definition().table.table_ref();
    let mut copies = Vec::new();
    for (key, events) in writer.visible_rows(&held, &memory).await.unwrap() {
        for event in events.iter().filter(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_))) {
            let units = rtdb_fold_persisted::catalog::erasure_units_of(&held, event, &memory).unwrap();
            copies.push((key.clone(), units.into_iter().map(|unit| unit.0).collect()));
        }
    }
    copies
}

/// The digest of the unit every copy under `hold` carries.
fn hold_digest(hold: &[u8]) -> [u8; 32] { rtdb_value::unit_digest::UnitDigest::of(&rtdb_typed::erase::hold_unit(hold)).0 }

/// A subject at each owner, erased under a source-place hold: `r1` at a place of shard 2 under `far_hold`, decided by shard 2,
/// and `r2` at a place of home under `near_hold`, decided by home. Answers each subject's place and unit digest, shard 2's first.
/// GUESSED: an erase by unit beside a `HoldAt::Source` hold is decided by the owner of its subject's place (as a scoped `Xact`
/// that owner coordinates in a placed database), so each copy lies at its own owner.
async fn held_at_both_owners(
    home: &mut ShardWriter, two: &mut ShardWriter, far_hold: &[u8], near_hold: &[u8],
) -> [(Place, [u8; 32]); 2] {
    register_units(home, two).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let (far_unit, near_unit) = (unit_anchored_at(two, ShardId(2)), unit_anchored_at(home, ShardId::HOME));
    let erase = |unit: &[u8], hold: &[u8]| adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.to_vec()].into(), permit: [1; 32], hold: Some(adapter::Hold { id: hold.to_vec(), at: adapter::HoldAt::Source }),
    });
    let seed = anchored(two, typed(two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&far_unit], None)]));
    assert!(applied(&judged(two, seed).await));
    let seed = anchored(home, typed(home, 3, Vec::new(), vec![put_with(&near, b"r2", &[&near_unit], None)]));
    assert!(applied(&judged(home, seed).await));
    let held = anchored(two, typed(two, 4, Vec::new(), vec![erase(&far_unit, far_hold)]));
    assert!(applied(&judged(two, held).await), "the subject erase commits: the copy it writes carries none of its units");
    home.catch_up().await.unwrap();
    let held = typed(home, 5, Vec::new(), vec![erase(&near_unit, near_hold)]);
    assert!(applied(&judged(home, held).await), "the subject erase commits: the copy it writes carries none of its units");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let digest = |unit: &[u8]| rtdb_value::unit_digest::UnitDigest::of(unit).0;
    [(place_in(&keys, &class(), &far), digest(&far_unit)), (place_in(&keys, &class(), &near), digest(&near_unit))]
}

/// Bijection legal-hold contract (er-held correction) over SHARD-v2 §5.1 K3, K6, K11, X12, R75: no subject erase masks, purges or
/// refuses a held copy, at any owner. Each owner keeps the copy its subject's erase wrote readable after that erase folded there;
/// the copy's erasure attachments, which the closure's mask and the K11 rewrite select by, are its hold's unit and never the
/// subject's, and no unit it carries is closed at its owner, so neither the mask nor the purge reaches it; and the copy registers
/// its hold's unit at its place (K3), never the subject's on its behalf.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subject_erase_leaves_its_held_copy_readable_and_unpurged_at_every_owner() {
    let (_database, mut home, mut two) = defined().await;
    let hold = b"legal-hold".to_vec();
    let [far, near] = held_at_both_owners(&mut home, &mut two, &hold, &hold).await;
    for (writer, (place, subject)) in [(&two, far), (&home, near)] {
        let placement = writer.head().meta.shard_placement();
        let copies = held_copies(writer).await;
        assert_eq!(copies.len(), 1, "shard {} keeps its copy readable after the subject erase", writer.shard().0);
        let (_, units) = &copies[0];
        assert!(units.contains(&hold_digest(&hold)), "the copy belongs to its hold");
        assert!(!units.contains(&subject), "the subject's unit selects no held copy: neither the mask nor K11 removes it");
        assert!(units.iter().all(|unit| !placement.is_unit_erased(unit)), "no unit the copy carries is closed at its owner");
        assert!(placement.unit_scopes().is_marked(&hold_digest(&hold), place), "the copy registers its hold's unit at its place");
    }
}

/// Bijection legal-hold contract over SHARD-v2 §5.1 K3, K6, R75 (spec/erasure.allium EraseByUnit: erasing the hold unit selects
/// and removes every copy under that hold): the erase of the hold's own unit reaches every owner holding one of its copies,
/// through the places each copy registered, and removes the copy there. GUESSED: home decides the erase of a unit whose places
/// lie at two owners as one scoped `Xact` (as `k1_k6_…` does).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn erasing_the_hold_s_own_unit_removes_its_copies_at_every_owner() {
    let (_database, mut home, mut two) = defined().await;
    let hold = b"legal-hold".to_vec();
    held_at_both_owners(&mut home, &mut two, &hold, &hold).await;
    assert_eq!((held_copies(&two).await.len(), held_copies(&home).await.len()), (1, 1), "control: both copies are readable");
    let erase = typed(&home, 6, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [rtdb_typed::erase::hold_unit(&hold)].into(), permit: [2; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, erase).await), "the hold's own erase commits");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    for writer in [&two, &home] {
        assert!(held_copies(writer).await.is_empty(), "shard {} no longer holds a copy under the erased hold", writer.shard().0);
    }
}

/// Bijection legal-hold contract over R75 (lift, close and redistribute select copies by their hold's unit): lifting one hold,
/// which RTDB expresses as the erase of that hold's unit, removes exactly its copies, at their owner, and leaves the copy of
/// another hold over a subject erased the same way readable at its own. GUESSED: as above.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lifting_a_hold_removes_its_copies_and_leaves_another_hold_s() {
    let (_database, mut home, mut two) = defined().await;
    let (lifted, standing) = (b"lifted-hold".to_vec(), b"standing-hold".to_vec());
    held_at_both_owners(&mut home, &mut two, &lifted, &standing).await;
    let lift = typed(&home, 6, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [rtdb_typed::erase::hold_unit(&lifted)].into(), permit: [2; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, lift).await), "the lift commits");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(held_copies(&two).await.is_empty(), "the lifted hold's copy leaves shard 2");
    let kept = held_copies(&home).await;
    assert_eq!(kept.len(), 1, "the standing hold's copy stays readable at home");
    assert!(kept[0].1.contains(&hold_digest(&standing)) && !kept[0].1.contains(&hold_digest(&lifted)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_generation_erase_registers_the_capture_at_the_source_row_owner() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let unit = rtdb_value::unit_digest::GenerationUnit { protection: [8; 32], generation: 1 }.to_unit();
    let put = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&unit], None)]));
    assert!(applied(&judged(&mut two, put).await));
    let hold = b"legal-hold".to_vec();
    let erase = adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.clone()].into(), permit: [1; 32], hold: Some(adapter::Hold { id: hold.clone(), at: adapter::HoldAt::Source }),
    });
    let request = anchored(&two, typed(&two, 3, Vec::new(), vec![erase]));
    assert!(applied(&judged(&mut two, request).await));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let place = place_in(&keys, &class(), &far);
    let held = rtdb_value::unit_digest::UnitDigest::of(&rtdb_typed::erase::hold_unit(&hold)).0;
    assert!(two.head().meta.shard_placement().unit_scopes().is_marked(&held, place));
    let copies = held_copies(&two).await;
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].1, vec![held]);
}

/// SHARD-v2 §5.1 K2 (R56): a write that would attach a unit whose anchor an erase froze is refused retryably, and nothing lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k2_a_write_attaching_a_frozen_unit_is_refused_retryably() {
    let (_database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let unit = unit_anchored_at(&two, ShardId(2));
    let frozen = two.head().meta.fold_anchor(&UnitAnchorKey::of(&unit).unwrap(), &rtdb_fold_persisted::history::AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: rtdb_fold_persisted::history::AnchorAttempt::Unqualified }).unwrap();
    two.rebase(two.head().clone().with_meta(Arc::new(frozen))).unwrap();
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&unit], None)]));
    let reply = two.run(std::slice::from_ref(&request)).await.remove(0);
    assert!(reply.as_ref().is_err_and(|error| error.code == rtdb_fold_persisted::errors::UNIT_ERASING), "{reply:?}");
    assert!(!written_at(&two, &far, b"r1").await);
}

/// SHARD-v2 §5.1 K1, K4, K5, K6 (R56; unrun): in a placed database, which scopes its
/// erases, an erase by unit freezes the unit's anchor, is one `Xact` carrying its scope over the family's owners, gates no
/// grant, closes the anchor, and every participant folds the closure at its version: a later write of the unit is refused
/// `Erased` there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn k1_k6_an_erase_by_unit_is_one_scoped_xact_over_the_family_and_closes_the_unit_at_every_participant() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let unit = unit_anchored_at(&two, ShardId::HOME);
    let digest = rtdb_value::unit_digest::UnitDigest::of(&unit).0;
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"r1", &[&unit], None)]));
    assert!(applied(&judged(&mut two, request).await));
    home.catch_up().await.unwrap();

    let erase = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.clone()].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, erase).await), "the scoped erase commits");
    assert!(database.home.uncommitted_globals().is_empty(), "the erase gates no grant");
    assert!(cross_frames(&database).iter().any(|(_, _, record)| matches!(record,
        ShardRecord::Xact { outcome: XactOutcome::Commit, scoped: Some(scope), .. } if scope.digests().eq([digest]))));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(home.head().meta.shard_placement().unit_scopes().anchor(&UnitAnchorKey::of(&unit).unwrap()).is_some_and(|anchor| anchor.closed.is_some()),
        "the anchor's owner closed the unit");
    assert!(two.head().meta.shard_placement().is_unit_erased(&digest), "the owner of the family's place folded the closure");

    let again = anchored(&two, typed(&two, 4, Vec::new(), vec![put_with(&far, b"r2", &[&unit], None)]));
    let receipt = two.run(std::slice::from_ref(&again)).await.remove(0).expect("a refusal is an answer");
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Unrecorded(adapter::Refusal::Erased { .. }))), "{receipt:?}");
}

#[tokio::test]
async fn a_merged_back_writer_uses_scoped_erasure_without_peers() {
    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    database.home.place(vec![quarter(0x80)], ShardId::HOME, HOME_EPOCH.0).await.unwrap();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let unit = unit_anchored_at(&home, ShardId::HOME);
    let key = UnitAnchorKey::of(&unit).unwrap();
    let erase = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, erase).await));
    assert!(cross_frames(&database).iter().any(|(_, _, record)| matches!(record,
        ShardRecord::Xact { outcome: XactOutcome::Commit, scoped: Some(scope), .. } if scope.units == [key])));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_routes_to_the_r97_anchor_after_its_cell_moves() {
    let (database, mut home, mut two) = defined().await;
    let registry = Arc::new(super::executor::Registry::default());
    registry.join(&mut home);
    registry.join(&mut two);
    register_units(&mut home, &mut two).await;
    let place_name = name_in(home.head().snapshot().lineage_keys(), 0x40);
    let place = place_in(home.head().snapshot().lineage_keys(), &class(), &place_name);
    let unit = b"\xc0r97-cell/erase-after-handoff".to_vec();
    let key = UnitAnchorKey::of(&unit).unwrap();
    let seed = anchored(&home, typed(&home, 2, Vec::new(), vec![put_with(&place_name, b"r1", &[&unit], None)]));
    assert!(applied(&judged(&mut home, seed).await));
    assert!(home.head().meta.shard_placement().unit_scopes().anchor(&key).unwrap().places.contains(&place));

    let handoff = split(&database.home, &mut home, ShardId(3), vec![quarter(0xC0)]).await.unwrap();
    let mut receiver = ShardWriter::new(super::topology::parts(&database, ShardId(3), 1).await).unwrap();
    adopt_own(&database.home, database.log.as_ref(), database.log.as_ref(), home.head(), &handoff, &mut receiver, Version(0),
        super::topology::ROOMY, None).await.unwrap().unwrap();
    registry.join(&mut receiver);
    let placement = receiver.head().meta.shard_placement();
    assert_eq!(placement.owner(key.cell()).shard, ShardId(3));
    assert_eq!(placement.sole_owner(place).unwrap().shard, ShardId::HOME);
    assert!(placement.unit_scopes().anchor(&key).unwrap().places.contains(&place));

    let erase = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, erase).await));
    receiver.catch_up().await.unwrap();

    let version = receiver.head().meta.shard_placement().unit_scopes().anchor(&key).unwrap().closed.unwrap();
    assert!(database.log.frames().iter().any(|(_, frame)| matches!(&frame.record,
        Record::Shard(ShardRecord::ScopedGrant { v, participants, scope, .. })
            if *v == version && scope.units == [key] && participants == &[ShardId::HOME, ShardId(3)])));
    assert!(receiver.head().meta.shard_placement().is_unit_erased(&key.digest().0));
    assert!(!written_at(&home, &place_name, b"r1").await);
}

/// R11: a row expired at the granted time refuses the whole transaction, judged once at the coordinator.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expired_row_refuses_a_typed_transaction_on_every_owner() {
    let (database, mut home, mut two) = defined().await;
    let (far, near) = across(two.head().snapshot().lineage_keys());
    let expired = put_with(&near, b"r2", &[], Some(adapter::Instant::CommitTime { plus_micros: 0 }));
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, b"r1"), expired]));
    let receipt = two.run(std::slice::from_ref(&request)).await.remove(0).expect("a refusal is an answer");
    assert_eq!(receipt.adapter, Some(adapter::Evidence::Unrecorded(adapter::Refusal::Expired { mutation: 1 })));
    refused_everywhere(&database, &mut home, &mut two, &far, &near).await;
}

/// `Erased`: a unit an erase closed refuses a put that carries it, wherever the other rows of the transaction lie.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erased_unit_refuses_a_typed_transaction_on_every_owner() {
    let (database, mut home, mut two) = defined().await;
    let (far, near) = across(two.head().snapshot().lineage_keys());
    let erase = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [b"u1".to_vec()].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, erase).await), "home decides the erase, a global record every shard folds");
    two.catch_up().await.unwrap();

    let request = anchored(&two, typed(&two, 3, Vec::new(), vec![put_with(&far, b"r1", &[b"u1"], None), put(&near, b"r2")]));
    let receipt = two.run(std::slice::from_ref(&request)).await.remove(0).expect("a refusal is an answer");
    assert_eq!(receipt.adapter, Some(adapter::Evidence::Unrecorded(adapter::Refusal::Erased { mutation: 0, unit: b"u1".to_vec() })));
    refused_everywhere(&database, &mut home, &mut two, &far, &near).await;
}

/// R18 (unrun; the label fixture is guessed): a restricted caller whose guard reads a row it may not read on the participant
/// is refused `ProtectedRowUnreadable`, and the refusal is every owner's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hidden_row_a_restricted_caller_reads_refuses_a_typed_transaction_on_every_owner() {
    use rtdb_tx::transact::{CatalogEffect, Declaration, GuardedWrite};
    use rtdb_value::labels::{LabelScope, ReaderScope, Visibility};
    use rtdb_typed::filter::{Predicate, ValidSelect};

    let (database, mut home, mut two) = defined().await;
    let (far, near) = across(two.head().snapshot().lineage_keys());
    // The table's rows are labelled by their place; the caller reads only the label `open`, so the row at `near` is hidden.
    let govern = GuardedWrite {
        then: vec![CatalogEffect::Declare { table: placed().table_ref(), change: Declaration::Visibility(Visibility { column: "_place".into() }) }].into(),
        ..delete(b"governed", Place::Home)
    };
    home.transact(&[govern]).await.remove(0).unwrap();
    let seed = anchored(&home, typed(&home, 2, Vec::new(), vec![put(&near, b"hidden")]));
    assert!(applied(&judged(&mut home, seed).await));
    two.catch_up().await.unwrap();
    let before = cross_frames(&database).len();

    let hidden = adapter::Guard::Absent { predicate: Predicate {
        table: placed(), places: [near.clone()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    } };
    let ShardRequest::Plain(write) = anchored(&two, typed(&two, 3, vec![hidden], vec![put(&far, b"r1"), put(&near, b"r2")])) else { panic!("a plain request") };
    let caller = ReaderScope::scoped(LabelScope { read: [b"open".to_vec()].into(), write: Default::default() }).for_decision();
    let reply = two.run(&[ShardRequest::admitted(write, caller)]).await.remove(0);
    assert!(reply.as_ref().is_err_and(|error| error.is(&Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable))), "{reply:?}");
    assert!(cross_frames(&database).len() > before, "the transaction was opened and refused");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(!written_at(&two, &far, b"r1").await && !written_at(&home, &near, b"r2").await, "no owner wrote its row");
}

/// Immutability: a define that changes a placed table's placement is refused whole, at home, with no transaction opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_define_that_changes_a_placed_table_s_placement_is_refused_and_opens_no_transaction() {
    let (database, mut home, _two) = defined().await;
    let unplaced = TableDef { place_by: None, ..definition() };
    let define = typed(&home, 2, Vec::new(), vec![adapter::Mutation::Define(unplaced)]);
    assert_eq!(judged(&mut home, define).await, adapter::Evidence::Unrecorded(adapter::Refusal::IncompatibleDefinition {
        mutation: 0, table: placed(),
    }));
    assert!(cross_frames(&database).is_empty());
}

/// V6': a define of a placed table is a global record every shard folds before any later version, so shard 2 keys and routes
/// the table's rows by its placement from then on, and a drop of it is folded the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_define_and_a_drop_of_a_placed_table_are_global_records_every_shard_folds() {
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let registry = Arc::new(super::executor::Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    registry.join(&mut home);
    let mut two = database.writer(ShardId(2), 1).await;
    registry.join(&mut two);
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(two.head().snapshot().placement(&placed().table_ref()).is_home(), "no shard places the table before it is defined");

    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(definition())]);
    assert!(applied(&judged(&mut home, define).await), "home decides the definition although another shard holds a range");
    two.catch_up().await.unwrap();
    for writer in [&home, &two] {
        assert_eq!(*writer.head().snapshot().placement(&placed().table_ref()), class(), "shard {} folded the placement", writer.shard().0);
    }

    let drop = typed(&home, 2, Vec::new(), vec![adapter::Mutation::DropTable { table: placed(), permit: [3; 32] }]);
    assert!(applied(&judged(&mut home, drop).await), "home decides the drop of a table another shard holds rows of");
    two.catch_up().await.unwrap();
    assert!(two.head().meta.table(&placed().table_ref()).is_some_and(|definition| definition.dropped), "shard 2 folded the drop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r114_a_definition_and_its_placed_row_share_the_home_decision_version() {
    let (database, mut home, mut two) = defined().await;
    let (far, _) = across(home.head().snapshot().lineage_keys());
    let other = TableName::new("app", "other").unwrap();
    let defines = adapter::Mutation::Define(TableDef { table: other.clone(), ..definition() });
    let mut write = put(&far, b"r1");
    let adapter::Mutation::Put { table, .. } = &mut write else { panic!("a put") };
    *table = other.clone();
    let request = anchored(&home, typed(&home, 2, Vec::new(), vec![defines, write]));
    assert!(request.transact().anchor.is_home());
    let receipt = super::staged::run_r114(&database, &mut home, &request, &[ShardId(2)]).await;
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    assert_eq!(receipt.basis.position(), first_xact(&database));
    two.catch_up().await.unwrap();
    let at = receipt.basis.version();
    let definition = adapter::GlobalRef::Definition(other.clone());
    assert_eq!(home.head().meta.global_generation_at(&definition, at), Some(at));
    assert_eq!(two.head().meta.global_generation_at(&definition, at), Some(at));

    let row = EntityId::Binary(rtdb_value::place::row_key(&far, b"r1"));
    let place = EntityId::Binary(far);
    let events = two.read_point(&other.table_ref(), &row, Some(&place), &MemoryBudget::new(1 << 20)).await.unwrap();
    assert!(events.iter().any(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_))));
}

/// R33: an erase that holds copies is a global record, decided at home, so it holds the copies at the places home owns, and
/// one whose source place another shard owns is refused (SHARD-v2 §5) rather than decided at home.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_holds_the_copies_at_the_places_its_owner_owns_and_is_refused_for_another_owner_s_place() {
    let (_database, mut home, mut two) = defined().await;
    let (far, near) = across(home.head().snapshot().lineage_keys());
    let hold = |unit: &[u8]| adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.to_vec()].into(), permit: [1; 32], hold: Some(adapter::Hold { id: b"legal".to_vec(), at: adapter::HoldAt::Source }),
    });
    let seed_near = anchored(&home, typed(&home, 2, Vec::new(), vec![put_with(&near, b"r2", &[b"home-unit"], None)]));
    assert!(applied(&judged(&mut home, seed_near).await));
    let seed_far = anchored(&two, typed(&two, 3, Vec::new(), vec![put_with(&far, b"r1", &[b"far-unit"], None)]));
    assert!(applied(&judged(&mut two, seed_far).await));
    home.catch_up().await.unwrap();

    let decided = typed(&home, 4, Vec::new(), vec![hold(b"home-unit")]);
    assert!(applied(&judged(&mut home, decided).await), "the source place is home's: home decides the hold");
    let refused = typed(&home, 5, Vec::new(), vec![hold(b"far-unit")]);
    let error = home.run(std::slice::from_ref(&refused)).await.remove(0).unwrap_err();
    assert_eq!(error.code, rtdb_tx::errors::GLOBAL_MIXED, "shard 2 owns the source place, so home does not decide its hold: {error:?}");
}

/// SHARD-v2 R33, R57 §1, R61, R75 (unrun; GUESSED fixture: home gives the quarter of `near` to a new shard 3 whose writer adopts
/// home's tail from its start, as the topology tests' receivers adopt theirs): a held copy and its index entries, its unit postings
/// included, are addressed at the cell of the copy's source row, where they lie, and the split of that row's place hands every one of
/// them to the receiver together, once, a repeated adoption carrying nothing again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_copy_and_its_postings_are_addressed_at_the_source_row_and_hand_off_together() {
    use rtdb_fold_persisted::sections::RowAddresses;
    use rtdb_tx::typed::{hold_places::is_legal_hold_storage, placer::declared_cell};
    use rtdb_value::cell::Cell;

    let (database, mut home, _two) = defined().await;
    let (_, near) = across(home.head().snapshot().lineage_keys());
    let seed = anchored(&home, typed(&home, 2, Vec::new(), vec![put_with(&near, b"r2", &[b"home-unit"], None)]));
    assert!(applied(&judged(&mut home, seed).await));
    let hold = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [b"home-unit".to_vec()].into(), permit: [1; 32], hold: Some(adapter::Hold { id: b"legal".to_vec(), at: adapter::HoldAt::Source }),
    })]);
    assert!(applied(&judged(&mut home, hold).await), "home owns the source place and decides the hold");
    let source = declared_cell(home.head(), &placed().table_ref(), &rtdb_value::place::row_key(&near, b"r2"));
    assert_ne!(source, Cell::Home, "the source row lies at a cell of its place");

    let authored: Vec<RowAddresses> = database.log.frames().into_iter()
        .filter_map(|(_, frame)| frame.sections.decode_section::<RowAddresses>().ok().flatten()).collect();
    let held: Vec<(TableRef, Cell, u32)> = authored.iter().flat_map(|addresses| addresses.rows().iter())
        .filter(|row| is_legal_hold_storage(&row.table)).map(|row| (row.table.clone(), row.cell, row.owner)).collect();
    assert!(held.iter().any(|(table, ..)| *table == rtdb_typed::model::legal_hold_definition().table.table_ref()), "the copy is addressed");
    assert!(held.iter().any(|(table, ..)| rtdb_typed::seek::is_held_units(table)), "its unit postings are addressed");
    assert!(held.iter().all(|(_, cell, owner)| *cell == source && *owner == 0),
        "the copy and every entry of it are addressed at the source row's cell, never at Home: {held:?}");

    let handoff = split(&database.home, &mut home, ShardId(3), vec![quarter(0xC0)]).await.unwrap();
    let mut three = ShardWriter::new(super::topology::parts(&database, ShardId(3), 1).await).unwrap();
    let adopted = adopt_own(&database.home, database.log.as_ref(), database.log.as_ref(), home.head(), &handoff, &mut three, Version(0),
        super::topology::ROOMY, None).await.unwrap();
    assert!(adopted.is_some(), "the receiver adopts the giver's tail through the Place");
    let carried = |writer: &ShardWriter| -> Vec<(TableRef, Cell)> {
        let mut rows: Vec<(TableRef, Cell)> = writer.head().meta.index().row_addresses(Version(0)..=Version(u64::MAX))
            .flat_map(|addresses| addresses.rows().iter())
            .filter(|row| is_legal_hold_storage(&row.table)).map(|row| (row.table.clone(), row.cell)).collect();
        rows.sort();
        rows
    };
    let mut expected: Vec<(TableRef, Cell)> = held.iter().map(|(table, cell, _)| (table.clone(), *cell)).collect();
    expected.sort();
    assert_eq!(carried(&three), expected, "the receiver holds the copy with every entry of it, postings included");
    assert_eq!(
        adopt_own(&database.home, database.log.as_ref(), database.log.as_ref(), home.head(), &handoff, &mut three, Version(0),
            super::topology::ROOMY, None).await.unwrap(),
        None, "a repeated handoff adopts nothing again",
    );
    assert_eq!(carried(&three), expected, "and carries no copy or entry twice");
}

/// Legal-hold contract (final rule) over SHARD-v2 R57 §6, R60 P1, R75, K3, K13 (unrun; GUESSED fixture as the handoff test above:
/// home gives the quarter of `near` to a new shard 3 that adopts home's tail; the subject's anchor lies at home, so the subject's own
/// erase is home's): a hold survives the erase of its subject across a split. The copy is made by the subject's erase at home,
/// registered by its hold's unit and its image's exact generation unit at its source place (never by the subject's, which the
/// erase closes), and the split of that place hands the receiver the copy readable, the two registrations that select it, and the
/// subject's closure that does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hold_survives_its_subject_s_erase_across_a_split_and_the_receiver_holds_its_registrations() {
    use rtdb_value::unit_digest::{GenerationUnit, UnitDigest};

    let (database, mut home, mut two) = defined().await;
    register_units(&mut home, &mut two).await;
    let keys = home.head().snapshot().lineage_keys().clone();
    let (_, near) = across(&keys);
    let (subject, hold) = (unit_anchored_at(&home, ShardId::HOME), b"legal".to_vec());
    let generation = GenerationUnit { protection: [4; 32], generation: 1 }.to_unit();
    let digest = |unit: &[u8]| UnitDigest::of(unit).0;
    let seed = anchored(&home, typed(&home, 2, Vec::new(), vec![put_with(&near, b"r2", &[subject.as_slice(), generation.as_slice()], None)]));
    assert!(applied(&judged(&mut home, seed).await));
    let erase = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [subject.clone()].into(), permit: [1; 32], hold: Some(adapter::Hold { id: hold.clone(), at: adapter::HoldAt::Source }),
    })]);
    assert!(applied(&judged(&mut home, erase).await), "home decides the subject's erase and the copy it holds");
    let place = place_in(&keys, &class(), &near);
    let giver = home.head().meta.shard_placement();
    assert!(giver.is_unit_erased(&digest(&subject)), "the subject's unit is closed at its owner");
    for unit in [hold_digest(&hold), digest(&generation)] {
        assert!(giver.unit_scopes().is_marked(&unit, place), "the copy registers its hold's unit and its image's generation unit at its place");
    }

    let handoff = split(&database.home, &mut home, ShardId(3), vec![quarter(0xC0)]).await.unwrap();
    let mut three = ShardWriter::new(super::topology::parts(&database, ShardId(3), 1).await).unwrap();
    let adopted = adopt_own(&database.home, database.log.as_ref(), database.log.as_ref(), home.head(), &handoff, &mut three, Version(0),
        super::topology::ROOMY, None).await.unwrap();
    assert!(adopted.is_some(), "the receiver adopts the giver's tail through the Place");

    let receiver = three.head().meta.shard_placement();
    for unit in [hold_digest(&hold), digest(&generation)] {
        assert!(receiver.unit_scopes().is_marked(&unit, place), "the receiver holds the copy's registrations: it owns the hold's family at the place");
    }
    assert!(receiver.is_unit_erased(&digest(&subject)), "and the subject's closure, which the copy never carried");
    let copies = held_copies(&three).await;
    assert_eq!(copies.len(), 1, "the copy is readable at the receiver after the subject's erase folded there");
    assert!(copies[0].1.contains(&hold_digest(&hold)) && copies[0].1.contains(&digest(&generation)), "selected by its hold and its generation");
    assert!(!copies[0].1.contains(&digest(&subject)), "and by no subject unit");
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
    use rtdb_history::row_deadline::RowAddress;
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

fn put_bound(place: &[u8], id: &[u8], bindings: Vec<rtdb_typed::erase::binding::BindingRef>) -> adapter::Mutation {
    let adapter::Mutation::Put { table, row } = put(place, id) else { unreachable!() };
    adapter::Mutation::PutBound { table, row, bindings }
}

async fn binding_fixture() -> (Database, ShardWriter, ShardWriter, Vec<u8>, Vec<rtdb_typed::erase::binding::BindingRef>) {
    use std::sync::atomic::AtomicI64;
    use rtdb_typed::erase::binding::{self, BindingIntent, BindingRef, BoundUnit};

    let lower = Arc::new(AtomicI64::new(0));
    let database = windowed(&lower, 5_000);
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let (mut home, mut two) = defined_over(&database, None).await;
    register_units(&mut home, &mut two).await;
    let declare = typed(&home, 200, vec![], vec![adapter::Mutation::DefineGoverned {
        def: binding::definition(), visibility: rtdb_value::labels::Visibility { column: "_place".into() },
    }]);
    assert!(applied(&judged(&mut home, declare).await));
    two.catch_up().await.unwrap();

    let keys = home.head().snapshot().lineage_keys();
    let carrier = name_in(keys, 0xC0);
    let bindings = [0x80, 0x40].into_iter().map(|range| {
        let place = name_in(keys, range);
        let subject = [range; 32];
        let key = rtdb_value::place::row_key(&place, &subject);
        let (rtdb_value::cell::Cell::At(cell), _) = rtdb_tx::typed::placer::place_row(home.head(), &binding::table(), &key).unwrap()
            else { panic!("a placed binding has a numeric cell") };
        BindingRef { place, subject, intent: BindingIntent::Propose(BoundUnit::new_dated(cell, 0, [range; 10]).unwrap()) }
    }).collect();
    (database, home, two, carrier, bindings)
}

// Unrun fixture assumes the in-memory own-log reader publishes the participant's applied copy at catch_up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binding_partb_composite_attaches_atomically_and_uses_local_premises_without_the_remote_reader() {
    let (database, mut home, mut two, carrier, bindings) = binding_fixture().await;
    let request = anchored(&home, typed(&home, 201, vec![], vec![put_bound(&carrier, b"created", bindings.clone())]));
    let receipt = home.run(&[request]).await.remove(0).unwrap();
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    two.catch_up().await.unwrap();
    let (coordinators, copies, voids) = streams_of(&database, receipt.basis.position());
    assert_eq!((coordinators, copies, voids), (vec![0], vec![2], vec![]));
    let carrier_place = place_in(home.head().snapshot().lineage_keys(), &class(), &carrier);
    for (binding, owner) in bindings.iter().zip([&two, &home]) {
        let unit = binding.intent.unit();
        let scopes = owner.head().meta.shard_placement().unit_scopes();
        let anchor = scopes.anchor(&unit.anchor()).expect("the owner copied the registration");
        assert!(anchor.places.contains(&carrier_place));
        assert!(anchor.places.contains(&unit.anchor().cell().place()));
        assert_eq!(home.head().meta.shard_placement().unit_scopes()
            .binding_at(&binding.point(unit.anchor().cell_number()), carrier_place), Some(unit));
    }

    struct NoPeer;
    impl PeerReads for NoPeer {
        fn peer(&self, _: ShardId) -> Option<ShardReader> { None }
    }
    home.read_peers(Arc::new(NoPeer));
    let before = cross_frames(&database).len();
    let steady = anchored(&home, typed(&home, 202, vec![], vec![put_bound(&carrier, b"steady", bindings.clone())]));
    assert!(applied(&judged(&mut home, steady).await));
    assert_eq!(cross_frames(&database).len(), before);

    let other_carrier = name_in(home.head().snapshot().lineage_keys(), 0x00);
    let missed = anchored(&home, typed(&home, 203, vec![], vec![put_bound(&other_carrier, b"missing", bindings.clone())]));
    let error = home.run(&[missed]).await.remove(0).unwrap_err();
    assert_eq!(error.code, rtdb_writer::errors::INCOMPLETE);
    assert_eq!(error.message.as_deref(), Some("The ordered predecessor is incomplete"));
    assert!(!written_at(&home, &other_carrier, b"missing").await);

    let ShardRequest::Plain(request) =
        typed(&home, 204, vec![], vec![put_bound(&other_carrier, b"unselected", bindings)]) else { unreachable!() };
    let (principal, submit) = request.adapter_submit().unwrap();
    let mut submit = submit.clone();
    let predicate = rtdb_typed::filter::Predicate {
        table: placed(), places: [carrier.clone()].into(), families: Default::default(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    };
    submit.alternative = Some(adapter::Alternative {
        condition: adapter::Condition::Guards(adapter::AssertionGroup::new(vec![adapter::Guard::Absent { predicate }]).unwrap()),
        on_false: vec![put(&carrier, b"alternative")],
    });
    let alternative = anchored(&home, ShardRequest::Plain(GuardedWrite::adapter(*principal, submit)));
    let before = cross_frames(&database).len();
    assert!(matches!(judged(&mut home, alternative).await,
        adapter::Evidence::Applied { branch: adapter::Branch::Alternative, .. }));
    assert_eq!(cross_frames(&database).len(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binding_partb_remote_freeze_parks_then_conflict_and_closure_keep_typed_outcomes() {
    use rtdb_typed::{erase::binding::{BindingIntent, BindingRef, BoundUnit}, submit::{Evidence, Refusal}};

    let (_database, mut home, mut two, carrier, bindings) = binding_fixture().await;
    let incumbent = bindings[0].clone();
    let unit = incumbent.intent.unit();
    let first = anchored(&home, typed(&home, 210, vec![], vec![put_bound(&carrier, b"first", vec![incumbent.clone()])]));
    assert!(applied(&judged(&mut home, first).await));
    two.catch_up().await.unwrap();
    let live = two.head().clone();
    let frozen = live.meta.fold_anchor(&unit.anchor(), &rtdb_fold_persisted::history::AnchorChange::Erasing {
        plan: [7; 32], since_micros: 1, attempt: rtdb_fold_persisted::history::AnchorAttempt::Unqualified,
    }).unwrap();
    two.rebase(live.clone().with_meta(Arc::new(frozen))).unwrap();

    let different = BindingRef {
        intent: BindingIntent::Propose(BoundUnit::new_dated(unit.anchor().cell_number(), 0, [99; 10]).unwrap()),
        ..incumbent.clone()
    };
    let conflict = || put_bound(&carrier, b"conflict", vec![different.clone()]);
    let parked = anchored(&home, typed(&home, 211, vec![], vec![conflict()]));
    assert_eq!(home.run(&[parked]).await.remove(0).unwrap_err().code, rtdb_tx::errors::BINDING_REPLAN);
    assert!(!written_at(&home, &carrier, b"conflict").await);

    two.rebase(live).unwrap();
    let conflicting = anchored(&home, typed(&home, 212, vec![], vec![conflict()]));
    assert_eq!(judged(&mut home, conflicting).await, Evidence::Unrecorded(Refusal::BindingConflict {
        mutation: 0, current: unit, binding_ref_index: 0, binding_ref: different.clone(),
    }));

    let erase = typed(&home, 213, vec![], vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [unit.bytes()].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, erase).await));
    two.catch_up().await.unwrap();
    let closed = anchored(&home, typed(&home, 214, vec![], vec![
        put_bound(&carrier, b"closed", vec![bindings[1].clone(), incumbent.clone()]),
    ]));
    assert_eq!(judged(&mut home, closed).await,
        Evidence::Unrecorded(Refusal::BindingClosed {
            mutation: 0, binding_ref_index: 1, binding_ref: incumbent,
        }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binding_partb_publish_preserves_the_refused_reference_and_the_staged_part() {
    use rtdb_typed::{
        erase::binding::{BindingIntent, BindingRef, BoundUnit},
        submit::{Evidence, Refusal},
    };
    use super::staged::{ground, holdings, publication, stage};

    let (database, mut home, mut two, carrier, bindings) = binding_fixture().await;
    let first = anchored(&home, typed(&home, 215, vec![], vec![put_bound(&carrier, b"seed", bindings.clone())]));
    assert!(applied(&judged(&mut home, first).await));
    two.catch_up().await.unwrap();

    let incumbent = &bindings[0];
    let current = incumbent.intent.unit();
    let conflicting = BindingRef {
        intent: BindingIntent::Propose(BoundUnit::new_dated(current.anchor().cell_number(), 0, [99; 10]).unwrap()),
        ..incumbent.clone()
    };
    let (ground, id) = (ground(), publication(&home));
    stage(&mut two, &ground, &id, &incumbent.place, b"staged", 1).await;
    let held = two.head().meta.staging_root().clone();
    let holdings = holdings(&ground, &id, &[(ShardId::HOME, &home), (ShardId(2), &two)]).await;
    let manifest = rtdb_writer::publication::manifest_across(&holdings).unwrap().unwrap();
    let tail = rtdb_tx::publication::Part::new(vec![], vec![
        put_bound(&carrier, b"terminal", vec![bindings[1].clone(), conflicting.clone()]),
    ], None).unwrap();
    let publish = ground.directory().prepare_publish_across(
        &holdings, &id, manifest, Some(&tail), None,
        rtdb_value::labels::DecisionVisibility::unrestricted(), home.head().snapshot(),
    ).await.unwrap();

    let before = home.head().cut().basis.position();
    assert_eq!(judged(&mut home, ShardRequest::Plain(publish)).await,
        Evidence::Unrecorded(Refusal::BindingConflict {
            mutation: 1, current, binding_ref_index: 1, binding_ref: conflicting,
        }));
    two.catch_up().await.unwrap();
    assert!(cross_frames(&database).iter().any(|(stream, _, record)| *stream == 0
        && matches!(record, ShardRecord::Xact { v, outcome: XactOutcome::Refuse, .. } if *v > before)));
    assert_eq!(two.head().meta.staging_root(), &held);
    assert!(!written_at(&two, &incumbent.place, b"staged").await);
    assert!(!written_at(&home, &carrier, b"terminal").await);

    let erase = typed(&home, 217, vec![], vec![adapter::Mutation::Erase(adapter::EraseUnits {
        units: [current.bytes()].into(), permit: [1; 32], hold: None,
    })]);
    assert!(applied(&judged(&mut home, erase).await));
    two.catch_up().await.unwrap();

    let current_holdings = super::staged::holdings(&ground, &id, &[(ShardId::HOME, &home), (ShardId(2), &two)]).await;
    assert_eq!(rtdb_writer::publication::manifest_across(&current_holdings).unwrap(), Some(manifest));
    let tail = rtdb_tx::publication::Part::new(vec![], vec![
        put_bound(&carrier, b"terminal", vec![bindings[1].clone(), incumbent.clone()]),
    ], None).unwrap();
    let publish = ground.directory().prepare_publish_across(
        &current_holdings, &id, manifest, Some(&tail), None,
        rtdb_value::labels::DecisionVisibility::unrestricted(), home.head().snapshot(),
    ).await.unwrap();

    let before = home.head().cut().basis.position();
    assert_eq!(judged(&mut home, ShardRequest::Plain(publish)).await,
        Evidence::Unrecorded(Refusal::BindingClosed { mutation: 1, binding_ref_index: 1, binding_ref: incumbent.clone() }));
    two.catch_up().await.unwrap();
    assert!(cross_frames(&database).iter().any(|(stream, _, record)| *stream == 0
        && matches!(record, ShardRecord::Xact { v, outcome: XactOutcome::Refuse, .. } if *v > before)));
    assert_eq!(two.head().meta.staging_root(), &held);
    assert!(!written_at(&two, &incumbent.place, b"staged").await);
    assert!(!written_at(&home, &carrier, b"terminal").await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placed_stage_parks_both_attach_and_custodian_install_until_the_proposal_settles() {
    use rtdb_fold_persisted::history::{AnchorAttempt, AnchorChange};
    use rtdb_tx::{anchors::{AnchorCommit, Attach, StageInstall}, publication::{Part, PartCell, PartKey}};

    let (_database, mut home, mut two, _, bindings) = binding_fixture().await;
    let binding = bindings[0].clone();
    let unit = binding.intent.unit().anchor();
    let place = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let cell = super::staged::cell_of(&two, &place, b"stage");
    let part = Part::new(vec![], vec![put_bound(&place, b"stage", vec![binding.clone()])], None).unwrap();
    let stage_bindings = part.stage_bindings();
    let attach = AnchorCommit::Stage { attaches: vec![Attach { unit, cell }], bindings: stage_bindings.clone() };
    home.commit_anchors(attach.clone()).await.unwrap();
    two.catch_up().await.unwrap();

    let ground = super::staged::ground();
    let key = PartKey { cell: PartCell::at(cell), name: b"part".to_vec() };
    let id = super::staged::publication(&home);
    let held = two.head().meta.staging_root().clone();
    let (_, edit) = ground.directory().stage(&held, &id, key, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    let edit = edit.unwrap();
    let install = AnchorCommit::InstallStage(StageInstall::new(cell, ShardId(2), edit.clone(), None, stage_bindings).unwrap());

    // The test registry exposes the injected anchor as shard 2's complete prefix, as in the binding fixture.
    let live = two.head().clone();
    let frozen = live.meta.fold_anchor(&unit, &AnchorChange::Erasing {
        plan: [7; 32], since_micros: 1, attempt: AnchorAttempt::Unqualified,
    }).unwrap();
    two.rebase(live.clone().with_meta(Arc::new(frozen))).unwrap();
    for work in [attach.clone(), install.clone()] {
        let error = home.commit_anchors(work).await.unwrap_err();
        assert_eq!(error.code, rtdb_tx::errors::BINDING_REPLAN);
        assert!(error.context.is_empty());
        assert_eq!(two.head().meta.staging_root(), &held);
    }

    two.rebase(live).unwrap();
    home.commit_anchors(install.clone()).await.unwrap();
    two.catch_up().await.unwrap();
    assert_eq!(two.head().meta.staging_root(), &edit.next);

    let live = two.head().clone();
    let closed = live.meta.fold_anchor(&unit, &AnchorChange::Close {
        plan: [7; 32], at: live.cut().basis.position(), attempt: AnchorAttempt::Unqualified,
    }).unwrap();
    two.rebase(live.with_meta(Arc::new(closed))).unwrap();
    for work in [attach, install] {
        let error = home.commit_anchors(work).await.unwrap_err();
        assert_eq!(error.code, rtdb_tx::errors::BINDING_CLOSURE);
        let location = rtdb_tx::errors::staged_binding_location(&error).unwrap();
        assert_eq!((location.mutation_ordinal, location.binding_ref_index), (0, 0));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binding_partb_non_home_carrier_reuses_its_binding_without_an_xact() {
    let (database, mut home, mut two, _, bindings) = binding_fixture().await;
    let carrier = name_in(two.head().snapshot().lineage_keys(), 0x80);
    let binding = bindings[1].clone();
    let attach = anchored(&two, typed(&two, 215, vec![], vec![put_bound(&carrier, b"attach", vec![binding.clone()])]));
    let receipt = two.run(&[attach]).await.remove(0).unwrap();
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    assert_eq!(streams_of(&database, receipt.basis.position()), (vec![2], vec![0], vec![]));
    home.catch_up().await.unwrap();

    let before = cross_frames(&database).len();
    let steady = anchored(&two, typed(&two, 216, vec![], vec![put_bound(&carrier, b"steady", vec![binding])]));
    assert!(applied(&judged(&mut two, steady).await));
    assert_eq!(cross_frames(&database).len(), before);
}
