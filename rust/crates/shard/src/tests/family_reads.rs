//! SHARD-v2 R52 at every owner: a logical erase by unit is one family-level mask commit, and every read the shard runtime
//! serves is admitted under it ([`ShardReads::admit_family`], [`crate::admit_owner`]), whichever owner holds the erased row and
//! whatever path reads it, without any member resolving the erase. The fixtures are guesses and unrun.

use std::collections::BTreeSet;

use rtdb_fold_persisted::head::HeadState;

use super::{
    executor::{family_before_erase, root_erases},
    expiring::{applied, judged, typed},
    placed::{anchored, defined, name_in, placed, put_with},
    *,
};
use crate::CertifiedRounds;

/// Whether `head` shows a put of the row `id` at the logical place `place` of the placed typed table, read at its own cut
/// through the masks its snapshot reads under.
async fn shows_put(database: &Database, head: &HeadState, place: &[u8], id: &[u8]) -> bool {
    let table = placed().table_ref();
    let key = rtdb_value::place::row_key(place, id);
    let rows = rtdb_value::id::RowIids::new(head.snapshot().lineage_keys().table(&table), head.snapshot().placement(&table).clone());
    let iid = rows.of(&EntityId::Binary(key), Some(&EntityId::Binary(place.to_vec()))).expect("the row names its locality");
    let memory = MemoryBudget::new(1 << 20);
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    let mut admission = rtdb_fold_persisted::catalog::Admission::read(&memory).unwrap();
    let point = BTreeSet::from([rtdb_fold_persisted::persisted::ReadKey::Point { table: table.clone(), iid }]);
    let reads = rtdb_fold_persisted::persisted::prefetch(head, &buffers, &point, head.cut(), &mut admission).await.unwrap();
    reads.point(&table, iid).unwrap().iter().any(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_)))
}

/// The readers of home and shard 2 under `family`.
fn reads_of(database: &Database, home: &ShardWriter, two: &ShardWriter, family: Arc<crate::FamilyClosure>) -> ShardReads {
    ShardReads {
        readers: [home.reader(), two.reader()].into_iter().map(|reader| (reader.shard(), reader)).collect(),
        placement: database.home.placement(),
        born: std::collections::BTreeMap::new(),
        sealer: None,
        family,
    }
}

/// R52: rows carrying a unit, written on home and on shard 2 before the family root erased the unit, read as absent at both
/// owners on every read path the runtime serves (a fresh read, a pinned cut, a cut over places, a certified cut), once the
/// root's entry is under its masking mark, though neither writer folded the erase and no member resolved it. A row without the
/// unit stays visible, and each writer's own state, which was not admitted, still holds the put (the admission alone hid it).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_carrying_a_family_closed_unit_is_invisible_at_every_owner_on_every_read_path() {
    let (database, mut home, mut two) = defined().await;
    let (own, root) = (uuid::Uuid::from_u128(0xa0), uuid::Uuid::from_u128(0xa1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let on_two = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, b"gone", &[b"u1"], None), put_with(&far, b"kept", &[], None)]));
    assert!(applied(&judged(&mut two, on_two).await), "shard 2 writes its rows before the erase");
    let on_home = anchored(&home, typed(&home, 3, Vec::new(), vec![put_with(&near, b"gone", &[b"u1"], None)]));
    assert!(applied(&judged(&mut home, on_home).await), "home writes its row before the erase");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();

    root_erases(&database, &marks, root, &[b"u1"]).await;
    let reads = reads_of(&database, &home, &two, family);
    let owners = BTreeSet::from([ShardId::HOME, ShardId(2)]);

    let fresh = reads.fresh(&owners, None).await.unwrap();
    assert!(fresh.family.closes(&rtdb_value::unit_digest::UnitDigest::of(b"u1").0), "the read was admitted under the committed mask");
    for part in &fresh.heads {
        let (place, own_row) = if part.shard == ShardId(2) { (&far, true) } else { (&near, false) };
        assert!(!shows_put(&database, &part.head, place, b"gone").await, "a fresh read hides the erased row at {:?}", part.shard);
        if own_row {
            assert!(shows_put(&database, &part.head, place, b"kept").await, "a row without the unit stays visible");
        }
    }

    let cut = reads.pin_cut(&owners, fresh.version).await.unwrap();
    assert!(cut.family().closes(&rtdb_value::unit_digest::UnitDigest::of(b"u1").0));
    for part in cut.parts() {
        let place = if part.shard() == ShardId(2) { &far } else { &near };
        assert!(!shows_put(&database, part.head(), place, b"gone").await, "a pinned cut hides the erased row at {:?}", part.shard());
    }

    let places = BTreeSet::from([
        rtdb_tx::typed::placer::place_in(&keys, &super::placed::class(), &far),
        rtdb_tx::typed::placer::place_in(&keys, &super::placed::class(), &near),
    ]);
    for cut in [reads.pin_cut_for(&places, fresh.version).await.unwrap(), reads.pin_certified_cut(&CertifiedRounds::new(), &places).await.unwrap()] {
        for part in cut.parts() {
            let place = if part.shard() == ShardId(2) { &far } else { &near };
            assert!(!shows_put(&database, part.head(), place, b"gone").await, "a cut over places hides the erased row at {:?}", part.shard());
        }
    }

    assert!(shows_put(&database, &two.head(), &far, b"gone").await, "shard 2's own state, unadmitted, still holds the put");
    assert!(shows_put(&database, &home.head(), &near, b"gone").await, "home's own state, unadmitted, still holds the put");
}

/// R52: admitting an owner's state takes the committed mask whole and keeps the owner's own masks; admitting again under the
/// same mask changes nothing, and a state already reading the mask is the state itself.
#[tokio::test]
async fn an_owner_admitted_under_the_committed_mask_keeps_its_own_masks_and_admits_idempotently() {
    let (_database, _home, two) = defined().await;
    let unit = rtdb_value::unit_digest::UnitDigest::of(b"u1").0;
    let mut committed = rtdb_fold_core::erasure::LineageErasures::default();
    committed.issue_family([9; 16], 4, [unit]);
    committed.close_units([unit]);
    let committed = Arc::new(committed);
    let mut own = rtdb_fold_core::erasure::LineageErasures::default();
    own.close_units([[7; 32]]);
    let owner = two.head().with_lineage_erasures(Arc::new(own));

    let admitted = crate::admit_owner(&owner, &committed);
    let masks = admitted.snapshot().lineage_erasures();
    assert!(masks.closes(&unit) && masks.closes(&[7; 32]), "both the committed mask and the owner's own");
    assert!(masks.has_inherited_unit_masks(), "the committed mask's inherited closure is kept whole");
    let again = crate::admit_owner(&admitted, &committed);
    assert_eq!(**again.snapshot().lineage_erasures(), **masks);
    let reading = two.head().with_lineage_erasures(Arc::clone(&committed));
    assert!(Arc::ptr_eq(crate::admit_owner(&reading, &committed).snapshot().lineage_erasures(), &committed));
}

/// SHARD-v2 R52 with R63 at a receiver (unrun; the fixture's adoption of the typed table is a guess, which the control read before
/// the erase guards): an erase by unit the family root issued after a split reaches the unit-bearing versions the receiver adopted
/// from the giver's tail, and the giver's retained state at a cut before the `Place`, through the one committed mask, without any
/// member resolving the erase. The rows without the unit stay at both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inherited_family_erase_masks_the_unit_bearing_versions_a_receiver_adopted_and_the_givers_retained_cut() {
    use super::topology::{ROOMY, own_log_of, parts};

    let (database, mut home, mut two) = defined().await;
    let (own, root) = (uuid::Uuid::from_u128(0xb0), uuid::Uuid::from_u128(0xb1));
    let (family, marks) = family_before_erase(&database, own, root).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let moved = (0u32..).map(|number| format!("moved-{number}").into_bytes())
        .find(|name| matches!(rtdb_tx::typed::placer::place_in(&keys, &super::placed::class(), name), Place::At(prefix) if (0x80..0xA0).contains(&prefix[0])))
        .expect("a name in the moved range");
    let write = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&moved, b"gone", &[b"u1"], None), put_with(&moved, b"kept", &[], None)]));
    assert!(applied(&judged(&mut two, write).await), "the giver writes both rows before the split");
    let written = two.applied_through();
    home.catch_up().await.unwrap();

    let handoff = split(&database.home, &mut two, ShardId(3), vec![PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: Some([0xA0, 0, 0, 0]) }])
        .await.unwrap();
    let giver_log = own_log_of(&database, ShardId(2)).await;
    let mut three = ShardWriter::new(parts(&database, ShardId(3), 1).await).unwrap();
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None)
        .await.unwrap().expect("the receiver adopts the giver's tail");
    three.catch_up().await.unwrap();
    assert!(three.adopted(handoff.place));

    let reads = ShardReads {
        readers: [home.reader(), two.reader(), three.reader()].into_iter().map(|reader| (reader.shard(), reader)).collect(),
        placement: database.home.placement(),
        born: std::collections::BTreeMap::from([(ShardId(3), handoff.place)]),
        sealer: None,
        family,
    };
    let receiver = BTreeSet::from([ShardId(3)]);
    let before = reads.fresh(&receiver, None).await.unwrap();
    assert!(shows_put(&database, &before.heads[0].head, &moved, b"gone").await, "control: the receiver adopted the row before the erase");

    root_erases(&database, &marks, root, &[b"u1"]).await;
    let after = reads.fresh(&receiver, None).await.unwrap();
    assert!(!shows_put(&database, &after.heads[0].head, &moved, b"gone").await, "the receiver's adopted version is masked");
    assert!(shows_put(&database, &after.heads[0].head, &moved, b"kept").await, "a row without the unit stays at the receiver");

    let retained = reads.pin_cut(&BTreeSet::from([ShardId(2)]), written).await.unwrap();
    let giver = retained.part(ShardId(2)).expect("the giver's part at the cut before the Place");
    assert!(!shows_put(&database, giver.head(), &moved, b"gone").await, "the giver's retained cut is masked too");
    assert!(shows_put(&database, giver.head(), &moved, b"kept").await);
    assert!(shows_put(&database, &three.head(), &moved, b"gone").await, "the receiver's own state, unadmitted, still holds the version");
}
