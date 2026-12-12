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
        certificate_logs: None,
        reaction_deadlines: None,
        family,
    }
}

#[tokio::test]
async fn pinned_owner_cover_uses_each_selected_cut_and_the_unrewound_mask() {
    use rtdb_history::edep::{EdepCoverStamp, EdepEntry, SurvivorPrefix};
    use rtdb_fold_persisted::history::edep_cover::EdepCoverSection;

    let (database, mut home, mut two) = defined().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (near, far) = (name_in(&keys, 0xC0), name_in(&keys, 0x80));
    let stamp = |bits, depth, version| EdepCoverStamp::from_client(
        0, &[EdepEntry { prefix: SurvivorPrefix::new(bits, depth).unwrap(), version }], None,
    ).unwrap();
    let install = |owner: &mut ShardWriter, cover: &EdepCoverStamp| {
        let head = owner.head().clone();
        let meta = head.meta.with_edep_cover_stamp(&EdepCoverSection(cover.clone())).unwrap();
        owner.rebase(head.with_meta(Arc::new(meta))).unwrap();
    };
    let local = anchored(&home, typed(&home, 10, Vec::new(), vec![put_with(&near, b"home", &[], None)]));
    assert!(applied(&judged(&mut home, local).await));
    let home_cover = stamp(0, 2, 3);
    install(&mut home, &home_cover);
    let far_write = anchored(&two, typed(&two, 11, Vec::new(), vec![put_with(&far, b"other", &[], None)]));
    assert!(applied(&judged(&mut two, far_write).await));
    let remote_cover = stamp(0x4000_0000, 2, 9);
    install(&mut two, &remote_cover);
    let cut = two.applied_through();
    let later = anchored(&two, typed(&two, 12, Vec::new(), vec![put_with(&far, b"later", &[], None)]));
    assert!(applied(&judged(&mut two, later).await));
    install(&mut two, &stamp(0, 0, 20));
    let mask_cover = stamp(0x8000_0000, 1, 21);
    let mut family = rtdb_fold_core::erasure::LineageErasures::default();
    family.record_edep_cover([7; 16], cut.0 + 1, mask_cover.clone());
    let reads = reads_of(&database, &home, &two, crate::FamilyClosure::committed(Arc::new(family)));
    let selected = BTreeSet::from([ShardId::HOME, ShardId(2)]);
    let both = reads.pin_cut(&selected, cut).await.unwrap();
    assert_eq!(both.erasure_dependency().unwrap(), Some(home_cover.join(&remote_cover).unwrap().join(&mask_cover).unwrap()));
    let home_only = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), cut).await.unwrap();
    assert_eq!(home_only.erasure_dependency().unwrap(), Some(home_cover.join(&mask_cover).unwrap()));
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
    committed.close_units([unit], rtdb_value::timestamp::Timestamp(1));
    let committed = Arc::new(committed);
    let mut own = rtdb_fold_core::erasure::LineageErasures::default();
    own.close_units([[7; 32]], rtdb_value::timestamp::Timestamp(1));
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
        certificate_logs: None,
        reaction_deadlines: None,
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

/// R52 write fence at an owner (SHARD-v2 R52, R53; unrun, fixtures follow `executor.rs`): a shard writer reads the committed
/// family mask afresh at the family's publication boundary before every batch, through the fence and not through a member's
/// resolution, so an erase the family root acknowledged after the writer was built is held by its decisions, and the writer's own
/// `held_erasures` close the unit though the shard folded no resolution.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_writers_write_fence_holds_the_committed_mask_without_a_resolution() {
    let (database, _home, mut two) = defined().await;
    let (own, root) = (uuid::Uuid::from_u128(0xc2), uuid::Uuid::from_u128(0xc3));
    let (family, marks) = family_before_erase(&database, own, root).await;
    let unit = rtdb_value::unit_digest::UnitDigest::of(b"u1").0;
    two.with_family(Arc::clone(&family));
    assert!(!two.held_erasures().closes(&unit), "control: the unit is open before the root's erase");

    root_erases(&database, &marks, root, &[b"u1"]).await;
    assert!(!two.held_erasures().closes(&unit), "the writer holds what it last read, until it fences");
    two.hold_committed().await.unwrap();
    assert!(two.held_erasures().closes(&unit), "the write fence reads the committed mask afresh");
    assert!(!two.head().meta.shard_placement().is_unit_erased(&unit), "no resolution closed the unit in the shard's own ledger");
}

/// R52 flush fence at an owner (SHARD-v2 R52, R53; unrun): the mask a flush freezes its rows under is the committed family mask
/// read afresh, joined whole with what the flush masked under before, and its files are held unrooted at the earlier of the two
/// marks. A family with no entry in the ledger adds nothing, so the flush is as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_fence_masks_under_the_committed_mask_joined_with_the_held_one() {
    let (database, _home, _two) = defined().await;
    let (own, root) = (uuid::Uuid::from_u128(0xc4), uuid::Uuid::from_u128(0xc5));
    let (family, marks) = family_before_erase(&database, own, root).await;
    let (unit, held_unit) = (rtdb_value::unit_digest::UnitDigest::of(b"u1").0, [7; 32]);
    let mut held = rtdb_fold_core::erasure::LineageErasures::default();
    held.close_units([held_unit], rtdb_value::timestamp::Timestamp(1));
    let held = Arc::new(held);

    let before = family.fence(Vec::new()).await.unwrap();
    assert!(Arc::ptr_eq(&before.for_flush(&held), &held) || !before.for_flush(&held).closes(&unit), "nothing committed adds nothing");
    root_erases(&database, &marks, root, &[b"u1"]).await;
    let fence = family.fence(Vec::new()).await.unwrap();
    let masked = fence.for_flush(&held);
    assert!(masked.closes(&unit) && masked.closes(&held_unit), "the committed mask and the held one, both");
    assert!(fence.flush_mark(None).is_some(), "the files are held unrooted at the mark the fence read");
    assert!(crate::MaskFence::for_write(&fence).closes(&unit));
}

/// R53: cell-owner evidence from the durable placement names the owner of a cell at an erase's cut and its predecessor, a
/// retained, a moved and a receiving owner alike, with no shard woken (SHARD-v2 R52, R53; unrun, the `Place` fixture follows
/// the third test above): the giver owns the cell below the `Place`, the receiver at it, and each settles the kept event of a row only
/// at its own cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cell_owner_evidence_names_the_owner_and_predecessor_at_the_erase_cut() {
    let (database, mut home, mut two) = defined().await;
    let _ = &mut home;
    let handoff = split(&database.home, &mut two, ShardId(3), vec![PlaceRange::Prefixes { start: [0x80, 0, 0, 0], end: Some([0xA0, 0, 0, 0]) }])
        .await.unwrap();
    let placement = database.home.placement();
    let moved = Place::At([0x90, 0, 0, 0]).anchor_cell();
    let at = crate::CellOwnerEvidence::at_cut(&placement, [1; 16], moved, handoff.place).unwrap();
    assert_eq!((at.owner, at.predecessor), (ShardId(3), Some(ShardId(2))), "the receiver owns the moved cell at the Place, its giver just below");
    let below = crate::CellOwnerEvidence::at_cut(&placement, [1; 16], moved, Version(handoff.place.0 - 1)).unwrap();
    assert_eq!((below.owner, below.predecessor), (ShardId(2), None), "below the Place the giver is the retained owner");
    let home_cell = crate::CellOwnerEvidence::at_cut(&placement, [1; 16], rtdb_value::cell::Cell::Home, handoff.place).unwrap();
    assert_eq!((home_cell.owner, home_cell.predecessor), (ShardId::HOME, None), "home owns Cell::Home at every cut");
}

/// R44, R52, R53: an inherited kept event settles once, at the owner of its cell only (unrun; the head fixture is a guess following
/// `an_owner_admitted_under_the_committed_mask_keeps_its_own_masks`).
#[tokio::test]
async fn an_inherited_kept_event_settles_once_and_only_at_the_owner_of_its_cell() {
    use crate::{CellOwnerEvidence, InheritedSettlement, settle_inherited};
    use rtdb_index::kept_total::KeptEvent;

    let (_database, _home, two) = defined().await;
    let table = placed().table_ref();
    let meta = two.head().meta.clone();
    let generation = meta.table(&table).expect("the placed table is defined").generation;
    let evidence = CellOwnerEvidence { database: [1; 16], at: Version(9), owner: ShardId(2), predecessor: Some(ShardId(1)) };
    let ended = KeptEvent {
        database: [1; 16], ended_at: 9, owner: 2, table, generation, projection: [7; 32], place: b"eu".to_vec(), row: [5; 16],
        version: (100, 8, 3), deadline: None,
    };
    let foreign = settle_inherited(&meta, ShardId(1), &evidence, &ended, Timestamp(100), Timestamp::MIN).unwrap();
    assert!(matches!(foreign, InheritedSettlement::Foreign { owner: ShardId(2) }), "the giver never counts what the receiver owns");
    let InheritedSettlement::Settled(settled) = settle_inherited(&meta, ShardId(2), &evidence, &ended, Timestamp(100), Timestamp::MIN).unwrap()
        else { panic!("the owner settles the event") };
    assert!(settled.kept_event_settled(&ended));
    let again = settle_inherited(&settled, ShardId(2), &evidence, &ended, Timestamp(100), Timestamp::MIN).unwrap();
    assert!(matches!(again, InheritedSettlement::Held), "an event the ledger holds settles nothing again");
}
