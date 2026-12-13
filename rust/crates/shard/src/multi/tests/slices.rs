//! Slices inside a place (SHARD-v2 R57 §7): a split gives part of a place to a receiver by cell range, the giver keeps the
//! rest and goes on serving it, a crash at any step of the handoff resumes, and a merge gives the cells back.
//!
//! UNRUN, with guessed fixtures (no builds, SHARD-v2 lane rule): the split point is the middle of the coordinates of one place
//! `far` lies at in shard 2's quarter, and the rows are those whose coordinate falls on each side.

use crate::HeadPlacement as _;
use rtdb_tx::typed::placer::declared_cell;
use rtdb_typed::submit as adapter;

use super::{
    expiring::{applied, judged, typed},
    placed::{anchored, class, definition, name_in, placed, put, put_with, written_at},
    topology::{ROOMY, own_log_of, parts},
    *,
};
use crate::is_moved;

/// The first coordinate of the upper half of a place.
const MIDDLE: u32 = 0x8000_0000;

/// Shard 2 owns the quarter from `0x80`, home the rest, each reading the others, with the placed table defined.
async fn quarter_owner() -> (Database, Arc<super::executor::Registry>, ShardWriter, ShardWriter) {
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
    let registry = Arc::new(super::executor::Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    registry.join(&mut home);
    home.catch_up().await.unwrap();
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(definition())]);
    assert!(applied(&judged(&mut home, define).await));
    let mut two = database.writer(ShardId(2), 1).await;
    registry.join(&mut two);
    two.catch_up().await.unwrap();
    (database, registry, home, two)
}

/// The cell range of the upper half of the place `place` lies at.
fn upper_half(place: Place) -> PlaceRange {
    let Place::At(prefix) = place else { panic!("a placed place") };
    let first = u64::from(u32::from_be_bytes(prefix)) << 32;
    PlaceRange::Cells { start: (first | u64::from(MIDDLE)).to_be_bytes(), end: Some((first + (1 << 32)).to_be_bytes()) }
}

/// A row id of `place` whose coordinate lies in the upper (`true`) or lower half, the `nth` of them.
fn id_in_half(head: &HeadState, place: &[u8], upper: bool, nth: usize) -> Vec<u8> {
    (0u32..).map(|number| format!("row-{number}").into_bytes())
        .filter(|id| declared_cell(head, &placed().table_ref(), &rtdb_value::place::row_key(place, id)).coordinate().is_some_and(|coordinate| (coordinate >= MIDDLE) == upper))
        .nth(nth).expect("half the ids lie in each half")
}

fn place_in_head(writer: &ShardWriter, name: &[u8]) -> Place {
    rtdb_tx::typed::placer::place_in(writer.head().snapshot().lineage_keys(), &class(), name)
}

/// Splits the upper half of `far`'s place off shard 2 to shard 3, appending the `Place`, and builds shard 3's writer.
async fn split_upper(
    database: &Database, registry: &Arc<super::executor::Registry>, two: &mut ShardWriter, far: &[u8],
) -> (Handoff, ShardWriter) {
    let place = place_in_head(two, far);
    let handoff = split(&database.home, two, ShardId(3), vec![upper_half(place)]).await.unwrap();
    let mut three = ShardWriter::new(parts(database, ShardId(3), 1).await).unwrap();
    registry.join(&mut three);
    (handoff, three)
}

/// Split half a place, then write on both sides: the giver serves its half and answers `Moved` for the other, the receiver
/// adopts the tail and serves the half it was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn half_a_place_split_off_is_served_by_its_receiver_and_the_other_half_stays_with_the_giver() {
    let (database, registry, _home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let (low, high) = (id_in_half(two.head(), &far, false, 0), id_in_half(two.head(), &far, true, 0));
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, &low), put(&far, &high)]));
    assert!(applied(&judged(&mut two, request).await), "before the split one owner decides both halves");

    let (handoff, mut three) = split_upper(&database, &registry, &mut two, &far).await;
    assert_eq!(two.head().meta.shard_placement().owners(place_in_head(&two, &far)).len(), 2, "the place is cut in two slices");
    let giver_log = own_log_of(&database, ShardId(2)).await;
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    three.catch_up().await.unwrap();
    assert!(written_at(&three, &far, &high).await, "the receiver holds the row of the half it was given");
    assert!(!written_at(&three, &far, &low).await, "and none of the half the giver kept");

    let kept = anchored(&two, typed(&two, 3, Vec::new(), vec![put(&far, &id_in_half(two.head(), &far, false, 1))]));
    assert!(applied(&judged(&mut two, kept).await), "the giver goes on serving the half it kept");
    let moved = typed(&two, 4, Vec::new(), vec![put(&far, &id_in_half(two.head(), &far, true, 1))]);
    let error = two.run(std::slice::from_ref(&moved)).await.remove(0).unwrap_err();
    assert!(is_moved(&error), "the giver answers Moved for the half it gave: {error:?}");
    let served = anchored(&three, typed(&three, 5, Vec::new(), vec![put(&far, &id_in_half(two.head(), &far, true, 2))]));
    assert!(applied(&judged(&mut three, served).await), "the receiver serves the half it was given");
}

/// A crash at each step of the handoff resumes (every step is idempotent, keyed by the `Place`'s version): the `Place` alone
/// (a receiver built after a restart adopts it), the slots carried and no `Adopted`, and the `Adopted` itself repeated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_at_each_step_of_a_range_filtered_handoff_resumes() {
    let (database, registry, _home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let high = id_in_half(two.head(), &far, true, 0);
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put(&far, &high)]));
    assert!(applied(&judged(&mut two, request).await));

    let (handoff, three) = split_upper(&database, &registry, &mut two, &far).await;
    let again = appended_split(two.head().meta.shard_placement(), ShardId(2), ShardId(3), &handoff.places).expect("the Place is in the map");
    assert_eq!(again.place, handoff.place, "a split asked again after a lost reply answers the Place it appended");

    // Crash after the Place: the first receiver is lost, and a fresh one built from the empty head adopts.
    drop(three);
    let mut three = ShardWriter::new(parts(&database, ShardId(3), 1).await).unwrap();
    registry.join(&mut three);
    let giver_log = own_log_of(&database, ShardId(2)).await;
    // Crash after the slots were carried and before the Adopted: carrying again changes nothing.
    three.carry_slots(giver_log.as_ref(), handoff.place, &handoff.places).await.unwrap();
    three.carry_slots(giver_log.as_ref(), handoff.place, &handoff.places).await.unwrap();
    let adopted = adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    // Crash after the Adopted: a repeat appends nothing.
    assert_eq!(adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None).await.unwrap(), None);
    assert!(adopted.through > handoff.place);
    three.catch_up().await.unwrap();
    assert!(written_at(&three, &far, &high).await);
}

/// A merge of the cells back is the same protocol reversed: the receiver gives its slice back to its neighbour, which adopts
/// the tail and serves the whole place again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slice_given_back_to_its_neighbour_makes_the_place_whole_again() {
    let (database, registry, _home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let (handoff, mut three) = split_upper(&database, &registry, &mut two, &far).await;
    let giver_log = own_log_of(&database, ShardId(2)).await;
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None).await.unwrap().unwrap();
    three.catch_up().await.unwrap();
    let high = id_in_half(two.head(), &far, true, 0);
    let request = anchored(&three, typed(&three, 2, Vec::new(), vec![put(&far, &high)]));
    assert!(applied(&judged(&mut three, request).await), "the receiver writes its slice");

    let back = give_back(&database.home, &mut three, &mut two).await.unwrap();
    let three_log = own_log_of(&database, ShardId(3)).await;
    adopt_own(&database.home, database.log.as_ref(), three_log.as_ref(), three.head(), &back, &mut two, Version(0), ROOMY, None).await.unwrap();
    two.catch_up().await.unwrap();
    let placement = two.head().meta.shard_placement().clone();
    assert!(!placement.is_split(place_in_head(&two, &far)), "adjacent cells of one owner are one slice again");
    assert!(written_at(&two, &far, &high).await, "the neighbour holds the row written on the slice while it was away");
    let request = anchored(&two, typed(&two, 3, Vec::new(), vec![put(&far, &id_in_half(two.head(), &far, true, 1))]));
    assert!(applied(&judged(&mut two, request).await), "the whole place is served by one owner again");
}

/// An erase over a moved row: the erase is a global record every owner folds, so the row the receiver holds is erased there,
/// and the giver's half is erased by the giver.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_erase_reaches_a_row_that_moved_to_the_receiver_of_a_slice() {
    let (database, registry, mut home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let (low, high) = (id_in_half(two.head(), &far, false, 0), id_in_half(two.head(), &far, true, 0));
    let request = anchored(&two, typed(&two, 2, Vec::new(), vec![put_with(&far, &low, &[b"u1"], None), put_with(&far, &high, &[b"u1"], None)]));
    assert!(applied(&judged(&mut two, request).await));
    let (handoff, mut three) = split_upper(&database, &registry, &mut two, &far).await;
    let giver_log = own_log_of(&database, ShardId(2)).await;
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None).await.unwrap().unwrap();
    three.catch_up().await.unwrap();
    assert!(written_at(&three, &far, &high).await && written_at(&two, &far, &low).await);

    let erase = typed(&home, 3, Vec::new(), vec![adapter::Mutation::Erase(adapter::EraseUnits { units: [b"u1".to_vec()].into(), permit: [1; 32], hold: None })]);
    assert!(applied(&judged(&mut home, erase).await), "home decides the erase, a global record");
    two.catch_up().await.unwrap();
    three.catch_up().await.unwrap();
    assert!(!written_at(&three, &far, &high).await, "the receiver erased the row that moved to it");
    assert!(!written_at(&two, &far, &low).await, "the giver erased the row it kept");
}

/// Runs `work` on a coordinator while `participant` catches up beside it, so the participant acknowledges the `Xact`'s hold
/// (SHARD-v2 §4 X1) and folds its copy, as its running lane would.
async fn beside<T>(participant: &mut ShardWriter, work: impl std::future::Future<Output = T>) -> T {
    let mut work = std::pin::pin!(work);
    loop {
        tokio::select! {
            done = &mut work => return done,
            () = tokio::time::sleep(std::time::Duration::from_millis(5)) => drop(participant.catch_up().await),
        }
    }
}

/// A router of a place several shards own (SHARD-v2 R57 §3) is per (table, place, owner): its stage and its activation are each
/// one `Xact` over every owner of the place, so both owners hold the same generation, activated at the same version, and each
/// owner's calibration pass is due for its own copy. GUESSED fixture (unrun): the router's scope is the placed table at `far`,
/// which the default placer locates at the split place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_router_of_a_split_place_is_staged_and_activated_on_every_owner_by_one_xact() {
    use rtdb_index::generation::{Coverage, RouterGenerationId, RouterGenerationState, RouterScope};
    use rtdb_tx::typed::routers::{RouterChange, RouterCommit, RouterTraining};

    let (database, registry, _home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let (handoff, mut three) = split_upper(&database, &registry, &mut two, &far).await;
    let giver_log = own_log_of(&database, ShardId(2)).await;
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    three.catch_up().await.unwrap();

    let scope = RouterScope { table: placed().table_ref(), projection: [1; 32], table_generation: 0, place: far.clone() };
    let stage = RouterChange::Stage { scope: scope.clone(), training: RouterTraining { model: vec![1], units: Default::default() } };
    let planned = two.plan_routers().await.unwrap();
    let request = RouterCommit { basis: two.router_basis(), change: stage };
    let staged = beside(&mut three, two.commit_router(planned, request)).await.unwrap();
    let id = RouterGenerationId { scope, staged_at: Version(staged.basis.position()) };
    let planned = two.plan_routers().await.unwrap();
    let request = RouterCommit { basis: two.router_basis(), change: RouterChange::Activate { id: id.clone(), coverage: Coverage { segments: 0, built: 0 } } };
    let activated = beside(&mut three, two.commit_router(planned, request)).await.unwrap();
    three.catch_up().await.unwrap();

    let active = RouterGenerationState::Active { activated_at: Version(activated.basis.position()) };
    for owner in [&mut two, &mut three] {
        let held = owner.held_router_generations().await.unwrap();
        assert_eq!(held.iter().map(|(generation, _)| (generation.id().clone(), generation.state())).collect::<Vec<_>>(), [(id.clone(), active)],
            "shard {} holds the generation, activated at the one version of the Xact", owner.shard().0);
    }
    assert!(two.calibration_due() && three.calibration_due(), "each owner calibrates its own copy of the activated generation");
    let xacts = database.own_frames(ShardId(2)).into_iter()
        .filter(|(_, frame)| matches!(frame.record, Record::Shard(ShardRecord::Xact { outcome: rtdb_shard_proof::record::XactOutcome::Commit, .. })))
        .count();
    assert_eq!(xacts, 2, "the stage and the activation are each one committed Xact the coordinator appended");
}

/// A read at a cut between a cell handoff's `Place` and its `Adopted` would sum a receiver that does not yet hold the partials the
/// giver moved (SHARD-v2 R57 §3.1): it waits, bounded by the reader's patience, then refuses retryably, and is answered once the
/// receiver adopts. A cut below the `Place` waits for nothing. GUESS (unrun): the receiver's catch-up folds the `Place` and marks
/// the handoff pending before it adopts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_between_a_cell_handoff_and_its_adopted_is_refused_after_the_bounded_wait() {
    let (database, registry, _home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let (handoff, mut three) = split_upper(&database, &registry, &mut two, &far).await;
    three.catch_up().await.unwrap();
    let reader = three.reader().with_patience(std::time::Duration::from_millis(50));
    let refused = reader.await_adopted(handoff.place).await.unwrap_err();
    assert_eq!(refused.code, rtdb_writer::errors::INCOMPLETE, "the bounded wait ends in a retryable refusal, never a hang");
    reader.await_adopted(Version(handoff.place.0 - 1)).await.unwrap();

    let giver_log = own_log_of(&database, ShardId(2)).await;
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    reader.await_adopted(handoff.place).await.unwrap();
}

#[tokio::test]
async fn exact_point_footprint_excludes_the_other_half_of_the_same_place() {
    let (database, registry, _home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let place = place_in_head(&two, &far);
    let (handoff, _three) = split_upper(&database, &registry, &mut two, &far).await;
    let reads = super::reads::reads_of(&database, [two.reader()]);
    let low = rtdb_value::cell::Cell::in_place(place, MIDDLE - 1).number().unwrap();
    let high = rtdb_value::cell::Cell::in_place(place, MIDDLE).number().unwrap();
    assert_eq!(
        reads.owners_of_footprint(&Default::default(), &[low].into(), handoff.place).unwrap(),
        std::collections::BTreeSet::from([ShardId::HOME, ShardId(2)]),
    );
    assert_eq!(
        reads.owners_of_footprint(&Default::default(), &[high].into(), handoff.place).unwrap(),
        std::collections::BTreeSet::from([ShardId::HOME, ShardId(3)]),
    );
    assert_eq!(
        reads.owners_of_footprint(&[place].into(), &Default::default(), handoff.place).unwrap(),
        std::collections::BTreeSet::from([ShardId::HOME, ShardId(2), ShardId(3)]),
    );
}

#[tokio::test]
async fn exact_point_footprint_pins_without_the_sibling_reader_even_at_its_commit() {
    use std::collections::BTreeSet;

    let (database, registry, mut home, mut two) = quarter_owner().await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let far = name_in(&keys, 0x80);
    let id = id_in_half(two.head(), &far, false, 0);
    let cell = declared_cell(two.head(), &placed().table_ref(), &rtdb_value::place::row_key(&far, &id)).number().unwrap();
    let (handoff, mut three) = split_upper(&database, &registry, &mut two, &far).await;
    let giver_log = own_log_of(&database, ShardId(2)).await;
    adopt_own(&database.home, database.log.as_ref(), giver_log.as_ref(), two.head(), &handoff, &mut three, Version(0), ROOMY, None)
        .await.unwrap().unwrap();
    three.catch_up().await.unwrap();

    let local = anchored(&two, typed(&two, 20, Vec::new(), vec![put(&far, &id)]));
    assert!(applied(&judged(&mut two, local).await));
    let local_at = two.head().cut().basis.version();
    let remote = anchored(&three, typed(&three, 21, Vec::new(), vec![put(&far, &id_in_half(two.head(), &far, true, 0))]));
    assert!(applied(&judged(&mut three, remote).await));
    let sibling_at = three.head().cut().basis.version();
    assert!(sibling_at > local_at);
    drop(three);
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();

    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    let source = crate::SectionSource::new(buffers, rtdb_budget::memory::MemoryBudget::new(1 << 24));
    let reads = super::reads::reads_of(&database, [home.reader(), two.reader()]);
    for at in [local_at, sibling_at] {
        let owners = reads.owners_of_footprint(&BTreeSet::new(), &BTreeSet::from([cell]), at).unwrap();
        let held = reads.pin_point_cut(&owners, at, &source).await.unwrap();
        assert_eq!(held.shards().collect::<Vec<_>>(), [ShardId::HOME, ShardId(2)]);
        assert_eq!(Some(held.time(&source).await.unwrap()), database.home.cut_time(at));
    }
}
