//! Bijection round 54, R71 and R72, on four owners (SHARD-v2 §4, §5.1 K5, R56).
//!
//! - **R71.** One scoped `Xact` carries every leg kind at once: a placed write on its coordinator and one on another owner,
//!   each guarded on its own owner's place (a seat's head row), an owner it only guards, and the family erase of a unit whose
//!   family lies at a fourth owner. It commits or refuses as one, and every participant, the guard-only owner included (K5),
//!   copies it.
//! - **R72.** A single-owner submission whose guard reads another owner's place is decided on its own stream, reading that
//!   owner at its predecessor (X2): it sees a row committed below its version, and opens no `Xact`, so the guarded owner is
//!   neither held nor copied.
//!
//! UNRUN, guessed fixture: home keeps the quarter from `0x00`, shards 1, 2 and 3 own the quarters from `0x40`, `0x80` and
//! `0xC0` (`placed::name_in` picks a logical place in each); a typed `Erase` beside puts in one submission is assumed
//! admitted by the typed judge, as §5.1 states; a failed `Absent` guard is assumed to answer an unrecorded refusal.

use std::time::Duration;

use rtdb_format::log_record::shard::XactOutcome;
use rtdb_typed::{filter::{Predicate, ValidSelect}, submit as adapter};

use super::{
    executor::{Registry, cross_frames, streams_of},
    expiring::{applied, judged, typed},
    placed::{anchored, definition, name_in, placed, put, put_with, unit_anchored_at, written_at},
    *,
};

/// Home and shards 1, 2 and 3, each owning one quarter of the places, each writer reading the others, with the placed table
/// defined at home and folded everywhere. A placed database scopes its erases from its first `Place` (§5.1 K1).
async fn four_owners() -> (Database, Vec<ShardWriter>) {
    let database = Database::new();
    for (shard, first) in [(1, 0x40), (2, 0x80), (3, 0xC0)] {
        database.home.place(vec![quarter(first)], ShardId(shard), 1).await.unwrap();
    }
    let registry = Arc::new(Registry::default());
    let mut writers = Vec::new();
    for shard in 0..4 {
        let epoch = if shard == 0 { HOME_EPOCH.0 } else { 1 };
        let mut writer = database.writer(ShardId(shard), epoch).await;
        registry.join(&mut writer);
        writer.catch_up().await.unwrap();
        writers.push(writer);
    }
    let define = typed(&writers[0], 1, Vec::new(), vec![adapter::Mutation::Define(definition())]);
    assert!(applied(&judged(&mut writers[0], define).await), "home decides the definition");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
        assert!(writer.head().meta.shard_placement().scopes_erasure(), "a placed database scopes its erases");
    }
    (database, writers)
}

/// The logical places of the four quarters: home's, then shard 1's, 2's and 3's.
fn places(writer: &ShardWriter) -> [Vec<u8>; 4] {
    let keys = writer.head().snapshot().lineage_keys();
    [name_in(keys, 0x00), name_in(keys, 0x40), name_in(keys, 0x80), name_in(keys, 0xC0)]
}

/// A guard that no row of the placed table lies at `place`: a seat's head row, or a revocation, read where it lies.
fn absent_at(place: &[u8]) -> adapter::Guard {
    adapter::Guard::Absent { predicate: Predicate {
        table: placed(), places: [place.to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
    } }
}

fn erase(unit: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Erase(adapter::EraseUnits { units: [unit.to_vec()].into(), permit: [1; 32], hold: None })
}

/// The version and outcome of the scoped erase of `digest`: the one `Xact` that carries a scope naming it.
fn scoped_xact(database: &Database, digest: rtdb_value::unit_digest::UnitAnchorKey) -> (u64, XactOutcome) {
    cross_frames(database).into_iter().find_map(|(_, _, record)| match record {
        ShardRecord::Xact { v, outcome, scoped: Some(scope), .. } if scope.units == vec![digest] => Some((v, outcome)),
        _ => None,
    }).expect("the scoped erase's Xact")
}

/// A unit anchored at home whose family is home's place `low` (K3: home writes it there first), and its digest.
async fn family_at_home(writers: &mut [ShardWriter], low: &[u8]) -> (Vec<u8>, rtdb_value::unit_digest::UnitAnchorKey) {
    let unit = unit_anchored_at(&writers[0], ShardId::HOME);
    let seed = anchored(&writers[0], typed(&writers[0], 2, Vec::new(), vec![put_with(low, b"r0", &[&unit], None)]));
    assert!(applied(&judged(&mut writers[0], seed).await), "home registers the unit at its own place");
    for writer in writers.iter_mut() {
        writer.catch_up().await.unwrap();
    }
    let digest = rtdb_value::unit_digest::UnitAnchorKey::of(&unit).unwrap();
    (unit, digest)
}

/// R71: shard 1 coordinates (its place is the least the submission writes), shard 2 is a guarded write leg, shard 3 is only
/// guarded, and home holds the unit's family. The erase and both writes commit at one version; every participant, shard 3
/// included (K5), copies the one `Xact`; the unit is closed at its anchor and every participant folded the closure.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r71_a_scoped_erase_beside_guarded_writes_on_two_owners_and_a_guard_only_owner_is_one_xact() {
    let (database, mut writers) = four_owners().await;
    let [low, one, two, three] = places(&writers[0]);
    let (unit, digest) = family_at_home(&mut writers, &low).await;

    let request = anchored(&writers[1], typed(&writers[1], 3, vec![absent_at(&one), absent_at(&two), absent_at(&three)],
        vec![put(&one, b"r1"), put(&two, b"r2"), erase(&unit)]));
    let ShardRequest::Plain(transact) = &request else { panic!("a plain request") };
    assert_eq!(writers[1].head().meta.shard_placement().owner(transact.anchor.anchor_cell()).shard, ShardId(1),
        "an erase beside placed writes is no global: the owner of its least place coordinates it");
    let evidence = judged(&mut writers[1], request).await;
    assert!(applied(&evidence), "every leg commits at one version: {evidence:?}");
    assert!(database.home.uncommitted_globals().is_empty(), "the erase gates no grant");

    let (v, outcome) = scoped_xact(&database, digest);
    assert!(matches!(outcome, XactOutcome::Commit));
    assert_eq!(streams_of(&database, v), (vec![1], vec![0, 2, 3], Vec::new()),
        "the coordinator's Xact, copied by the family's owner, the write leg and the guard-only owner");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(written_at(&writers[1], &one, b"r1").await && written_at(&writers[2], &two, b"r2").await, "both writes landed");
    assert!(writers[0].head().meta.shard_placement().unit_scopes().anchor(&digest).is_some_and(|anchor| anchor.closed.is_some()),
        "the anchor's owner closed the unit");
    for writer in &writers[1..] {
        assert!(writer.head().meta.shard_placement().is_unit_erased(&digest.digest().0), "shard {:?} folded the closure at v", writer.shard());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scoped_erase_span_holds_owners_outside_its_family_and_writes() {
    let (database, mut writers) = four_owners().await;
    let [low, one, _, _] = places(&writers[0]);
    let (unit, digest) = family_at_home(&mut writers, &low).await;
    let turn = database.home.admit_span(super::expiring::PRINCIPAL).await.unwrap();
    let mut request = anchored(&writers[1], typed(&writers[1], 6, Vec::new(), vec![
        put(&one, b"span-erase"), erase(&unit),
    ]));
    request.admit_span(turn.grant());

    assert!(applied(&judged(&mut writers[1], request).await));
    let (v, outcome) = scoped_xact(&database, digest);
    assert!(matches!(outcome, XactOutcome::Commit));
    assert_eq!(streams_of(&database, v), (vec![1], vec![0, 2, 3], Vec::new()));
}

/// R71, X3/X7: the guard on shard 2's seat row fails, so the whole transaction is one `Refuse`: no write lands on any owner,
/// the unit stays open at its anchor, and every participant still copies the `Refuse`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r71_a_failed_seat_guard_refuses_every_leg_and_the_erase_together() {
    let (database, mut writers) = four_owners().await;
    let [low, one, two, three] = places(&writers[0]);
    let (unit, digest) = family_at_home(&mut writers, &low).await;
    let seat = anchored(&writers[2], typed(&writers[2], 4, Vec::new(), vec![put(&two, b"seat")]));
    assert!(applied(&judged(&mut writers[2], seat).await), "shard 2's seat row moved");
    writers[1].catch_up().await.unwrap();

    let request = anchored(&writers[1], typed(&writers[1], 5, vec![absent_at(&one), absent_at(&two), absent_at(&three)],
        vec![put(&one, b"r1"), put(&two, b"r2"), erase(&unit)]));
    let evidence = judged(&mut writers[1], request).await;
    assert!(!applied(&evidence), "the stale seat guard refuses the transaction: {evidence:?}");

    let (v, outcome) = scoped_xact(&database, digest);
    assert!(matches!(outcome, XactOutcome::Refuse));
    assert_eq!(streams_of(&database, v), (vec![1], vec![0, 2, 3], Vec::new()), "every participant copies the Refuse");
    for writer in &mut writers {
        writer.catch_up().await.unwrap();
    }
    assert!(!written_at(&writers[1], &one, b"r1").await && !written_at(&writers[2], &two, b"r2").await, "no leg landed");
    assert!(writers[0].head().meta.shard_placement().unit_scopes().anchor(&digest).is_none_or(|anchor| anchor.closed.is_none()),
        "the unit stays open");
    assert!(!writers[3].head().meta.shard_placement().is_unit_erased(&digest.digest().0));
}

/// R72: a Check on shard 1 guarded on the absence of a revocation that shard 3 committed earlier reads it at its predecessor
/// and is refused; guarded on an owner holding none, it commits. Neither opens an `Xact` (the guarded owners are read at
/// `v − 1` on their durable prefix, R56), and shard 3, never held, commits its next write at once, above the Check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r72_a_single_owner_submit_guarding_another_owner_s_row_reads_it_at_its_predecessor_without_an_xact() {
    let (database, mut writers) = four_owners().await;
    let [_, one, two, three] = places(&writers[0]);
    let revoke = anchored(&writers[3], typed(&writers[3], 2, Vec::new(), vec![put(&three, b"revoked")]));
    let revoked = writers[3].run(std::slice::from_ref(&revoke)).await.remove(0).expect("the revocation commits");
    assert!(applied(revoked.adapter.as_ref().expect("a typed submission answers its evidence")));
    let before = cross_frames(&database).len();

    let check = anchored(&writers[1], typed(&writers[1], 3, vec![absent_at(&three)], vec![put(&one, b"check")]));
    let refused = judged(&mut writers[1], check).await;
    assert!(!applied(&refused), "a revocation committed below the Check's version is read there: {refused:?}");

    let clear = anchored(&writers[1], typed(&writers[1], 4, vec![absent_at(&two)], vec![put(&one, b"check")]));
    let checked = writers[1].run(std::slice::from_ref(&clear)).await.remove(0).expect("the Check commits");
    assert!(applied(checked.adapter.as_ref().expect("a typed submission answers its evidence")));
    assert!(checked.basis.position() > revoked.basis.position());
    assert_eq!(cross_frames(&database).len(), before, "no Xact: the guarded owners took no hold and owe no copy");

    let next = anchored(&writers[3], typed(&writers[3], 5, Vec::new(), vec![put(&three, b"later")]));
    let later = tokio::time::timeout(Duration::from_secs(5), writers[3].run(std::slice::from_ref(&next))).await
        .expect("the guarded owner was never held").remove(0).expect("its write commits");
    assert!(later.basis.position() > checked.basis.position(), "its later write is ordered after the Check");
}
