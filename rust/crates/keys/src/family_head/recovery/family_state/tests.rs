use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::AtomicI64},
    time::Duration,
};

use keyhome::MemoryKeyBucket;
use rtdb_effects::manual::SharedWall;
use uuid::Uuid;

use super::*;
use crate::{
    StorageDomain,
    family_head::{
        HeadIdentity,
        recovery::{
            RegionalFamilyRead, verify_issuer_interval,
            witness::{RecoveryWitness, WitnessTime, memory::MemoryWitnessTable},
        },
    },
};

const SERVING: &str = "eu-west-1";
const RECOVERY: &str = "eu-west-2";

fn family() -> FamilyAddress {
    FamilyAddress { domain: StorageDomain::new("domain").unwrap(), founder: Uuid::from_u128(7) }
}

fn material(region: &str) -> Arc<RegionalFamilyMaterial> {
    Arc::new(RegionalFamilyMaterial::new(
        RegionalMedium::new(region.into(), Arc::new(MemoryKeyBucket::new(region))).unwrap(),
    ))
}

fn witness(table: &Arc<MemoryWitnessTable>, region: &str) -> Arc<RecoveryWitness> {
    Arc::new(RecoveryWitness::new(
        table.replica(region),
        WitnessTime::new(SharedWall::over(Arc::new(AtomicI64::new(100))), Duration::ZERO),
    ))
}

/// The family erase closing the one unit `label` names.
fn erase(label: &[u8]) -> FamilyEraseEffect {
    FamilyEraseEffect {
        t_e: Timestamp(10), erase_by: Timestamp(20), inflight_micros: 5, units: BTreeSet::from([Sha256::digest(label).into()]),
    }
}

/// The closure of `erase(label)` linked after `before`, unchecked, so a case can build one that does not advance.
fn closure(before: IssuerMark, position: u64, label: &[u8]) -> FamilyClosure {
    let effect = erase(label).encode().unwrap();
    FamilyClosure { link: ClosureLink { before, position, effect: Sha256::digest(&effect).into() }, effect }
}

fn origin(issuer: u128) -> IssuerMark {
    IssuerMark { issuer: Uuid::from_u128(issuer), position: 0, chain: [0; 32] }
}

#[test]
fn a_family_state_round_trips_canonically_and_its_root_names_its_exact_bytes() {
    let first = closure(origin(1), 3, b"erase a");
    let second = closure(first.link.after().unwrap(), 5, b"erase b");
    let other = closure(origin(2), 1, b"erase c");
    let state = FamilyState::successor(&FamilyState::genesis(), vec![second.clone(), other, first.clone()], vec![[9; 32], [4; 32]])
        .unwrap();
    assert_eq!(state.retired_effects, vec![[4; 32], [9; 32]]);
    assert_eq!(state.issuer_marks.len(), 2);
    assert_eq!(state.issuer_marks[0], second.link.after().unwrap());
    let bytes = state.encode().unwrap();
    assert_eq!(FamilyState::decode(&bytes).unwrap(), state);
    assert_eq!(state.root().unwrap(), FamilyState::root_of(&bytes));
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(FamilyState::decode(&trailing).is_err());
    assert_ne!(FamilyState::genesis().root().unwrap(), state.root().unwrap());
}

#[test]
fn a_successor_refuses_a_closure_that_skips_or_replaces_its_issuers_committed_mark() {
    let first = closure(origin(1), 3, b"erase a");
    let state = FamilyState::successor(&FamilyState::genesis(), vec![first.clone()], vec![]).unwrap();
    assert!(FamilyState::successor(&state, vec![closure(origin(1), 4, b"erase b")], vec![]).is_err(),
        "a closure from the origin after the issuer has closed");
    let mut forged = closure(first.link.after().unwrap(), 4, b"erase b");
    forged.effect = b"other".to_vec();
    assert!(FamilyState::successor(&state, vec![forged], vec![]).is_err(), "bytes disagreeing with the link digest");
    assert!(FamilyState::successor(&state, vec![closure(first.link.after().unwrap(), 3, b"erase b")], vec![]).is_err(),
        "a closure that does not advance its issuer");
}

#[test]
fn a_family_erase_effect_round_trips_canonically_and_refuses_an_empty_or_unordered_one() {
    let effect = FamilyEraseEffect { units: BTreeSet::from([[1; 32], [2; 32]]), ..erase(b"a") };
    let bytes = effect.encode().unwrap();
    assert_eq!(FamilyEraseEffect::decode(&bytes).unwrap(), effect);
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(FamilyEraseEffect::decode(&trailing).is_err());

    for refused in [
        FamilyEraseEffect { units: BTreeSet::new(), ..erase(b"a") },
        FamilyEraseEffect { t_e: Timestamp::MIN, ..erase(b"a") },
        FamilyEraseEffect { erase_by: Timestamp(9), ..erase(b"a") },
        FamilyEraseEffect { inflight_micros: 0, ..erase(b"a") },
    ] {
        assert!(refused.encode().is_err(), "{refused:?}");
    }

    // The same units in descending order are another encoding of the same set, and are refused.
    let mut out = Encoder::new(Vec::new());
    out.array(5).unwrap().str(ERASE_EFFECT_DOMAIN).unwrap().i64(10).unwrap().i64(20).unwrap().u64(5).unwrap()
        .array(2).unwrap().bytes(&[2; 32]).unwrap().bytes(&[1; 32]).unwrap();
    assert!(FamilyEraseEffect::decode(&out.into_writer()).is_err());
}

#[test]
fn a_closure_carries_only_a_family_erase_and_its_digest_names_exactly_those_bytes() {
    let closure = FamilyClosure::erase(origin(1), 3, &erase(b"a")).unwrap();
    assert_eq!(closure.link.effect, <[u8; 32]>::from(Sha256::digest(&closure.effect)));
    assert_eq!(FamilyClosure::decode(&closure.encode().unwrap()).unwrap(), closure);
    let opaque = FamilyClosure {
        link: ClosureLink { before: origin(1), position: 3, effect: Sha256::digest(b"opaque").into() },
        effect: b"opaque".to_vec(),
    };
    assert!(FamilyState::successor(&FamilyState::genesis(), vec![opaque], vec![]).is_err(),
        "an effect that is no family erase has no production format");
}

#[tokio::test]
async fn family_heads_found_once_and_advance_through_the_witness_with_material_in_both_regions() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, "eu-central-1"]);
    let (serving, recovery) = (material(SERVING), material(RECOVERY));
    let heads = FamilyHeads::new(witness(&table, SERVING), serving.clone(), recovery.clone()).unwrap();
    let family = family();

    let (_, founded) = heads.founded(&family).await.unwrap();
    assert_eq!(founded.identity().revision, 1);
    assert_eq!(heads.founded(&family).await.unwrap().1, founded, "a second founding adopts the committed head");
    assert_eq!(heads.committed_state(&founded).await.unwrap(), FamilyState::genesis());

    let first = closure(origin(1), 3, b"erase a");
    let second = closure(first.link.after().unwrap(), 6, b"erase b");
    let outcome = heads.advance(&family, [5; 32], vec![first.clone()], vec![[1; 32]]).await.unwrap();
    let AdvanceOutcome::Committed(revision_two) = outcome else { panic!("the advance must commit") };
    let AdvanceOutcome::Committed(revision_three) = heads.advance(&family, [6; 32], vec![second.clone()], vec![]).await.unwrap()
    else { panic!("the advance must commit") };
    assert_eq!((revision_two.revision, revision_three.revision), (2, 3));

    // A caller that never read the outcome asks again, after a later revision too. Nothing new is committed.
    assert_eq!(heads.advance(&family, [5; 32], vec![first.clone()], vec![[1; 32]]).await.unwrap(), AdvanceOutcome::Committed(revision_two));
    assert_eq!(heads.advance(&family, [6; 32], vec![second.clone()], vec![]).await.unwrap(), AdvanceOutcome::Committed(revision_three));
    for (operation, retired) in [([9; 32], vec![[1; 32]]), ([5; 32], vec![])] {
        assert!(heads.advance(&family, operation, vec![first.clone()], retired).await.is_err(), "another advance over a closed position");
    }

    // The partner region alone opens the committed chain, its state and the closure interval.
    let partner = RegionalFamilyRead::new(family.clone(), witness(&table, RECOVERY), recovery.clone());
    let chain = partner.recovery_chain(revision_two).await.unwrap();
    assert_eq!(chain.iter().map(|header| header.identity()).collect::<Vec<HeadIdentity>>(), vec![revision_two, revision_three]);
    let state = recovery.state(&family, chain[1].state_root()).await.unwrap().recovery_state();
    let target = state.issuer_marks[&Uuid::from_u128(1)];
    assert_eq!(target, second.link.after().unwrap());
    let interval = recovery.closure_interval(origin(1), target).await.unwrap();
    assert_eq!(interval.iter().map(|replay| replay.effect.clone()).collect::<Vec<_>>(), vec![first.effect.clone(), second.effect.clone()]);
    assert_eq!(FamilyEraseEffect::decode(&interval[1].effect).unwrap(), erase(b"erase b"));
    verify_issuer_interval(origin(1), target, &interval.iter().map(|replay| replay.link).collect::<Vec<_>>()).unwrap();
    assert_eq!(recovery.closure_interval(first.link.after().unwrap(), target).await.unwrap().len(), 1);
    assert!(recovery.closure_interval(origin(2), target).await.is_err());
    assert_eq!(recovery.state(&family, chain[0].state_root()).await.unwrap().retired_effects, vec![[1; 32]]);
}

#[tokio::test]
async fn an_advance_without_closures_answers_the_revision_of_its_operation() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, "eu-central-1"]);
    let heads = FamilyHeads::new(witness(&table, SERVING), material(SERVING), material(RECOVERY)).unwrap();
    let family = family();
    let retire = async |operation: u8, retired: Vec<[u8; 32]>| match heads.advance(&family, [operation; 32], vec![], retired).await.unwrap() {
        AdvanceOutcome::Committed(head) => head.revision,
        AdvanceOutcome::Superseded { winner } => panic!("superseded by {winner:?}"),
    };
    assert_eq!(retire(5, vec![[1; 32], [2; 32]]).await, 2);
    assert_eq!(retire(6, vec![]).await, 3);
    assert_eq!(retire(5, vec![[2; 32], [1; 32]]).await, 2);
    assert_eq!(retire(6, vec![]).await, 3);
    assert_eq!(retire(5, vec![[1; 32]]).await, 4, "other effects are another advance");
}

#[tokio::test]
async fn regional_material_refuses_a_header_whose_state_was_never_staged_or_was_replaced() {
    let region = material(SERVING);
    let family = family();
    let header = FamilyHeader::successor(family.clone(), None, [1; 32], [2; 32]).unwrap();
    assert!(region.prepare(&header).await.is_err(), "a header cannot name an unstaged state");

    let root = region.stage(&family, &FamilyState::genesis()).await.unwrap();
    let header = FamilyHeader::successor(family.clone(), None, [1; 32], root).unwrap();
    region.prepare(&header).await.unwrap();
    region.prepare(&header).await.unwrap();
    assert_eq!(region.read_header(&family, header.identity()).await.unwrap(), header.encode());
    let other = FamilyAddress { founder: Uuid::from_u128(8), ..family };
    assert!(region.read_header(&other, header.identity()).await.is_err());
}
