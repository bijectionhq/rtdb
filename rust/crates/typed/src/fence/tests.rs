use super::*;
use crate::judge::judge_fence_claims;

const NAMESPACE: FenceNamespace = FenceNamespace([4; 32]);
const LEDGER: DatabaseId = DatabaseId([6; 16]);
const BIRTH: FenceIncarnation = FenceIncarnation {
    database: DatabaseId([7; 16]),
    marker: Version(0),
};

fn lineage(epoch: u32) -> FenceLineage {
    FenceLineage {
        epoch,
        ..FenceLineage::first(LEDGER)
    }
}

fn id(epoch: u32, slot: u32) -> FenceId {
    FenceId {
        namespace: NAMESPACE,
        key: FenceKey {
            lineage: lineage(epoch),
            slot,
        },
    }
}

fn enrollment(lineage: FenceLineage) -> FenceIssuer {
    FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage }
}

fn raise(register: &mut FenceRegister, fence: FenceId, value: u64, at: u64) -> bool {
    register.apply(
        fence.namespace,
        FenceMutation::Raise {
            key: fence.key,
            value: FenceValue::at(value).unwrap(),
        },
        BIRTH,
        Version(at),
    )
}

fn seal(register: &mut FenceRegister, from: u32, to: FenceUpper, at: u64) -> bool {
    register.apply(
        NAMESPACE,
        FenceMutation::Seal(FenceSpan::new(lineage(from), to).unwrap()),
        BIRTH,
        Version(at),
    )
}

#[test]
fn fence_keys_sort_in_big_endian_lineage_then_slot_order() {
    let keys = [id(1, u32::MAX).key, id(2, 0).key, id(256, 1).key];
    assert!(
        keys.windows(2)
            .all(|pair| pair[0].bytes() < pair[1].bytes())
    );
    assert!(
        keys.iter()
            .all(|&key| FenceKey::from_bytes(key.bytes()) == key)
    );
    assert_eq!(FenceValue::at(0), None);
    assert!(FenceValue::Sealed > FenceValue::at(u64::MAX).unwrap());
}

#[test]
fn fence_claim_requires_current_open_enrollment_current_confirmation_and_exact_value() {
    let fence = id(4, 1);
    let claim = FenceClaim {
        fence,
        value: NonZeroU64::new(8).unwrap(),
    };
    let mut register = FenceRegister::default();
    assert!(raise(&mut register, fence, 8, 10));
    let claims = &[claim];
    assert_eq!(
        judge_fence_claims(&register, BIRTH, true, claims),
        Err(FenceRefusal::FencesUnenrolled { fence })
    );

    register.mark_enrolled(NAMESPACE, LEDGER, enrollment(fence.key.lineage)).unwrap();
    assert_eq!(
        judge_fence_claims(&register, BIRTH, true, claims),
        Err(FenceRefusal::FencesUnconfirmed { fence })
    );
    let confirm = FenceMutation::Confirm(fence.key.lineage);
    assert!(register.apply(NAMESPACE, confirm, BIRTH, Version(11)));
    assert!(!register.apply(NAMESPACE, confirm, BIRTH, Version(12)));
    assert_eq!(
        judge_fence_claims(&register, BIRTH, false, claims),
        Err(FenceRefusal::FencesUnenrolled { fence })
    );
    assert_eq!(judge_fence_claims(&register, BIRTH, true, claims), Ok(()));
    let mut switched = register.clone();
    switched.mark_enrolled(NAMESPACE, LEDGER, FenceIssuer {
        generation: NonZeroU64::new(2).unwrap(),
        ..enrollment(lineage(5))
    }).unwrap();
    assert_eq!(
        judge_fence_claims(&switched, BIRTH, true, claims),
        Err(FenceRefusal::FencesUnenrolled { fence })
    );
    assert_eq!(
        judge_fence_claims(
            &register,
            FenceIncarnation {
                marker: Version(12),
                ..BIRTH
            },
            true,
            claims
        ),
        Err(FenceRefusal::FencesUnconfirmed { fence })
    );

    let missing = id(4, 2);
    assert_eq!(
        judge_fence_claims(
            &register,
            BIRTH,
            true,
            &[FenceClaim {
                fence: missing,
                ..claim
            }]
        ),
        Err(FenceRefusal::Fenced {
            fence: missing,
            current: None
        })
    );
    assert!(raise(&mut register, fence, 9, 12));
    assert_eq!(
        judge_fence_claims(&register, BIRTH, true, claims),
        Err(FenceRefusal::Fenced {
            fence,
            current: Some(FenceState {
                fence,
                value: FenceValue::at(9).unwrap(),
                raised_at: Version(12)
            }),
        })
    );
}

#[test]
fn fence_seals_compact_covered_keys_and_keep_receipts_for_retries() {
    let mut register = FenceRegister::default();
    let first = id(1, 0);
    let end = id(3, 0);
    assert!(raise(&mut register, first, 3, 10));
    assert!(raise(&mut register, end, 3, 11));
    assert!(!raise(&mut register, end, 2, 12));
    assert_eq!(register.get(end).unwrap().raised_at, Version(11));
    assert!(seal(&mut register, 1, FenceUpper::To(lineage(3)), 12));
    assert!(!seal(&mut register, 2, FenceUpper::To(lineage(3)), 13));
    assert!(!raise(&mut register, first, 4, 13));
    assert_eq!(
        register
            .entries()
            .map(|state| state.fence)
            .collect::<Vec<_>>(),
        [end]
    );
    assert_eq!(
        register.get(first),
        Some(FenceState {
            fence: first,
            value: FenceValue::Sealed,
            raised_at: Version(12)
        })
    );
    assert!(seal(&mut register, 2, FenceUpper::IdEnd, 14));
    assert_eq!(register.get(first).unwrap().raised_at, Version(12));
    assert_eq!(register.get(id(2, 2)).unwrap().raised_at, Version(12));
    assert_eq!(register.get(end).unwrap().raised_at, Version(14));
    let other = FenceId {
        key: FenceKey {
            lineage: FenceLineage::first(DatabaseId([7; 16])),
            slot: 0,
        },
        ..end
    };
    assert_eq!(register.get(other), None);
    assert_eq!(register.entries().count(), 0);
}

#[test]
fn fence_rc7_joins_values_and_receipt_floors_without_inheriting_admission() {
    let mut head = FenceRegister::default();
    let fence = id(3, 0);
    let later_sealed = id(4, 1);
    assert!(raise(&mut head, fence, 12, 14));
    assert!(seal(&mut head, 4, FenceUpper::IdEnd, 15));
    head.mark_enrolled(NAMESPACE, LEDGER, enrollment(fence.key.lineage)).unwrap();
    assert!(head.apply(
        NAMESPACE,
        FenceMutation::Confirm(lineage(3)),
        BIRTH,
        Version(16)
    ));

    let mut other = FenceRegister::default();
    assert!(raise(&mut other, fence, 11, 17));
    assert!(raise(&mut other, later_sealed, 20, 18));
    let mut child = FenceRegister::default();
    child.join(&head).unwrap();
    child.join(&other).unwrap();
    assert_eq!(child.enrollment(NAMESPACE, LEDGER), Some(enrollment(fence.key.lineage)));
    assert!(!child.confirms(fence, BIRTH));
    assert_eq!(judge_fence_claims(&child, BIRTH, false, &[FenceClaim {
        fence, value: NonZeroU64::new(12).unwrap(),
    }]), Err(FenceRefusal::FencesUnenrolled { fence }));
    assert_eq!(
        child.get(fence),
        Some(FenceState {
            fence,
            value: FenceValue::at(12).unwrap(),
            raised_at: Version(17)
        })
    );
    assert_eq!(
        child.get(later_sealed),
        Some(FenceState {
            fence: later_sealed,
            value: FenceValue::Sealed,
            raised_at: Version(18)
        })
    );
    assert_eq!(child.entries().count(), 1);

    let mut reverse = FenceRegister::default();
    reverse.join(&other).unwrap();
    reverse.join(&head).unwrap();
    assert_eq!(child, reverse);
    head.reset_confirmations();
    assert!(head.is_enrolled(NAMESPACE, LEDGER));
    assert!(!head.confirms(fence, BIRTH));
}

#[test]
fn a_seal_of_a_retired_range_still_requires_the_current_issuer() {
    let previous = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(1).unwrap(),
        lineage: lineage(2),
    };
    let current = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(2).unwrap(),
        lineage: lineage(3),
    };
    let stamp = LineageStamp::new(current, BTreeSet::new(), current.lineage).unwrap();
    let span = FenceSpan::new(lineage(1), FenceUpper::To(lineage(2))).unwrap();
    let seal = |issued_under| FenceWrite::Seal { span, issued_under };
    assert_eq!(
        stamp.admit(&seal(previous), true),
        Err(FenceAuthorityRefusal::Superseded)
    );
    assert_eq!(stamp.admit(&seal(current), true), Ok(()));
    let future = FenceIssuer {
        generation: NonZeroU64::new(3).unwrap(),
        ..current
    };
    assert_eq!(
        stamp.admit(&seal(future), true),
        Err(FenceAuthorityRefusal::RegisterBehind)
    );
    let wrong = FenceIssuer {
        lineage: previous.lineage,
        ..current
    };
    assert_eq!(
        stamp.admit(&seal(wrong), true),
        Err(FenceAuthorityRefusal::Superseded)
    );
}

#[test]
fn a_fence_birth_joins_the_newest_issuer_even_when_its_stamp_is_elsewhere() {
    let previous = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(8).unwrap(),
        lineage: lineage(2),
    };
    let current = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(9).unwrap(),
        lineage: lineage(3),
    };
    let stamp = LineageStamp::new(previous, BTreeSet::new(), previous.lineage).unwrap();
    let previous_write = FenceWrite::Stamp { stamp: stamp.clone(), ledger: false };
    let mut origin = FenceRegister::default();
    let mut successor = FenceRegister::default();
    assert_eq!(origin.record_issuer(NAMESPACE, &previous_write), Ok(true));
    assert_eq!(
        successor.record_issuer(
            NAMESPACE,
            &FenceWrite::Confirm {
                lineage: current.lineage,
                issued_under: current,
            }
        ),
        Ok(true)
    );
    successor.join(&origin).unwrap();
    successor.reset_confirmations();
    let authority = successor.authority(NAMESPACE).unwrap();
    assert_eq!(authority.floor(), current);
    assert_eq!(authority.highest_stamp(), Some(&stamp));
    assert_eq!(
        successor.record_issuer(NAMESPACE, &previous_write),
        Err(FenceAuthorityRefusal::Superseded)
    );
    assert_eq!(
        successor.record_issuer(FenceNamespace([7; 32]), &previous_write),
        Ok(true)
    );
}

#[test]
fn fence_issuer_uses_the_store_epoch_before_generation() {
    let before = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(9).unwrap(),
        lineage: lineage(3),
    };
    let after = FenceIssuer {
        store_epoch: 1,
        generation: NonZeroU64::new(4).unwrap(),
        ..before
    };
    let stamp = LineageStamp::new(after, BTreeSet::new(), after.lineage).unwrap();
    let confirm = |issued_under| FenceWrite::Confirm { lineage: after.lineage, issued_under };
    assert_eq!(stamp.admit(&confirm(before), false), Err(FenceAuthorityRefusal::RegisterRebuilt));

    let old = FenceAuthority::new(before, None).unwrap();
    let new = FenceAuthority::new(after, Some(stamp)).unwrap();
    assert_eq!(old.join(&new), Ok(new.clone()));
    assert_eq!(new.admit_floor(before), Err(FenceAuthorityRefusal::RegisterRebuilt));
    assert_eq!(new.admit_floor(FenceIssuer { lineage: lineage(2), ..before }),
               Err(FenceAuthorityRefusal::Superseded));
}

#[test]
fn lineage_names_accept_only_bounded_canonical_bytes() {
    assert!(FenceLineageName::new("installation-7.a_b").is_some());
    assert!(FenceLineageName::new(&"x".repeat(FenceLineageName::MAX_BYTES)).is_some());
    let long = "x".repeat(FenceLineageName::MAX_BYTES + 1);
    for refused in ["", "has space", "slash/name", "caf\u{e9}", "nul\0", long.as_str()] {
        assert_eq!(FenceLineageName::new(refused), None, "{refused:?}");
    }
}

#[test]
fn one_actor_derives_one_independent_namespace_per_lineage_name() {
    let name = |text| FenceLineageName::new(text).unwrap();
    let actor = FenceActor::new([1; 32]);
    let first = FenceNamespace::of_lineage(actor, &name("installation-a"));
    assert_eq!(first, FenceNamespace::of_lineage(actor, &name("installation-a")));
    assert_ne!(first, FenceNamespace::of_lineage(actor, &name("installation-b")));
    assert_ne!(first, FenceNamespace::of_lineage(actor, &name("Installation-a")));
    assert_ne!(first, FenceNamespace::of_lineage(FenceActor::new([2; 32]), &name("installation-a")));
    assert_ne!(first, FenceNamespace(actor.digest()));
}
