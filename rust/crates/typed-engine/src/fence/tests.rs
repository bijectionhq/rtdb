use super::*;
use rtdb_typed_model::fence::{
    FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceMutation, FenceNamespace, FenceRefusal, FenceRegister,
    FenceState, FenceValue,
};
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
