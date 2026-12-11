use super::*;
use crate::judge::judge_fence_claims;

const NAMESPACE: FenceNamespace = FenceNamespace([4; 32]);
const LEDGER: DatabaseId = DatabaseId([6; 16]);
const BIRTH: Incarnation = Incarnation {
    marker_lsn: 0,
    cap_version: 0,
    marker_version: 0,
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

    register.mark_enrolled(NAMESPACE, LEDGER);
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
    assert_eq!(
        judge_fence_claims(
            &register,
            Incarnation {
                marker_lsn: 12,
                cap_version: 10,
                marker_version: 12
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
    head.mark_enrolled(NAMESPACE, LEDGER);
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
    child.join(&head);
    child.join(&other);
    assert!(!child.is_enrolled(NAMESPACE, LEDGER));
    assert!(!child.confirms(fence, BIRTH));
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
    reverse.join(&other);
    reverse.join(&head);
    assert_eq!(child, reverse);
    head.reset_confirmations();
    assert!(head.is_enrolled(NAMESPACE, LEDGER));
    assert!(!head.confirms(fence, BIRTH));
}
