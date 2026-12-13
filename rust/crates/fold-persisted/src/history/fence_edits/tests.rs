use std::num::NonZeroU64;

use rtdb_typed::fence::FenceIssuer;
use rtdb_value::coord::DatabaseId;

use super::*;

#[test]
fn operator_range_seal_is_refused_before_terminal_revocation_ingestion() {
    let operation = wire::Operation {
        kind: Some(wire::operation::Kind::OperatorSealFenceRange(wire::OperatorSealFenceRange {
            namespace: vec![5; 32],
            id_end: Some(fence_floors::Sealed {}),
        })),
        ledger_stamp: false,
    };
    assert_eq!(decode_fence_operation(operation).unwrap_err().code, crate::errors::FOLD_INVALID_SNAPSHOT);
}

#[test]
fn a_fence_edit_folds_its_enrollment_issuer_and_point_once() -> Result<()> {
    let namespace = FenceNamespace([5; 32]);
    let database = DatabaseId([6; 16]);
    let ledger = DatabaseId([7; 16]);
    let lineage = FenceLineage::first(ledger);
    let issuer = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(1).unwrap(),
        lineage,
    };
    let key = FenceKey { lineage, slot: 2 };
    let fence = FenceId { namespace, key };
    let value = FenceValue::at(19).unwrap();
    let incarnation = FenceIncarnation {
        database,
        marker: Version(0),
    };
    let operations = vec![FenceWrite::Raise {
        key,
        value,
        issued_under: Some(issuer),
    }];
    let edits = FenceEdits::new(namespace, incarnation, operations).unwrap();
    let edits = FenceEdits::try_decode(&edits.encode()?)?;
    let applied = edits.fold(&FenceRegister::default(), Version(8))?;
    assert!(applied.changed);
    assert_eq!(
        applied.states,
        [FenceState {
            fence,
            value,
            raised_at: Version(8)
        }]
    );
    assert!(applied.register.is_enrolled(namespace, ledger));
    assert_eq!(
        applied.register.authority(namespace).unwrap().floor(),
        issuer
    );

    let repeated = edits.fold(&applied.register, Version(9))?;
    assert!(!repeated.changed);
    assert_eq!(repeated.states, applied.states);
    assert_eq!(repeated.register, applied.register);
    Ok(())
}

#[test]
fn a_stale_fence_edit_cannot_change_a_newer_register() -> Result<()> {
    let namespace = FenceNamespace([5; 32]);
    let database = DatabaseId([6; 16]);
    let ledger = DatabaseId([7; 16]);
    let lineage = FenceLineage::first(ledger);
    let old = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(1).unwrap(),
        lineage,
    };
    let current = FenceIssuer {
        store_epoch: 0,
        generation: NonZeroU64::new(2).unwrap(),
        lineage: FenceLineage {
            epoch: 1,
            ..lineage
        },
    };
    let incarnation = FenceIncarnation {
        database,
        marker: Version(0),
    };
    let stamp = LineageStamp::new(current, Default::default(), current.lineage).unwrap();
    let edits = FenceEdits::new(namespace, incarnation, vec![FenceWrite::Stamp { stamp, ledger: false }]).unwrap();
    let register = edits.fold(&FenceRegister::default(), Version(8))?.register;
    let late = FenceEdits::new(
        namespace,
        incarnation,
        vec![FenceWrite::Seal {
            span: FenceSpan::lineage(lineage),
            issued_under: old,
        }],
    )
    .unwrap();
    assert!(late.fold(&register, Version(9)).is_err());
    assert_eq!(register.seals().count(), 0);
    Ok(())
}

#[test]
fn operator_id_end_seals_every_ledger_in_its_namespace_without_changing_the_issuer_floor() -> Result<()> {
    let namespace = FenceNamespace([5; 32]);
    let other = FenceNamespace([9; 32]);
    let incarnation = FenceIncarnation { database: DatabaseId([6; 16]), marker: Version(0) };
    let mut before = FenceRegister::default();
    for (known, ledger) in [(namespace, DatabaseId([7; 16])), (namespace, DatabaseId([8; 16])), (other, DatabaseId([7; 16]))] {
        let lineage = FenceLineage::first(ledger);
        let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
        let key = FenceKey { lineage, slot: 2 };
        let writes = vec![FenceWrite::Raise { key, value: FenceValue::At(NonZeroU64::MIN), issued_under: Some(issuer) }];
        before = FenceEdits::new(known, incarnation, writes).unwrap().fold(&before, Version(8))?.register;
    }
    before.clear_claim_enrollments();
    let operation = FenceWrite::OperatorSeal { namespace };
    assert!(FenceEdits::new(other, incarnation, vec![operation.clone()]).is_none());
    let edits = FenceEdits::new(namespace, incarnation, vec![operation]).unwrap();
    let applied = FenceEdits::try_decode(&edits.encode()?)?.fold(&before, Version(9))?;
    assert!(applied.changed);
    assert_eq!(applied.register.authority(namespace), before.authority(namespace));
    for (known, ledger, _) in before.ledgers() {
        let fence = FenceId { namespace: known, key: FenceKey { lineage: FenceLineage::first(ledger), slot: 2 } };
        let state = applied.register.get(fence).unwrap();
        if known == namespace {
            assert_eq!(state.value, FenceValue::Sealed);
            assert_eq!(state.raised_at, Version(9));
        } else {
            assert_eq!(Some(state), before.get(fence));
        }
    }
    assert!(!edits.fold(&applied.register, Version(10))?.changed);
    Ok(())
}
