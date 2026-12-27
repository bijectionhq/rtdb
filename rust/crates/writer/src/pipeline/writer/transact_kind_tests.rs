use rtdb_typed::submit::{self as adapter, Alternative, AssertionGroup, BoundedAdd, BoundedAddGroup, Condition, EraseUnits};
use rtdb_index::total::Overflow;
use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName};

use super::*;

pub(super) fn table() -> TableName { TableName::new("app", "notes").unwrap() }

pub(super) fn erase() -> adapter::Mutation {
    adapter::Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None })
}

fn delete() -> adapter::Mutation {
    adapter::Mutation::Delete { table: table(), place: b"tenant".to_vec(), id: b"a".to_vec(), units: Default::default() }
}

pub(super) fn add() -> BoundedAdd {
    BoundedAdd {
        bound_debits: Default::default(),
        table: table(), place: b"tenant".to_vec(), id: b"a".to_vec(), column: "n".into(),
        delta: 1, min: 0, max: 10, overflow: Overflow::Refuse, expires: None,
        units_on_create: BTreeSet::new(),
        bindings: Vec::new(),
    }
}

fn submit(ops: Vec<adapter::Mutation>, alternative: Option<Alternative>) -> GuardedWrite {
    GuardedWrite::adapter([4; 32], adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: [1; 32], retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(), guards: Vec::new(), ops, alternative, within: None,
    })
}

#[test]
fn a_mixed_erasure_bypasses_throttling_but_requires_write_admission() {
    let mixed = submit(vec![erase(), delete()], None);
    assert_eq!(Throttle::unless_erasing(&mixed), Throttle::Never);
    assert_eq!(transact_kind(&mixed), RequestKind::Write);
    let ordinary = submit(vec![delete()], None);
    assert_eq!(Throttle::unless_erasing(&ordinary), Throttle::Always);
}

#[test]
fn a_typed_submit_is_the_erasure_kind_iff_every_operation_of_either_branch_erases() {
    assert_eq!(transact_kind(&submit(vec![erase()], None)), RequestKind::Erasure, "an erase-only submit");
    assert_eq!(transact_kind(&submit(vec![erase(), erase()], None)), RequestKind::Erasure, "several erases");
    assert_eq!(transact_kind(&submit(vec![erase(), delete()], None)), RequestKind::Write, "an erase beside a delete is a write");
    assert_eq!(transact_kind(&submit(vec![delete(), erase()], None)), RequestKind::Write, "whatever the order");
    assert_eq!(transact_kind(&submit(vec![delete()], None)), RequestKind::Write, "a submit without an erase");
    assert_eq!(transact_kind(&submit(Vec::new(), None)), RequestKind::Write, "a submit with no operation erases nothing");
}

#[test]
fn a_suspended_transaction_checks_both_operation_branches_and_the_condition() {
    let guarded = |on_false| Some(Alternative {
        condition: Condition::Guards(AssertionGroup::new(vec![adapter::Guard::Absent { predicate: Predicate {
            table: table(), places: [b"tenant".to_vec()].into(), families: Default::default(), valid: ValidSelect::All, filter: None,
        } }]).unwrap()),
        on_false,
    });
    assert_eq!(transact_kind(&submit(vec![erase()], guarded(vec![erase()]))), RequestKind::Erasure, "both branches erase");
    assert_eq!(transact_kind(&submit(vec![erase()], guarded(vec![delete()]))), RequestKind::Write, "the alternative writes");
    assert_eq!(transact_kind(&submit(vec![delete()], guarded(vec![erase()]))), RequestKind::Write, "the primary writes");
    assert_eq!(transact_kind(&submit(Vec::new(), guarded(vec![erase()]))), RequestKind::Erasure, "an erase-only alternative with no primary operation");
    assert_eq!(transact_kind(&submit(Vec::new(), guarded(vec![delete()]))), RequestKind::Write, "an alternative that writes, with no primary operation");
    let adds = Some(Alternative { condition: Condition::Adds(BoundedAddGroup::new(vec![add()]).unwrap()), on_false: vec![erase()] });
    assert_eq!(transact_kind(&submit(vec![erase()], adds)), RequestKind::Write, "a condition that adds writes");
}

#[test]
fn denying_erasure_in_the_grant_refuses_mixed_and_conditional_writes() {
    let erase_only = submit(vec![erase()], None);
    let mixed = submit(vec![erase(), delete()], None);
    let alternative = Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![add()]).unwrap()), on_false: vec![erase()],
    };
    let conditional = submit(vec![delete()], Some(alternative));
    for request in [&erase_only, &mixed, &conditional] {
        assert_eq!(granted_kind(request, false).unwrap_err().code, crate::errors::WORKLOAD_GRANT);
    }
    assert_eq!(granted_kind(&erase_only, true).unwrap(), RequestKind::Erasure);
    assert_eq!(granted_kind(&mixed, true).unwrap(), RequestKind::Write);
    assert_eq!(granted_kind(&conditional, true).unwrap(), RequestKind::Write);
    assert_eq!(granted_kind(&submit(vec![delete()], None), false).unwrap(), RequestKind::Write);
    assert_eq!(granted_kind(&submit(Vec::new(), None), true).unwrap(), RequestKind::Write);
}

#[test]
fn a_transaction_that_is_not_one_typed_submit_is_a_write() {
    use rtdb_value::id::EntityId;
    use super::super::tests::{put, request, table as native_table};
    assert_eq!(transact_kind(&put(1, 1, "native")), RequestKind::Write);
    let native_erase = request(2, rtdb_tx::transact::RowEffect::Erase {
        table: native_table(), ids: vec![EntityId::Integer(1)], permit_digest: None,
    });
    assert_eq!(transact_kind(&native_erase), RequestKind::Write, "a native erase goes through the erasure request");
    assert_eq!(Throttle::unless_erasing(&native_erase), Throttle::Never, "and no throttle refuses it");
}

#[test]
fn an_erase_in_either_arm_blocks_burst_entry_even_for_write_admission() {
    use super::super::tests::{put, request, table as native_table};
    use rtdb_value::id::EntityId;

    let batchable = |request| Work {
        request, origin: Origin::Local(oneshot::channel().0), claims: VerifiedClaims::default(),
        prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Initial,
    }.batchable();
    let native = request(2, rtdb_tx::transact::RowEffect::Erase {
        table: native_table(), ids: vec![EntityId::Integer(1)], permit_digest: None,
    });
    let mut fallback = put(3, 1, "primary");
    fallback.otherwise = native.then.clone();
    let alternative = Alternative {
        condition: Condition::Adds(BoundedAddGroup::new(vec![add()]).unwrap()), on_false: vec![erase()],
    };
    for write in [native, fallback, submit(vec![delete(), erase()], None), submit(vec![delete()], Some(alternative))] {
        assert_eq!(transact_kind(&write), RequestKind::Write);
        assert!(write.uses_erasure());
        assert!(!batchable(write));
    }
    assert!(batchable(put(4, 1, "ordinary")));
    assert!(batchable(submit(vec![delete()], None)));
}
