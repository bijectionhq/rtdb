use rtdb_schema::model::TableName;
use rtdb_submit::submit::{self as adapter, AtomicAdd, EraseScope};

use super::*;

pub(super) fn table() -> TableName { TableName::new("app", "notes").unwrap() }

pub(super) fn erase() -> adapter::Mutation {
    adapter::Mutation::Erase(EraseScope { scope_keys: [b"unit/subject".to_vec()].into() })
}

fn delete() -> adapter::Mutation {
    adapter::Mutation::Delete { table: table(), key: rtdb_schema::model::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"a".to_vec() }, units: Default::default() }
}

pub(super) fn add() -> AtomicAdd {
    AtomicAdd {
        table: table(), key: rtdb_schema::model::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"a".to_vec() }, column: "n".into(),
        delta: 1, min: Some(0), max: Some(10),
    }
}

pub(super) fn staged_row(units: BTreeSet<Vec<u8>>) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: table(),
        row: adapter::PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"a".to_vec() }, units,
            valid_from: None, valid_to: None, expires: None,
            columns: [("n".into(), adapter::Term::Value(rtdb_schema::model::Value::Int64(1)))].into(),
        },
    }
}
fn submit(ops: Vec<adapter::Mutation>) -> GuardedWrite {
    GuardedWrite::adapter([4; 32], adapter::Submit {
        blinding: None,
        database_id: [1; 32], retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(), guards: Vec::new(), ops, within: None,
    })
}

#[test]
fn a_mixed_erasure_bypasses_throttling_but_requires_write_admission() {
    let mixed = submit(vec![erase(), delete()]);
    assert_eq!(Throttle::unless_erasing(&mixed), Throttle::Never);
    assert_eq!(transact_kind(&mixed), RequestKind::Write);
    let ordinary = submit(vec![delete()]);
    assert_eq!(Throttle::unless_erasing(&ordinary), Throttle::Always);
}

#[test]
fn a_typed_submit_is_the_erasure_kind_iff_every_operation_erases() {
    assert_eq!(transact_kind(&submit(vec![erase()])), RequestKind::Erasure, "an erase-only submit");
    assert_eq!(transact_kind(&submit(vec![erase(), erase()])), RequestKind::Erasure, "several erases");
    assert_eq!(transact_kind(&submit(vec![erase(), delete()])), RequestKind::Write, "an erase beside a delete is a write");
    assert_eq!(transact_kind(&submit(vec![delete(), erase()])), RequestKind::Write, "whatever the order");
    assert_eq!(transact_kind(&submit(vec![delete()])), RequestKind::Write, "a submit without an erase");
    assert_eq!(transact_kind(&submit(Vec::new())), RequestKind::Write, "a submit with no operation erases nothing");
}

#[test]
fn an_erase_only_submit_with_an_alternative_requires_write_admission() {
    let mut write = submit(vec![erase()]);
    write.otherwise = super::super::tests::put(1, 1, "alternative").then;
    assert_eq!(transact_kind(&write), RequestKind::Write);
    assert_eq!(granted_kind(&write, true).unwrap(), RequestKind::Write);
}

#[test]
fn denying_erasure_in_the_grant_refuses_mixed_writes() {
    let erase_only = submit(vec![erase()]);
    let mixed = submit(vec![erase(), delete()]);
    for request in [&erase_only, &mixed] {
        assert_eq!(granted_kind(request, false).unwrap_err().code, crate::errors::WORKLOAD_GRANT);
    }
    assert_eq!(granted_kind(&erase_only, true).unwrap(), RequestKind::Erasure);
    assert_eq!(granted_kind(&mixed, true).unwrap(), RequestKind::Write);
    assert_eq!(granted_kind(&submit(vec![delete()]), false).unwrap(), RequestKind::Write);
    assert_eq!(granted_kind(&submit(Vec::new()), true).unwrap(), RequestKind::Write);
}

#[test]
fn a_transaction_that_is_not_one_typed_submit_is_a_write() {
    use rtdb_storage_encoding::id::EntityId;
    use super::super::tests::{put, request, table as native_table};
    assert_eq!(transact_kind(&put(1, 1, "native")), RequestKind::Write);
    let native_erase = request(2, rtdb_tx::transact::RowEffect::Erase {
        table: native_table(), ids: vec![EntityId::Integer(1)],
    });
    assert_eq!(transact_kind(&native_erase), RequestKind::Write, "a native erase goes through the erasure request");
    assert_eq!(Throttle::unless_erasing(&native_erase), Throttle::Never, "and no throttle refuses it");
}

#[test]
fn erasure_validation_and_dedicated_turns_each_block_burst_entry() {
    use super::super::tests::{put, request, table as native_table};
    use rtdb_storage_encoding::id::EntityId;
    use rtdb_tx_contract::reservation::ticket::Ticket;
    use rtdb_tx_contract::reservation::Turn;

    let batchable = |request| QueuedWrite {
        request: Arc::new(request), origin: Origin::Local(oneshot::channel().0), claims: VerifiedClaims::default(),
        prefetched: None, timing: None, preparation: Preparation::Initial,
    }.batchable();
    let native = request(2, rtdb_tx::transact::RowEffect::Erase {
        table: native_table(), ids: vec![EntityId::Integer(1)],
    });
    let mut fallback = put(3, 1, "primary");
    fallback.otherwise = native.then.clone();
    for write in [native, fallback, submit(vec![delete(), erase()])] {
        assert_eq!(transact_kind(&write), RequestKind::Write);
        assert!(write.uses_erasure());
        assert!(!batchable(write));
    }
    let mut validation = put(5, 1, "validation");
    validation.then = Default::default();
    assert!(validation.validates_only());
    assert!(!batchable(validation));
    let ticket = Ticket::new([1; 16], 1, rtdb_value::timestamp::Timestamp(i64::MAX));
    assert!(!batchable(submit(vec![delete()]).with_turn(Turn { attempt: Some(ticket) })));
    assert!(batchable(put(4, 1, "ordinary")));
    assert!(batchable(submit(vec![delete()])));
}
