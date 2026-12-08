use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_fold_persisted::meta;
use rtdb_tx::transact as tx;
use rtdb_tx::transaction_api::{DEFINITION_AFTER_ROWS, request as wire};
use rtdb_value::error::{Anomaly, Result};

/// The guarded write a native request names. Each branch applies its declarations before its rows (Pass E §3.2), so a
/// branch that declares a table after writing a row of it is refused [`DEFINITION_AFTER_ROWS`].
pub fn native_transaction(request: wire::Transact, memory: Arc<MemoryReservation>) -> Result<tx::GuardedWrite> {
    Ok(tx::GuardedWrite {
        key: request.key,
        require: request.require,
        window: tx::Window { not_before: request.window.not_before, before: request.window.before, not_after: request.window.not_after },
        requires: request.requires.into_iter().map(guard).collect(),
        guards: request.guards.into_iter().map(guard).collect(),
        then: effects(request.ops)?,
        otherwise: effects(request.otherwise)?,
        adapter: None,
        request_digest: None,
        request_memory: Some(memory), anchor: Default::default(),
    })
}

fn effects(ops: Vec<wire::Op>) -> Result<tx::Effects> {
    let mut effects = tx::Effects::default();
    let mut written = BTreeSet::new();
    for op in ops {
        let effect = match op {
            wire::Op::Declare { table, change } => {
                if written.contains(&table) {
                    return Err(Anomaly::incorrect(DEFINITION_AFTER_ROWS, format!("Table {table} is declared after rows it was written")));
                }
                effects.catalog.push(tx::CatalogEffect::Declare { table, change: declaration(change) });
                continue;
            }
            wire::Op::Put { table, rows, if_absent } => tx::RowEffect::Put {
                table, rows: rows.into_iter().map(row).collect(), if_absent,
            },
            wire::Op::Delete { table, ids, valid } => tx::RowEffect::Delete { table, ids, valid },
            wire::Op::Erase { table, ids } => tx::RowEffect::Erase { table, ids, permit_digest: None },
        };
        written.insert(effect.table().clone());
        effects.rows.push(effect);
    }
    Ok(effects)
}

fn guard(guard: wire::Guard) -> tx::Guard {
    match guard {
        wire::Guard::Unchanged(claim) => tx::Guard::Unchanged(claim),
        wire::Guard::Version { table, id, valid_at, expect } => tx::Guard::Version {
            table, id, valid_at,
            expect: match expect {
                wire::Version::Absent => tx::Version::Absent,
                wire::Version::Present => tx::Version::Present,
                wire::Version::Written(basis) => tx::Version::Written(basis),
            },
        },
        wire::Guard::CountAtMost { range, when } => tx::Guard::CountAtMost {
            range: count_range(range),
            when: match when {
                wire::When::Before => tx::When::Before,
                wire::When::After => tx::When::After,
            },
        },
    }
}

fn count_range(range: wire::CountRange) -> meta::CountRange {
    let wire::CountRange { table, index, lower, upper, valid_at, n } = range;
    meta::CountRange { table, index, lower, upper, valid_at, n }
}

fn row(row: wire::Row) -> tx::Row {
    tx::Row {
        id: row.id,
        valid: row.valid,
        cells: row.cells.into_iter().map(|(name, cell)| {
            let value = match cell {
                wire::Cell::Value(value) => tx::Cell::Value(value),
                wire::Cell::TxTime => tx::Cell::TxTime,
                wire::Cell::TxBasis => tx::Cell::TxBasis,
            };
            (name, value)
        }).collect(),
    }
}

fn declaration(change: wire::Declaration) -> tx::Declaration {
    match change {
        wire::Declaration::Schema(columns) => tx::Declaration::Schema(columns),
        wire::Declaration::Index { name, column, additional_columns } => {
            tx::Declaration::Index(meta::IndexDefinition { name, column, additional_columns })
        }
        wire::Declaration::SideIndex { name, kind, columns, partition_columns, spec } => {
            tx::Declaration::SideIndex(tx::SideIndexDeclaration { name, kind, columns, partition_columns, spec })
        }
        wire::Declaration::Ttl(ttl) => tx::Declaration::Ttl(ttl),
        wire::Declaration::Constraint { name, range } => tx::Declaration::Constraint { name, range: range.map(count_range) },
        wire::Declaration::GroupedConstraint { name, rule } => {
            let wire::GroupedCount { column, prefix_bytes, equals, valid_at, n } = rule;
            tx::Declaration::GroupedConstraint { name, rule: meta::GroupedCount { column, prefix_bytes, equals, valid_at, n } }
        }
        wire::Declaration::Drop => tx::Declaration::Drop,
        wire::Declaration::Visibility { column } => tx::Declaration::Visibility(meta::Visibility { column }),
        wire::Declaration::SingleLabelPerTx => tx::Declaration::SingleLabelPerTx,
        wire::Declaration::Erasable => tx::Declaration::Erasable,
        wire::Declaration::History(access) => tx::Declaration::History(match access {
            wire::HistoryAccess::Current => meta::HistoryAccess::Current,
            wire::HistoryAccess::Archive => meta::HistoryAccess::Archive,
        }),
    }
}

#[cfg(test)]
#[test]
fn native_request_preserves_erase_and_alternate_operations() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let reservation = memory.reserve(64).unwrap();
    let table = rtdb_value::id::TableRef::parse("events").unwrap();
    let request = wire::Transact {
        key: vec![1; 16],
        require: vec!["physical-erasure".into()],
        window: wire::Window::default(),
        requires: vec![],
        guards: vec![],
        ops: vec![wire::Op::Erase { table: table.clone(), ids: vec![rtdb_value::id::EntityId::Integer(9)] }],
        otherwise: vec![wire::Op::Declare { table: table.clone(), change: wire::Declaration::Erasable }],
        anchor: None,
    };
    let transaction = native_transaction(request, reservation.clone()).unwrap();
    assert!(matches!(&transaction.then.rows[..], [tx::RowEffect::Erase { table: target, ids, permit_digest: None }]
        if *target == table && ids.as_slice() == [rtdb_value::id::EntityId::Integer(9)]));
    assert!(transaction.then.catalog.is_empty());
    assert!(matches!(&transaction.otherwise.catalog[..], [tx::CatalogEffect::Declare { table: target, change: tx::Declaration::Erasable }]
        if *target == table));
    assert!(transaction.otherwise.rows.is_empty());
    assert!(Arc::ptr_eq(transaction.request_memory.as_ref().unwrap(), &reservation));

    assert!(matches!(
        declaration(wire::Declaration::History(wire::HistoryAccess::Archive)),
        tx::Declaration::History(meta::HistoryAccess::Archive)
    ));
    assert!(matches!(
        declaration(wire::Declaration::History(wire::HistoryAccess::Current)),
        tx::Declaration::History(meta::HistoryAccess::Current)
    ));
}

#[cfg(test)]
#[test]
fn a_native_branch_takes_its_declarations_first_and_refuses_one_after_rows_of_its_table() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let events = rtdb_value::id::TableRef::parse("events").unwrap();
    let other = rtdb_value::id::TableRef::parse("other").unwrap();
    let put = |table: &rtdb_value::id::TableRef| wire::Op::Put {
        table: table.clone(),
        rows: vec![wire::Row { id: rtdb_value::id::EntityId::Integer(1), valid: None, cells: Default::default() }],
        if_absent: false,
    };
    let declare = |table: &rtdb_value::id::TableRef| wire::Op::Declare { table: table.clone(), change: wire::Declaration::Erasable };
    let request = |ops| wire::Transact {
        key: vec![1; 16], require: vec![], window: wire::Window::default(), requires: vec![], guards: vec![], ops,
        otherwise: vec![], anchor: None,
    };

    let ordered = native_transaction(request(vec![put(&events), declare(&other), declare(&events)]), memory.reserve(64).unwrap())
        .unwrap_err();
    assert_eq!(ordered.code, DEFINITION_AFTER_ROWS);

    let transaction = native_transaction(request(vec![put(&events), declare(&other)]), memory.reserve(64).unwrap()).unwrap();
    assert!(matches!(&transaction.then.catalog[..], [tx::CatalogEffect::Declare { table, .. }] if *table == other));
    assert!(matches!(&transaction.then.rows[..], [tx::RowEffect::Put { table, .. }] if *table == events));
}
