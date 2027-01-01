use std::sync::Arc;

use super::transaction_step;

use rtdb_budget::memory::MemoryReservation;
use rtdb_fold_persisted::meta;
use rtdb_tx::transact as tx;
use rtdb_tx_contract::transaction_api::request as wire;

/// The guarded write a native request names: each branch's declarations become its catalog effects and its row writes
/// its row effects, in the client's order (a [`wire::Branch`] already refused a declaration after rows of its table).
pub fn native_transaction(request: wire::ClientWrite, memory: Arc<MemoryReservation>) -> tx::GuardedWrite {
    tx::GuardedWrite {
        key: request.key,
        require: request.require,
        window: tx::Window { not_before: request.window.not_before, before: request.window.before },
        requires: request.requires.into_iter().map(guard).collect(),
        guards: request.guards.into_iter().map(guard).collect(),
        then: effects(request.then),
        otherwise: effects(request.otherwise),
        adapter: None,
        request_digest: None,
        request_memory: Some(memory), 
        anchor: Default::default(),
    }
}

fn effects(branch: wire::Branch) -> tx::Effects {
    let (declarations, rows) = branch.into_parts();
    tx::Effects {
        catalog: declarations.into_iter()
            .map(|wire::Declare { table, change }| tx::CatalogEffect::Declare { table, change: declaration(change) })
            .collect(),
        rows: rows.into_iter().map(|write| match write {
            wire::RowWrite::Put { table, rows, if_absent } => tx::RowEffect::Put {
                table, rows: rows.into_iter().map(row).collect(), if_absent,
            },
            wire::RowWrite::Delete { table, ids, valid } => tx::RowEffect::Delete { table, ids, valid },
            wire::RowWrite::Erase { table, ids } => tx::RowEffect::Erase { table, ids },
        }).collect(),
    }
}

fn guard(guard: wire::Guard) -> tx::Guard {
    match guard {
        wire::Guard::Unchanged(claim) => tx::Guard::Unchanged(claim),
        wire::Guard::Version { table, id, valid_at, expect } => tx::Guard::Version {
            table, id, valid_at,
            expect: version(expect),
        },
        wire::Guard::CountAtMost { range, when } => tx::Guard::CountAtMost {
            range: count_range(range),
            when: count_phase(when),
        },
    }
}

fn version(expect: wire::Version) -> tx::Version {
    match expect {
        wire::Version::Absent => tx::Version::Absent,
        wire::Version::Present => tx::Version::Present,
        wire::Version::Written(basis) => tx::Version::Written(basis),
    }
}

fn count_phase(when: wire::When) -> tx::When {
    let after = match when {
        wire::When::Before => false,
        wire::When::After => true,
    };
    transaction_step::count_phase(after, tx::When::Before, tx::When::After)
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
    use wire::Declaration as D;
    match change {
        D::Schema(columns) => tx::Declaration::Schema(columns, Vec::new()),
        D::Index { name, column, additional_columns } =>
            tx::Declaration::Index(meta::IndexDefinition { name, column, additional_columns }),
        D::SideIndex { name, kind, columns, partition_columns, spec } =>
            tx::Declaration::SideIndex(tx::SideIndexDeclaration { name, kind, columns, partition_columns, spec }),
        D::Constraint { .. } | D::GroupedConstraint { .. } | D::Visibility { .. }
        | D::Ttl(_) | D::History(_) | D::Drop | D::SingleScopePerTx | D::Erasable => table_rule(change),
    }
}

fn table_rule(change: wire::Declaration) -> tx::Declaration {
    use wire::Declaration as D;
    if let D::Constraint { name, range } = change {
        return tx::Declaration::Constraint { name, range: range.map(count_range) };
    }
    if let D::GroupedConstraint { name, rule } = change {
        let wire::GroupedCount { column, prefix_bytes, equals, valid_at, n } = rule;
        let rule = meta::GroupedCount { column, prefix_bytes, equals, valid_at, n };
        return tx::Declaration::GroupedConstraint { name, rule };
    }
    if let D::Visibility { column } = change {
        return tx::Declaration::Visibility(rtdb_domain::scope::ScopeTagColumn { column });
    }
    table_policy(change)
}

fn table_policy(change: wire::Declaration) -> tx::Declaration {
    use wire::Declaration as D;
    if let D::Ttl(ttl) = change {
        return tx::Declaration::Ttl(ttl);
    }
    if let D::History(access) = change {
        return tx::Declaration::History(match access {
            wire::HistoryAccess::Current => meta::HistoryAccess::Current,
            wire::HistoryAccess::Archive => meta::HistoryAccess::Archive,
        });
    }
    policy_without_payload(change)
}

fn policy_without_payload(change: wire::Declaration) -> tx::Declaration {
    use wire::Declaration as D;
    let policy = (matches!(change, D::Drop), matches!(change, D::SingleScopePerTx), matches!(change, D::Erasable));
    transaction_step::unit_policy(
        policy,
        tx::Declaration::Drop, tx::Declaration::SingleScopePerTx, tx::Declaration::Erasable,
    )
}

#[cfg(test)]
#[test]
fn native_guards_preserve_phase_and_expected_version() {
    assert_eq!(count_phase(wire::When::Before), tx::When::Before);
    assert_eq!(count_phase(wire::When::After), tx::When::After);
    assert!(matches!(version(wire::Version::Absent), tx::Version::Absent));
    assert!(matches!(version(wire::Version::Present), tx::Version::Present));
    let cut = rtdb_storage_encoding::coord::Cut::new([2; 16], 9);
    assert!(matches!(version(wire::Version::Written(cut)), tx::Version::Written(basis) if basis == cut));
}

#[cfg(test)]
#[test]
fn native_table_policies_keep_their_kind_and_ttl() {
    use wire::Declaration as D;
    assert!(matches!(declaration(D::Drop), tx::Declaration::Drop));
    assert!(matches!(declaration(D::SingleScopePerTx), tx::Declaration::SingleScopePerTx));
    assert!(matches!(declaration(D::Erasable), tx::Declaration::Erasable));
    for ttl in [None, Some(0), Some(u64::MAX)] {
        assert!(matches!(declaration(D::Ttl(ttl)), tx::Declaration::Ttl(value) if value == ttl));
    }
}

#[cfg(test)]
#[test]
fn native_request_preserves_erase_and_alternate_operations() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let reservation = memory.reserve(64).unwrap();
    let table = rtdb_storage_encoding::id::TableRef::parse("events").unwrap();
    let mut request = wire::ClientWrite {
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(),
        require: vec!["physical-erasure".into()],
        window: wire::Window::default(),
        requires: vec![],
        guards: vec![],
        then: Default::default(),
        otherwise: Default::default(),
        anchor: None, 
    };
    request.then.write(wire::RowWrite::Erase { table: table.clone(), ids: vec![rtdb_storage_encoding::id::EntityId::Integer(9)] });
    request.otherwise.declare(table.clone(), wire::Declaration::Erasable).unwrap();
    let transaction = native_transaction(request, reservation.clone());
    assert!(matches!(&transaction.then.rows[..], [tx::RowEffect::Erase { table: target, ids }]
        if *target == table && ids.as_slice() == [rtdb_storage_encoding::id::EntityId::Integer(9)]));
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
fn a_native_branch_lowers_its_declarations_to_catalog_effects_before_its_rows() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let events = rtdb_storage_encoding::id::TableRef::parse("events").unwrap();
    let other = rtdb_storage_encoding::id::TableRef::parse("other").unwrap();
    let mut then = wire::Branch::default();
    then.write(wire::RowWrite::Put {
        table: events.clone(),
        rows: vec![wire::Row { id: rtdb_storage_encoding::id::EntityId::Integer(1), valid: None, cells: Default::default() }],
        if_absent: false,
    });
    then.declare(other.clone(), wire::Declaration::Erasable).unwrap();
    let request = wire::ClientWrite {
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), require: vec![], window: wire::Window::default(), requires: vec![], guards: vec![], then,
        otherwise: Default::default(), anchor: None, 
    };
    let transaction = native_transaction(request, memory.reserve(64).unwrap());
    assert!(matches!(&transaction.then.catalog[..], [tx::CatalogEffect::Declare { table, .. }] if *table == other));
    assert!(matches!(&transaction.then.rows[..], [tx::RowEffect::Put { table, .. }] if *table == events));
}
