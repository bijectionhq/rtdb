use std::sync::Arc;

use rtdb_budget::memory::MemoryReservation;
use rtdb_fold_persisted::meta;
use rtdb_tx::transact as tx;
use rtdb_tx::transaction_api::request as wire;

pub fn native_transaction(request: wire::Transact, memory: Arc<MemoryReservation>) -> tx::Transact {
    tx::Transact {
        key: request.key,
        require: request.require,
        window: tx::Window { not_before: request.window.not_before, before: request.window.before },
        requires: request.requires.into_iter().map(guard).collect(),
        guards: request.guards.into_iter().map(guard).collect(),
        ops: request.ops.into_iter().map(operation).collect(),
        otherwise: request.otherwise.into_iter().map(operation).collect(),
        custody_request_digest: None,
        request_memory: Some(memory), anchor: Default::default(),
    }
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

fn operation(op: wire::Op) -> tx::Op {
    match op {
        wire::Op::Put { table, rows, if_absent } => tx::Op::Put {
            table, rows: rows.into_iter().map(row).collect(), if_absent,
        },
        wire::Op::Delete { table, ids, valid } => tx::Op::Delete { table, ids, valid },
        wire::Op::Erase { table, ids } => tx::Op::Erase { table, ids, permit_digest: None },
        wire::Op::Declare { table, change } => tx::Op::Declare { table, change: declaration(change) },
        wire::Op::CreateCustodyGroup { group } => tx::Op::CreateCustodyGroup { group },
        wire::Op::RevokeCustodyGroup { group, inventory_sha256 } => tx::Op::RevokeCustodyGroup { group, inventory_sha256 },
        wire::Op::ReserveCustodyPlacement { group, reservation: request } => {
            tx::Op::ReserveCustodyPlacement { group, reservation: reservation(request) }
        }
        wire::Op::ReserveReviewedCustodyPlacement { group, reservation: request } => {
            tx::Op::ReserveReviewedCustodyPlacement { group, reservation: reservation(request) }
        }
        wire::Op::PlaceCustodyRow { table, row: data, placement } => {
            tx::Op::PlaceCustodyRow { table, row: row(data), placement: custody_placement(placement) }
        }
    }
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
        custody_group: row.custody_group,
        protected_columns: row.protected_columns,
        custody_payload: None,
    }
}

fn reservation(request: wire::ReservationRequest) -> meta::ReservationRequest {
    let wire::ReservationRequest {
        original, source, destination, link, target, review_sha256, carrier_sha256, link_sha256,
    } = request;
    let wire::CustodyTarget { table, id, valid } = target;
    meta::CustodyReservation {
        original, source, destination, link,
        target: meta::CustodyTarget { table, id, valid },
        review_sha256, carrier_sha256, link_sha256,
    }
}

fn custody_placement(placement: wire::CustodyPlacement) -> tx::CustodyPlacement {
    let wire::CustodyPlacement { placement_id, reservation, derived, carrier_column, link_column } = placement;
    tx::CustodyPlacement {
        placement_id, reservation, carrier_column, link_column,
        derived: derived.map(|derived| {
            let wire::DerivedCustodyReservation {
                original_placement_id, link, review_sha256, carrier_sha256, link_sha256,
            } = derived;
            meta::DerivedCustodyReservation {
                original_placement_id, link, review_sha256, carrier_sha256, link_sha256,
            }
        }),
        commitments: None,
    }
}

fn declaration(change: wire::Declaration) -> tx::Declaration {
    match change {
        wire::Declaration::Schema(columns) => tx::Declaration::Schema(columns),
        wire::Declaration::Index { name, column, additional_columns } => {
            tx::Declaration::Index(meta::IndexDefinition { name, column, additional_columns })
        }
        wire::Declaration::RankedIndex { name, columns, kind } => {
            let kind = match kind {
                wire::RankedIndexKind::Search { analyzer, history } => meta::RankedIndexKind::Search { analyzer, history },
                wire::RankedIndexKind::Spatial { geometry_encoding } => meta::RankedIndexKind::Spatial { geometry_encoding },
                wire::RankedIndexKind::Ivf { dimensions, recall_bits } => meta::RankedIndexKind::Ivf { dimensions, recall_bits },
            };
            tx::Declaration::RankedIndex { name, definition: meta::RankedIndexDefinition { columns, kind } }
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
    let transaction = native_transaction(request, reservation.clone());
    assert!(matches!(&transaction.ops[..], [tx::Op::Erase { table: target, ids, permit_digest: None }]
        if *target == table && ids.as_slice() == [rtdb_value::id::EntityId::Integer(9)]));
    assert!(matches!(&transaction.otherwise[..], [tx::Op::Declare { table: target, change: tx::Declaration::Erasable }]
        if *target == table));
    assert!(Arc::ptr_eq(transaction.request_memory.as_ref().unwrap(), &reservation));
}
