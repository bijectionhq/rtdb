//! A transaction's canonical request as the tx outcome/retry family encodes it: the `rtdb.tx.GuardedWrite` message.
//!
//! The encoding is canonical: [`guarded_write`] writes a request's required features ascending and distinct and a row's
//! cells in name order, and a decoder's caller ([`crate::transact::GuardedWrite::decode_canonical_request`]) refuses
//! bytes that do not re-encode to themselves.

use std::collections::{BTreeMap, BTreeSet};

use {
    rtdb_fold_persisted::meta::{CountRange, GroupedCount, HistoryAccess, IndexDefinition},
    rtdb_value::labels::Visibility,
};
use rtdb_keys::claims::Claim;
use rtdb_value::{error::Result, ordered::StructFields, timestamp::Timestamp};

use super::{
    array, cut, cut_of, entity_id, entity_id_of, interval, interval_of, invalid, placement, placement_of, proto, required,
    table_of, table_ref, typed, value, value_of,
};
use crate::transact::{
    AdapterSubmission, CatalogEffect, Cell, Declaration, Effects, Guard, GuardedWrite, PlacedEntity, Row, RowEffect,
    SideIndexDeclaration, ValidTime, ValidTimeBound, Version, When, Window,
};

/// `request`'s message: everything but what its canonical bytes leave out (its anchor, which precedes the message,
/// and the fingerprint and memory a session attaches).
pub(crate) fn guarded_write(request: &GuardedWrite) -> proto::GuardedWrite {
    let require = if request.require.windows(2).all(|pair| pair[0] < pair[1]) {
        request.require.clone()
    } else {
        request.require.iter().collect::<BTreeSet<_>>().into_iter().cloned().collect()
    };
    proto::GuardedWrite {
        key: Some(request.key.clone()),
        require,
        window: Some(window(&request.window)),
        guards: request.guards.iter().map(guard).collect(),
        then: Some(effects(&request.then)),
        otherwise: Some(effects(&request.otherwise)),
        requires: request.requires.iter().map(guard).collect(),
        adapter: request.adapter.as_ref().map(|adapter| proto::AdapterSubmission {
            principal: Some(adapter.principal.to_vec()),
            submit: Some(typed::submit(&adapter.submit)),
            publication_manifest: adapter.publication_manifest.map(|digest| digest.to_vec()),
            publication_intent: adapter.publication_intent.map(|digest| digest.to_vec()),
            reader_scope_token: adapter.visibility.reader_scope_token().map(|token| token.0.to_vec()),
            fences: super::fences::premises(&adapter.fences),
        }),
    }
}

/// The request `message` encodes, anchored at `Home` and carrying no fingerprint or memory of its own.
pub(crate) fn guarded_write_of(message: proto::GuardedWrite) -> Result<GuardedWrite> {
    Ok(GuardedWrite {
        key: required(message.key, "a request's key")?,
        require: message.require,
        window: window_of(required(message.window, "a request's window")?),
        guards: message.guards.into_iter().map(guard_of).collect::<Result<_>>()?,
        then: effects_of(required(message.then, "a request's then branch")?)?,
        otherwise: effects_of(required(message.otherwise, "a request's otherwise branch")?)?,
        requires: message.requires.into_iter().map(guard_of).collect::<Result<_>>()?,
        adapter: message.adapter.map(|adapter| {
            if adapter.publication_intent.is_some() && adapter.publication_manifest.is_none() {
                return Err(invalid("A publication intent requires a manifest"));
            }
            Ok(AdapterSubmission {
                principal: array(required(adapter.principal, "a submission's principal")?, "principal")?,
                work: None,
                span: None,
                submit: typed::submit_of(adapter.submit)?,
                edep_stamp: None,
                edep_cover: None,
                fences: super::fences::premises_of(adapter.fences)?,
                tenancy_claims: Vec::new(), tenancy_predecessor: None,
                fence_gate: None,
                fence_admission: None,
                fence_read_count: None,
                publication_manifest: adapter.publication_manifest.map(|digest| array(digest, "publication manifest")).transpose()?,
                publication_intent: adapter.publication_intent.map(|digest| array(digest, "publication intent")).transpose()?,
                publication_settlement: None, publication_live_until: None, owner_settlements: None,
                staged_unchanged: Default::default(),
                staged_absent: Default::default(),
                visibility: rtdb_value::labels::DecisionVisibility::unrestricted().with_reader_scope_token(
                    adapter.reader_scope_token.map(|bytes| array(bytes, "admitted reader scope").map(rtdb_value::labels::ReaderScopeToken)).transpose()?,
                ),
                guard_opening: None, witnesses: Default::default(), answers: Default::default(), owner_judgments: Default::default(), owner_indexed_guards: Default::default(), owner_kept: None,
                turn: Default::default(), unique_claims: None, closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None,
            })
        }).transpose()?,
        request_digest: None,
        request_memory: None,
        anchor: Default::default(),
    })
}

fn window(window: &Window) -> proto::Window {
    proto::Window {
        not_before: window.not_before.map(|time| time.0),
        before: window.before.map(|time| time.0),
        not_after: window.not_after.map(|time| time.0),
    }
}

fn window_of(window: proto::Window) -> Window {
    Window {
        not_before: window.not_before.map(Timestamp),
        before: window.before.map(Timestamp),
        not_after: window.not_after.map(Timestamp),
    }
}

fn count_range(range: &CountRange) -> proto::CountRange {
    proto::CountRange {
        table: Some(table_ref(&range.table)),
        index: Some(range.index.clone()),
        lower: range.lower.clone(),
        upper: range.upper.clone(),
        valid_at: range.valid_at.map(|time| time.0),
        n: Some(range.n),
    }
}

fn count_range_of(range: Option<proto::CountRange>) -> Result<CountRange> {
    let range = required(range, "a count range")?;
    Ok(CountRange {
        table: table_of(range.table)?,
        index: required(range.index, "a count range's index")?,
        lower: range.lower,
        upper: range.upper,
        valid_at: range.valid_at.map(Timestamp),
        n: required(range.n, "a count range's bound")?,
    })
}

fn guard(guard: &Guard) -> proto::Guard {
    use proto::guard::{CountAtMost, Kind, Version as ProtoVersion, version::Expect};
    proto::Guard {
        kind: Some(match guard {
            Guard::Unchanged(claim) => Kind::Unchanged(claim.as_bytes().to_vec()),
            Guard::Version { table, id, valid_at, expect } => Kind::Version(ProtoVersion {
                table: Some(table_ref(table)),
                id: Some(entity_id(id)),
                valid_at: valid_at.map(|time| time.0),
                expect: Some(match expect {
                    Version::Absent => Expect::Absent(proto::Empty {}),
                    Version::Present => Expect::Present(proto::Empty {}),
                    Version::Written(basis) => Expect::Written(cut(*basis)),
                }),
            }),
            Guard::CountAtMost { range, when } => Kind::CountAtMost(CountAtMost {
                range: Some(count_range(range)),
                when: Some((match when {
                    When::Before => proto::When::Before,
                    When::After => proto::When::After,
                }) as i32),
            }),
        }),
    }
}

fn guard_of(guard: proto::Guard) -> Result<Guard> {
    use proto::guard::{Kind, version::Expect};
    Ok(match required(guard.kind, "a guard's kind")? {
        Kind::Unchanged(claim) => Guard::Unchanged(Claim::from_bytes(claim)),
        Kind::Version(version) => Guard::Version {
            table: table_of(version.table)?,
            id: entity_id_of(version.id)?,
            valid_at: version.valid_at.map(Timestamp),
            expect: match required(version.expect, "a version guard's expectation")? {
                Expect::Absent(_) => Version::Absent,
                Expect::Present(_) => Version::Present,
                Expect::Written(basis) => Version::Written(cut_of(Some(basis))?),
            },
        },
        Kind::CountAtMost(count) => Guard::CountAtMost {
            range: count_range_of(count.range)?,
            when: match proto::When::try_from(required(count.when, "a count guard's side")?) {
                Ok(proto::When::Before) => When::Before,
                Ok(proto::When::After) => When::After,
                Ok(proto::When::Unspecified) | Err(_) => return Err(invalid("A tx outcome record names no guard side")),
            },
        },
    })
}

fn bound(bound: ValidTimeBound) -> proto::valid_time::Bound {
    use proto::valid_time::bound::Kind;
    proto::valid_time::Bound {
        kind: Some(match bound {
            ValidTimeBound::Instant(at) => Kind::Instant(at.0),
            ValidTimeBound::TransactionMicros(offset) => Kind::TransactionMicros(offset),
        }),
    }
}

fn bound_of(bound: Option<proto::valid_time::Bound>) -> Result<ValidTimeBound> {
    use proto::valid_time::bound::Kind;
    Ok(match required(required(bound, "a valid-time bound")?.kind, "a valid-time bound's kind")? {
        Kind::Instant(at) => ValidTimeBound::Instant(Timestamp(at)),
        Kind::TransactionMicros(offset) => ValidTimeBound::TransactionMicros(offset),
    })
}

fn valid_time(valid: ValidTime) -> proto::ValidTime {
    use proto::valid_time::{Kind, Relative};
    proto::ValidTime {
        kind: Some(match valid {
            ValidTime::Literal(literal) => Kind::Literal(interval(literal)),
            ValidTime::Relative { from, to } => Kind::Relative(Relative { from: Some(bound(from)), to: Some(bound(to)) }),
        }),
    }
}

fn valid_time_of(valid: proto::ValidTime) -> Result<ValidTime> {
    use proto::valid_time::Kind;
    Ok(match required(valid.kind, "a valid time's kind")? {
        Kind::Literal(literal) => ValidTime::Literal(interval_of(Some(literal))?),
        Kind::Relative(relative) => ValidTime::Relative { from: bound_of(relative.from)?, to: bound_of(relative.to)? },
    })
}

fn row(row: &Row) -> proto::RequestRow {
    use proto::request_cell::Kind;
    let cells: BTreeMap<_, _> = row.cells.iter().collect();
    proto::RequestRow {
        id: Some(entity_id(&row.id)),
        valid: row.valid.map(valid_time),
        cells: cells.into_iter().map(|(name, cell)| proto::RequestCell {
            name: Some(name.clone()),
            kind: Some(match cell {
                Cell::Value(literal) => Kind::Value(value_of(literal)),
                Cell::TxTime => Kind::TxTime(proto::Empty {}),
                Cell::TxBasis => Kind::TxBasis(proto::Empty {}),
            }),
        }).collect(),
    }
}

fn row_of(row: proto::RequestRow) -> Result<Row> {
    use proto::request_cell::Kind;
    let mut cells = StructFields::new();
    for cell in row.cells {
        let decoded = match required(cell.kind, "a cell's kind")? {
            Kind::Value(literal) => Cell::Value(value(Some(literal))?),
            Kind::TxTime(_) => Cell::TxTime,
            Kind::TxBasis(_) => Cell::TxBasis,
        };
        if cells.insert(required(cell.name, "a cell's name")?, decoded).is_some() {
            return Err(invalid("A tx outcome record names one cell of a row twice"));
        }
    }
    Ok(Row { id: entity_id_of(row.id)?, valid: row.valid.map(valid_time_of).transpose()?, cells })
}

fn placed(entity: &PlacedEntity) -> proto::PlacedEntity {
    proto::PlacedEntity { id: Some(entity_id(&entity.id)), locality: Some(entity_id(&entity.locality)) }
}

fn placed_of(entity: proto::PlacedEntity) -> Result<PlacedEntity> {
    Ok(PlacedEntity { id: entity_id_of(entity.id)?, locality: entity_id_of(entity.locality)? })
}

fn permit_of(permit: Option<Vec<u8>>) -> Result<Option<[u8; 32]>> {
    permit.map(|permit| array(permit, "erase permit digest")).transpose()
}

fn row_effect(effect: &RowEffect) -> proto::RowEffect {
    use proto::row_effect::{Delete, DeletePlaced, Erase, ErasePlaced, Kind, Put};
    let kind = match effect {
        RowEffect::Put { table, rows, if_absent } => Kind::Put(Put {
            table: Some(table_ref(table)), rows: rows.iter().map(row).collect(), if_absent: Some(*if_absent),
        }),
        RowEffect::Delete { table, ids, valid } => Kind::Delete(Delete {
            table: Some(table_ref(table)), ids: ids.iter().map(entity_id).collect(), valid: valid.map(valid_time),
        }),
        RowEffect::DeletePlaced { table, rows, valid } => Kind::DeletePlaced(DeletePlaced {
            table: Some(table_ref(table)), rows: rows.iter().map(placed).collect(), valid: valid.map(valid_time),
        }),
        RowEffect::Erase { table, ids, permit_digest } => Kind::Erase(Erase {
            table: Some(table_ref(table)), ids: ids.iter().map(entity_id).collect(), permit_digest: permit_digest.map(|digest| digest.to_vec()),
        }),
        RowEffect::ErasePlaced { table, rows, permit_digest } => Kind::ErasePlaced(ErasePlaced {
            table: Some(table_ref(table)), rows: rows.iter().map(placed).collect(), permit_digest: permit_digest.map(|digest| digest.to_vec()),
        }),
    };
    proto::RowEffect { kind: Some(kind) }
}

fn row_effect_of(effect: proto::RowEffect) -> Result<RowEffect> {
    use proto::row_effect::Kind;
    let ids = |ids: Vec<proto::EntityId>| ids.into_iter().map(|id| entity_id_of(Some(id))).collect::<Result<Vec<_>>>();
    let placed_rows = |rows: Vec<proto::PlacedEntity>| rows.into_iter().map(placed_of).collect::<Result<Vec<_>>>();
    Ok(match required(effect.kind, "a row effect's kind")? {
        Kind::Put(put) => RowEffect::Put {
            table: table_of(put.table)?,
            rows: put.rows.into_iter().map(row_of).collect::<Result<_>>()?,
            if_absent: required(put.if_absent, "a put's if-absent flag")?,
        },
        Kind::Delete(delete) => RowEffect::Delete {
            table: table_of(delete.table)?, ids: ids(delete.ids)?, valid: delete.valid.map(valid_time_of).transpose()?,
        },
        Kind::DeletePlaced(delete) => RowEffect::DeletePlaced {
            table: table_of(delete.table)?, rows: placed_rows(delete.rows)?, valid: delete.valid.map(valid_time_of).transpose()?,
        },
        Kind::Erase(erase) => RowEffect::Erase {
            table: table_of(erase.table)?, ids: ids(erase.ids)?, permit_digest: permit_of(erase.permit_digest)?,
        },
        Kind::ErasePlaced(erase) => RowEffect::ErasePlaced {
            table: table_of(erase.table)?, rows: placed_rows(erase.rows)?, permit_digest: permit_of(erase.permit_digest)?,
        },
    })
}

fn history_access(access: HistoryAccess) -> i32 {
    (match access {
        HistoryAccess::Current => proto::HistoryAccess::Current,
        HistoryAccess::Archive => proto::HistoryAccess::Archive,
    }) as i32
}

fn history_access_of(access: i32) -> Result<HistoryAccess> {
    match proto::HistoryAccess::try_from(access) {
        Ok(proto::HistoryAccess::Current) => Ok(HistoryAccess::Current),
        Ok(proto::HistoryAccess::Archive) => Ok(HistoryAccess::Archive),
        Ok(proto::HistoryAccess::Unspecified) | Err(_) => Err(invalid("A tx outcome record names no history access")),
    }
}

fn declaration(change: &Declaration) -> proto::Declaration {
    use proto::declaration::{Constraint, GroupedConstraint, Kind, Ttl};
    let kind = match change {
        Declaration::Schema(columns) => Kind::Schema(rtdb_fold_persisted::history::logical_fields(columns)),
        Declaration::Index(index) => Kind::Index(proto::IndexDefinition {
            name: Some(index.name.clone()), column: Some(index.column.clone()), additional_columns: index.additional_columns.clone(),
        }),
        Declaration::SideIndex(side) => Kind::SideIndex(proto::SideIndexDeclaration {
            name: Some(side.name.clone()),
            kind: Some(side.kind.as_str().to_owned()),
            columns: side.columns.clone(),
            partition_columns: side.partition_columns.clone(),
            spec: Some(side.spec.clone()),
            prepare: side.prepare.as_ref().map(|lease| super::typed::stage_lease(&lease.owner, lease.expires_at_micros)),
        }),
        Declaration::Ttl(micros) => Kind::Ttl(Ttl { micros: *micros }),
        Declaration::Constraint { name, range } => Kind::Constraint(Constraint {
            name: Some(name.clone()), range: range.as_ref().map(count_range),
        }),
        Declaration::GroupedConstraint { name, rule } => Kind::GroupedConstraint(GroupedConstraint {
            name: Some(name.clone()),
            rule: Some(proto::GroupedCount {
                column: Some(rule.column.clone()),
                prefix_bytes: rule.prefix_bytes,
                equals: rule.equals.iter().map(|(column, value)| proto::GroupEquals {
                    column: Some(column.clone()), value: Some(value.clone()),
                }).collect(),
                valid_at: rule.valid_at.map(|time| time.0),
                n: Some(rule.n),
            }),
        }),
        Declaration::Drop => Kind::Drop(proto::Empty {}),
        Declaration::Visibility(visibility) => Kind::Visibility(visibility.column.clone()),
        Declaration::SingleLabelPerTx => Kind::SingleLabelPerTx(proto::Empty {}),
        Declaration::Erasable => Kind::Erasable(proto::Empty {}),
        Declaration::History(access) => Kind::History(history_access(*access)),
        Declaration::DropIndex(name) => Kind::DropIndex(name.clone()),
        Declaration::Place(class) => Kind::Place(placement(class)),
    };
    proto::Declaration { kind: Some(kind) }
}

fn declaration_of(change: Option<proto::Declaration>) -> Result<Declaration> {
    use proto::declaration::Kind;
    Ok(match required(required(change, "a declaration")?.kind, "a declaration's kind")? {
        Kind::Schema(columns) => Declaration::Schema(rtdb_fold_persisted::history::logical_fields_of(columns)?),
        Kind::Index(index) => Declaration::Index(IndexDefinition {
            name: required(index.name, "an index's name")?,
            column: required(index.column, "an index's column")?,
            additional_columns: index.additional_columns,
        }),
        Kind::SideIndex(side) => Declaration::SideIndex(SideIndexDeclaration {
            name: required(side.name, "a side index's name")?,
            kind: required(side.kind, "a side index's kind")?.parse().map_err(|_| invalid("A side index's kind is invalid"))?,
            columns: side.columns,
            partition_columns: side.partition_columns,
            spec: required(side.spec, "a side index's spec")?,
            prepare: side.prepare.map(|lease| super::typed::stage_lease_of(Some(lease))).transpose()?,
        }),
        Kind::Ttl(ttl) => Declaration::Ttl(ttl.micros),
        Kind::Constraint(constraint) => Declaration::Constraint {
            name: required(constraint.name, "a constraint's name")?,
            range: constraint.range.map(|range| count_range_of(Some(range))).transpose()?,
        },
        Kind::GroupedConstraint(constraint) => {
            let rule = required(constraint.rule, "a grouped constraint's rule")?;
            let mut equals = BTreeMap::new();
            for equal in rule.equals {
                if equals.insert(required(equal.column, "a group equality's column")?, required(equal.value, "a group equality's value")?).is_some() {
                    return Err(invalid("A tx outcome record names one group equality twice"));
                }
            }
            Declaration::GroupedConstraint {
                name: required(constraint.name, "a grouped constraint's name")?,
                rule: GroupedCount {
                    column: required(rule.column, "a grouped count's column")?,
                    prefix_bytes: rule.prefix_bytes,
                    equals,
                    valid_at: rule.valid_at.map(Timestamp),
                    n: required(rule.n, "a grouped count's bound")?,
                },
            }
        }
        Kind::Drop(_) => Declaration::Drop,
        Kind::Visibility(column) => Declaration::Visibility(Visibility { column }),
        Kind::SingleLabelPerTx(_) => Declaration::SingleLabelPerTx,
        Kind::Erasable(_) => Declaration::Erasable,
        Kind::History(access) => Declaration::History(history_access_of(access)?),
        Kind::DropIndex(name) => Declaration::DropIndex(name),
        Kind::Place(class) => Declaration::Place(placement_of(Some(class))?),
    })
}

fn effects(branch: &Effects) -> proto::Effects {
    proto::Effects {
        catalog: branch.catalog.iter().map(|effect| match effect {
            CatalogEffect::Declare { table, change } => proto::CatalogEffect {
                table: Some(table_ref(table)), declare: Some(declaration(change)),
            },
        }).collect(),
        rows: branch.rows.iter().map(row_effect).collect(),
    }
}

fn effects_of(branch: proto::Effects) -> Result<Effects> {
    Ok(Effects {
        catalog: branch.catalog.into_iter().map(|effect| Ok(CatalogEffect::Declare {
            table: table_of(effect.table)?, change: declaration_of(effect.declare)?,
        })).collect::<Result<_>>()?,
        rows: branch.rows.into_iter().map(row_effect_of).collect::<Result<_>>()?,
    })
}
