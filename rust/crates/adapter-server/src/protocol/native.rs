use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::typed as typed_wire;
use rtdb_adapter_api::typed::rows::SubmitRow;
use crate::protocol::database::{admit, to_wire};
use rtdb_value::coord::DatabaseId;
use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_typed::{submit as tx, model::TableName};
use rtdb_value::{id::TableRef, timestamp::Timestamp};
use tonic::Status;

use crate::protocol::{
    Outcome, SubmitResult, WriterBinding, proto,
};

#[derive(Debug)]
pub enum DataSubmitError {
    Malformed(Status),
    EnvelopeExceeded,
    RequiresOrderedControl,
}

impl From<Status> for DataSubmitError {
    fn from(error: Status) -> Self {
        Self::Malformed(error)
    }
}

/// Convert the outcome of an already applied record or a retained receipt of `database`.
pub fn complete_submit(database: DatabaseId, recorded: tx::Recorded) -> SubmitResult {
    let add_result = |add: tx::AddResult| proto::AddResult {
        mutation_ordinal: add.mutation_ordinal,
        effective_delta: add.effective_delta,
    };
    match recorded {
        tx::Recorded::Applied {
            head,
            branch,
            batch_digest,
            adds,
            condition_adds,
            row_deadlines,
            cancelled,
            erasures,
        } => SubmitResult::Applied(proto::Applied {
            cut: Some(cut(database, head)),
            took_alternative: branch == tx::Branch::Alternative,
            batch_digest: Bytes::copy_from_slice(&batch_digest),
            sealed: None,
            frame: None,
            adds: adds.into_iter().map(add_result).collect(),
            condition_adds: condition_adds.into_iter().map(add_result).collect(),
            erasures: erasures.into_iter().map(|erasure| Bytes::copy_from_slice(&erasure)).collect(),
            row_deadlines: row_deadlines.into_iter().map(|edit| proto::RowDeadlineEdited {
                mutation_ordinal: edit.mutation_ordinal,
                address: Some(proto::RowDeadlineAddress {
                    table: Some(proto::Table { schema: edit.address.key.table.schema, name: edit.address.key.table.table }),
                    row_key: edit.address.key.bytes,
                    purpose: edit.address.role,
                }),
                outcome: Some(match edit.armed {
                    Some(armed) => proto::row_deadline_edited::Outcome::Armed(proto::ArmedRowDeadline {
                        at_micros: armed.at_micros,
                        event_id: Bytes::copy_from_slice(armed.event_id.as_bytes()),
                        edit_generation: Bytes::copy_from_slice(armed.event_id.as_bytes()),
                    }),
                    None => proto::row_deadline_edited::Outcome::Cancelled(proto::Empty {}),
                }),
            }).collect(),
            cancelled_deadlines: cancelled.into_iter().map(|ended| proto::RowDeadlineCancelled {
                mutation_ordinal: ended.mutation_ordinal,
                address: Some(proto::RowDeadlineAddress {
                    table: Some(proto::Table { schema: ended.address.key.table.schema, name: ended.address.key.table.table }),
                    row_key: ended.address.key.bytes,
                    purpose: ended.address.role,
                }),
                armed: Some(proto::ArmedRowDeadline {
                    at_micros: ended.armed.at_micros,
                    event_id: Bytes::copy_from_slice(ended.armed.event_id.as_bytes()),
                    edit_generation: Bytes::copy_from_slice(ended.armed.event_id.as_bytes()),
                }),
            }).collect(),
        }),
        tx::Recorded::Refused { head, cause } => refused_submit(database, Some(cut(database, head)), &cause),
    }
}

/// The reply to a submission the ordered transaction pipeline answered or recorded, from the receipt it returned.
/// A receipt from another database or without an adapter outcome leaves the outcome unknown.
pub fn receipt_submit(
    database: DatabaseId,
    receipt: &rtdb_typed::submit::AdapterReceipt,
) -> Outcome<SubmitResult> {
    use rtdb_value::coord::{LogCut, Version};

    let unavailable = || proto::refusal::Reason::Unavailable(proto::Empty {});
    if receipt.basis.database_id() != database.0 {
        return Err(unavailable());
    }
    let db_log = rtdb_value::coord::LogId::of(database);
    let applied = tx::Head {
        cut: LogCut {
            log: db_log,
            through: Version(receipt.basis.position()),
        },
        time: Some(receipt.system_time),
    };
    match &receipt.adapter {
        Some(tx::Evidence::Validated { head, branch }) if head.cut.log == db_log => {
            Ok(SubmitResult::Validated(proto::Validated {
                cut: Some(cut(database, *head)),
                took_alternative: *branch == tx::Branch::Alternative,
            }))
        }
        Some(tx::Evidence::Unrecorded(refusal)) => Ok(refused_submit(database, None, refusal)),
        Some(evidence) => evidence
            .recorded(applied)
            .map(|recorded| complete_submit(database, recorded))
            .ok_or_else(unavailable),
        None => Err(unavailable()),
    }
}

fn cut(database: DatabaseId, head: tx::Head) -> proto::Cut {
    proto::Cut {
        database_id: to_wire(database),
        position: head.cut.through.0,
        time_micros: head.time.map(|time| time.0),
    }
}

fn refused_submit(database: DatabaseId, recorded_at: Option<proto::Cut>, refusal: &tx::Refusal) -> SubmitResult {
    let (site, cause) = refusal.site_and_cause();
    let site = site.map(|site| match site {
        tx::SubmitSite::Condition => proto::SubmitSite::Condition,
        tx::SubmitSite::Primary => proto::SubmitSite::Primary,
        tx::SubmitSite::Alternative => proto::SubmitSite::Alternative,
    });
    SubmitResult::Refused { recorded_at, reason: submit_refusal(database, cause), site }
}

fn submit_refusal(database: DatabaseId, refusal: &tx::Refusal) -> proto::refusal::Reason {
    use proto::{
        Empty,
        refusal::{self, Reason},
    };

    let index = |index: usize| u32::try_from(index).ok();
    match *refusal {
        tx::Refusal::OutsideWindow(side) => Reason::OutsideWindow(refusal::OutsideWindow {
            side: match side {
                tx::WindowSide::Early => refusal::outside_window::Side::Early.into(),
                tx::WindowSide::Late => refusal::outside_window::Side::Late.into(),
            },
        }),
        tx::Refusal::NotAfterPredecessor { predecessor } => {
            Reason::NotAfterPredecessor(refusal::NotAfterPredecessor {
                predecessor_micros: Some(predecessor.0),
            })
        }
        tx::Refusal::LeadsTooFar => Reason::LeadsTooFar(Empty {}),
        tx::Refusal::ClockExhausted => Reason::ClockExhausted(Empty {}),
        tx::Refusal::BasisRetired { guard, floor } => Reason::BasisRetired(refusal::BasisRetired {
            cause: refusal::RetiredCause::Floor.into(),
            floor: Some(floor.0),
            guard_index: index(guard),
        }),
        tx::Refusal::BasisAfterPredecessor { guard, predecessor } => {
            index(guard).map_or(Reason::IncompleteHistory(Empty {}), |guard_index| {
                Reason::BasisAfterPredecessor(refusal::BasisAfterPredecessor {
                    guard_index,
                    predecessor: predecessor.0,
                })
            })
        }
        tx::Refusal::AssertFailed { guard } => index(guard)
            .map_or(Reason::IncompleteHistory(Empty {}), |guard_index| {
                Reason::AssertFailed(refusal::AssertFailed { guard_index })
            }),
        tx::Refusal::CounterBound { mutation } => index(mutation)
            .map_or(Reason::IncompleteHistory(Empty {}), |mutation_index| {
                Reason::CounterBound(refusal::CounterBound { mutation_index })
            }),
        tx::Refusal::CounterType { mutation } => index(mutation)
            .map_or(Reason::IncompleteHistory(Empty {}), |mutation_index| {
                Reason::CounterType(refusal::CounterType { mutation_index })
            }),
        tx::Refusal::Expired { mutation } => Reason::Expired(refusal::Expired { mutation_index: index(mutation) }),
        tx::Refusal::RowDeadline { .. } => Reason::InvalidRequest(Empty {}),
        tx::Refusal::RowAbsent { mutation } => Reason::RowAbsent(refusal::RowAbsent { mutation_index: index(mutation) }),
        tx::Refusal::ProtectedRowUnreadable => Reason::ProtectedRowUnreadable(proto::Empty {}),
        tx::Refusal::InvalidReadWitness => Reason::InvalidReadWitness(proto::Empty {}),
        tx::Refusal::ErasedAggregateField => Reason::ErasedAggregateField(proto::Empty {}),
        tx::Refusal::UnknownTable { ref table } => Reason::UnknownTable(refusal::UnknownTable { table: Some(typed_wire::table_to_wire(table)) }),
        tx::Refusal::InvalidMutation { mutation } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::InvalidMutation(refusal::InvalidMutation { mutation_index })
            }),
        tx::Refusal::IncompatibleDefinition { mutation, ref table } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::IncompatibleDefinition(refusal::IncompatibleDefinition { mutation_index, table: Some(typed_wire::table_to_wire(table)) })
            }),
        tx::Refusal::IndexBuilding { mutation, coverage } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::IndexBuilding(refusal::IndexBuilding { mutation_index, coverage: Some(typed_wire::coverage_to_wire(coverage)) })
            }),
        tx::Refusal::StageHeld { mutation, ref owner } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::StageHeld(refusal::StageHeld { mutation_index, owner: Bytes::copy_from_slice(owner) })
            }),
        tx::Refusal::RetryUnverifiable { position } => {
            Reason::RetryUnverifiable(refusal::RetryUnverifiable {
                position: position.0,
            })
        }
        tx::Refusal::KeyConflict => Reason::KeyConflict(Empty {}),
        tx::Refusal::KeyExpired => Reason::KeyExpired(Empty {}),
        tx::Refusal::Erased { mutation, ref unit } => Reason::Erased(refusal::Erased { mutation_index: index(mutation), unit: Bytes::copy_from_slice(unit) }),
        // The bound the refused write named, and the fit/full bit only where the judge gave it: to a writer cleared for the bound.
        tx::Refusal::CapacityExceeded(ref capacity) => Reason::CapacityExceeded(refusal::CapacityExceeded {
            table: Some(typed_wire::table_to_wire(&capacity.table)),
            index: capacity.index.clone(),
            scope: capacity.scope.iter().map(typed_wire::value_to_wire).collect(),
            full: capacity.full,
        }),
        // A bound row the judge had not read is re-read and judged again before any answer; one that reaches here is evidence
        // the resolver could not gather, as `EvidenceUnavailable` is.
        tx::Refusal::InvalidKey | tx::Refusal::EvidenceUnavailable | tx::Refusal::BoundUnread { .. } => {
            Reason::IncompleteHistory(Empty {})
        }
        tx::Refusal::HistoryRegressed { head } => {
            Reason::LogRegressed(refusal::LogRegressed {
                head: Some(cut(database, head)),
            })
        }
        tx::Refusal::At { ref cause, .. } => submit_refusal(database, cause),
    }
}

/// Lower a typed submission for the bound writer's log. Its rows are decoded by table; each put names one.
/// A floor requires the ordered control port.
pub fn lower_data_submit(
    writer: &WriterBinding,
    request: &proto::SubmitRequest,
    wire_bytes: usize,
) -> Result<tx::Submit, DataSubmitError> {
    crate::protocol::verbs::data::submit(request, wire_bytes).map_err(|error| match error {
        super::verbs::data::SubmitError::Malformed(status) => DataSubmitError::Malformed(status),
        super::verbs::data::SubmitError::EnvelopeExceeded => DataSubmitError::EnvelopeExceeded,
    })?;
    admit(writer.database, &request.database_id)
        .map_err(|_| invalid_request_status("adapter submission names another database"))?;
    let (ops, alternative) = lower_submit_branches(request)?;
    let within = request
        .within
        .as_ref()
        .map(|window| {
            tx::HistoryWindow::from_bounds(
                window.not_before_micros.map(Timestamp),
                window.before_micros.map(Timestamp),
            )
            .map_err(|message| DataSubmitError::Malformed(invalid_request_status(message)))
        })
        .transpose()?
        .flatten();
    Ok(tx::Submit {
        database_id: writer.db_log.bytes(),
        retry_key: request.retry_key.to_vec(),
        guards: request.guards.iter().map(typed_wire::guard).collect::<Result<_, _>>()?,
        ops,
        alternative,
        within,
    })
}

/// The operations of a typed submission's two branches, lowered as [`lower_data_submit`] lowers them: its primary
/// mutations, and its alternative's condition and mutations. Pool ingress classifies a submit it has not yet bound to a
/// writer by these ([`tx::erases_only`]), as the writer classifies the submit it lowers. Its rows are charged against
/// the envelope as they are decoded ([`charge_named_rows`]).
pub fn lower_submit_branches(
    request: &proto::SubmitRequest,
) -> Result<(Vec<tx::Mutation>, Option<tx::Alternative>), DataSubmitError> {
    let rows = typed_wire::submit_rows(&request.rows)?;
    charge_named_rows(request, &rows)?;
    lower_branches(request, &rows)
}

/// Charges a typed submission's envelope (`AppendEnvelope`) with the key and value bytes of the typed row each put of
/// either arm names, each time it names it ([`rtdb_typed::model::Row::charged_bytes`]): a put with its row is one operation, and the
/// encoded submission with every charged row is the whole. A row a thousand puts name costs a thousand times its
/// bytes, so a submission can materialise no more than its envelope however its puts share rows.
/// Over either bound it refuses `AppendEnvelopeExceeded`, before anything is lowered; the wire size was bounded
/// before the rows were decoded ([`crate::protocol::verbs::data::submit`]).
/// A put naming no row is left to [`lower_put`], which refuses it.
fn charge_named_rows(
    request: &proto::SubmitRequest,
    rows: &BTreeMap<TableName, Vec<SubmitRow>>,
) -> Result<(), DataSubmitError> {
    use proto::mutation::Op;

    let envelope = crate::protocol::APPEND_ENVELOPE;
    let arms = request.mutations.iter()
        .chain(request.alternative.iter().flat_map(|alternative| alternative.on_false.iter()));
    let mut charged = prost::Message::encoded_len(request);
    for mutation in arms {
        let Some(Op::Put(put)) = &mutation.op else { continue };
        let Ok(table) = typed_wire::table(put.table.as_ref()) else { continue };
        let Some(row) = rows.get(&table).and_then(|rows| rows.get(put.row as usize)) else { continue };
        let row_bytes = row.image().charged_bytes();
        if prost::Message::encoded_len(mutation).saturating_add(row_bytes) > envelope.max_bytes_per_operation as usize {
            return Err(DataSubmitError::EnvelopeExceeded);
        }
        charged = charged.saturating_add(row_bytes);
        if charged > envelope.max_bytes as usize {
            return Err(DataSubmitError::EnvelopeExceeded);
        }
    }
    Ok(())
}

fn lower_branches(
    request: &proto::SubmitRequest,
    rows: &BTreeMap<TableName, Vec<SubmitRow>>,
) -> Result<(Vec<tx::Mutation>, Option<tx::Alternative>), DataSubmitError> {
    use proto::alternative::Condition;

    let invalid = || invalid_request_status("invalid adapter submission");
    let alternative = request
        .alternative
        .as_ref()
        .map(|alternative| {
            let condition = match alternative.condition.as_ref().ok_or_else(invalid)? {
                Condition::Guards(group) => {
                    let guards = group.guards.iter().map(typed_wire::guard).collect::<Result<Vec<_>, _>>()?;
                    tx::Condition::Guards(tx::AssertionGroup::new(guards).ok_or_else(invalid)?)
                }
                Condition::Adds(group) => {
                    let adds = group.adds.iter().map(lower_add).collect::<Result<Vec<_>, _>>()?;
                    tx::Condition::Adds(tx::BoundedAddGroup::new(adds).ok_or_else(invalid)?)
                }
            };
            Ok::<_, DataSubmitError>(tx::Alternative {
                condition,
                on_false: lower_mutations(&alternative.on_false, rows)?,
            })
        })
        .transpose()?;
    Ok((lower_mutations(&request.mutations, rows)?, alternative))
}

fn lower_add(add: &proto::BoundedAdd) -> Result<tx::BoundedAdd, Status> {
    Ok(tx::BoundedAdd {
        table: typed_wire::table(add.table.as_ref())?,
        place: add.place.to_vec(),
        id: add.id.to_vec(),
        column: add.column.clone(),
        delta: add.delta,
        min: add.min,
        max: add.max,
        overflow: match add.overflow() {
            proto::Overflow::Refuse => tx::Overflow::Refuse,
            proto::Overflow::Clamp => tx::Overflow::Clamp,
        },
        expires: add.expires_at_micros,
        units_on_create: add.units_on_create.iter().map(|unit| unit.to_vec()).collect(),
    })
}

fn permit(digest: &[u8]) -> Result<[u8; 32], Status> {
    digest.try_into().map_err(|_| invalid_request_status("adapter permit digest must be 32 bytes"))
}

/// The put of the row at `put.row` of its table's rows, its commit terms over the row's own values.
fn lower_put(put: &proto::Put, rows: &BTreeMap<TableName, Vec<SubmitRow>>) -> Result<tx::Mutation, Status> {
    use proto::commit_term::Term;
    use rtdb_typed::model::{EXPIRES, VALID_FROM, VALID_TO};

    let table = typed_wire::table(put.table.as_ref())?;
    let row = rows.get(&table).and_then(|rows| rows.get(put.row as usize))
        .ok_or_else(|| invalid_request_status("a put names a missing typed row"))?;
    let mut put_row = row.put();
    for term in &put.terms {
        let plus = match term.term.as_ref().ok_or_else(|| invalid_request_status("missing commit term"))? {
            Term::CommitTimePlusMicros(plus) => Some(*plus),
            Term::CommitPosition(_) => None,
        };
        let instant = || plus.map(|plus_micros| tx::Instant::CommitTime { plus_micros })
            .ok_or_else(|| invalid_request_status("a system time takes a commit time"));
        match term.column.as_str() {
            VALID_FROM => put_row.valid_from = Some(instant()?),
            VALID_TO => put_row.valid_to = Some(instant()?),
            EXPIRES => put_row.expires = Some(instant()?),
            column if column.starts_with('_') => return Err(invalid_request_status("a commit term names a system column")),
            column => {
                let term = match plus {
                    Some(plus_micros) => tx::Term::CommitTime { plus_micros },
                    None => tx::Term::CommitPosition,
                };
                put_row.columns.insert(column.to_owned(), term);
            }
        }
    }
    Ok(tx::Mutation::Put { table, row: put_row })
}

fn lower_row_deadline(edit: &proto::RowDeadlineEdit) -> Result<tx::RowDeadlineEdit, Status> {
    use proto::row_deadline_edit::Edit as Wire;
    use rtdb_history::row_deadline::Edit;
    let invalid = || invalid_request_status("invalid row deadline");
    let address = edit.address.as_ref().ok_or_else(invalid)?;
    let table = address.table.as_ref().ok_or_else(invalid)?;
    let event = |bytes: &[u8]| uuid::Uuid::from_slice(bytes).map_err(|_| invalid());
    Ok(tx::RowDeadlineEdit {
        address: tx::RowDeadlineAddress {
            key: tx::Key { table: TableRef::new(&table.schema, &table.name), bytes: address.row_key.clone() },
            role: address.purpose.clone(),
        },
        edit: match edit.edit.as_ref().ok_or_else(invalid)? {
            Wire::SetAtMicros(at_micros) => Edit::Set { at_micros: *at_micros },
            Wire::Move(value) => Edit::Move { event_id: event(&value.event_id)?, at_micros: value.at_micros },
            Wire::Cancel(value) => Edit::Cancel { event_id: event(&value.event_id)? },
        },
    })
}

fn lower_hold(hold: &proto::Hold) -> Result<tx::Hold, Status> {
    let at = match (&hold.source_place, hold.place.is_empty()) {
        (None, _) => tx::HoldAt::Place(hold.place.to_vec()),
        (Some(_), true) => tx::HoldAt::Source,
        (Some(_), false) => return Err(invalid_request_status("a hold cannot name both a place and its source")),
    };
    Ok(tx::Hold { id: hold.id.to_vec(), at })
}

fn lower_retract(retract: &proto::Retract) -> Result<tx::Mutation, Status> {
    use proto::valid_time_bound::Bound;
    let bound = |value: &proto::ValidTimeBound| match value.bound.as_ref() {
        Some(Bound::AtMicros(micros)) => Ok(tx::Instant::At(*micros)),
        Some(Bound::CommitTimePlusMicros(plus_micros)) => Ok(tx::Instant::CommitTime { plus_micros: *plus_micros }),
        None => Err(invalid_request_status("missing adapter valid-time bound")),
    };
    let row = retract.row.as_ref().ok_or_else(|| invalid_request_status("missing adapter retract row"))?;
    Ok(tx::Mutation::Retract {
        table: typed_wire::table(row.table.as_ref())?,
        place: row.place.to_vec(),
        id: row.id.to_vec(),
        from: retract.from.as_ref().map(bound).transpose()?,
        to: retract.to.as_ref().map(bound).transpose()?,
    })
}

fn lower_mutations(
    mutations: &[proto::Mutation],
    rows: &BTreeMap<TableName, Vec<SubmitRow>>,
) -> Result<Vec<tx::Mutation>, DataSubmitError> {
    use proto::mutation::Op;

    mutations
        .iter()
        .map(|mutation| match &mutation.op {
            Some(Op::Define(wire)) => {
                let typed_wire::DecodedDefinition { def, visibility } = typed_wire::definition(wire)?;
                Ok(match visibility {
                    Some(visibility) => tx::Mutation::DefineGoverned { def, visibility },
                    None => tx::Mutation::Define(def),
                })
            }
            Some(Op::Stage(wire)) => Ok(typed_wire::stage(wire)?),
            Some(Op::DropTable(drop)) => Ok(tx::Mutation::DropTable {
                table: typed_wire::table(drop.table.as_ref())?,
                permit: permit(&drop.permit_digest)?,
            }),
            Some(Op::Put(put)) => Ok(lower_put(put, rows)?),
            Some(Op::Delete(row)) => Ok(tx::Mutation::Delete {
                table: typed_wire::table(row.table.as_ref())?, place: row.place.to_vec(), id: row.id.to_vec(),
            }),
            Some(Op::Retract(retract)) => Ok(lower_retract(retract)?),
            Some(Op::Add(add)) => Ok(tx::Mutation::Add(lower_add(add)?)),
            Some(Op::Erase(erase)) => Ok(tx::Mutation::Erase(tx::EraseUnits {
                units: erase.units.iter().map(|unit| unit.to_vec()).collect(),
                permit: permit(&erase.permit_digest)?,
                hold: erase.hold.as_ref().map(lower_hold).transpose()?,
            })),
            Some(Op::RowDeadline(edit)) => Ok(tx::Mutation::RowDeadline(lower_row_deadline(edit)?)),
            Some(Op::Floor(_)) => Err(DataSubmitError::RequiresOrderedControl),
            None => Err(invalid_request_status("missing adapter mutation").into()),
        })
        .collect()
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_submit_encoder_round_trips_both_mutation_arms_and_their_puts() {
        use prost::Message;
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::{StageLease, TableDef, Value}};
        use rtdb_value::coord::{LogId, WriterEpoch};

        let database = DatabaseId([7; 16]);
        let db_log = LogId::of(database);
        let table = TableName::new("app", "records").unwrap();
        let another = TableName::new("app", "other").unwrap();
        let def = TableDef {
            table: table.clone(), columns: vec![], indexes: vec![], valid_time: true, expires: true, place_by: None,
        };
        let make_put = |table: &TableName, id: &[u8], data, valid_from, valid_to| tx::Mutation::Put {
            table: table.clone(),
            row: tx::PutRow {
                id: id.to_vec(), place: b"home".to_vec(), units: [b"unit".to_vec()].into(),
                valid_from, valid_to,
                expires: Some(tx::Instant::CommitTime { plus_micros: 5 }),
                columns: [
                    ("data".into(), tx::Term::Value(data)),
                    ("ordered".into(), tx::Term::CommitPosition),
                    ("at".into(), tx::Term::CommitTime { plus_micros: 1 }),
                ].into(),
            },
        };
        let guard = tx::Guard::Absent { predicate: Predicate {
            table: table.clone(), places: [b"home".to_vec()].into(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        } };
        let bounded = tx::BoundedAdd {
            table: table.clone(), place: b"home".to_vec(), id: b"counter".to_vec(), column: "counter".into(),
            delta: 2, min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse, expires: Some(100),
            units_on_create: [b"unit".to_vec()].into(),
        };
        let add_condition = tx::Condition::Adds(tx::BoundedAddGroup::new(vec![bounded.clone()]).unwrap());
        let guard_condition = tx::Condition::Guards(tx::AssertionGroup::new(vec![guard.clone()]).unwrap());
        for condition in [guard_condition, add_condition] {
            let submit = tx::Submit {
                database_id: db_log.bytes(), retry_key: vec![3; 16], guards: vec![guard.clone()],
                ops: vec![
                    make_put(&table, b"primary", Value::List(vec![]), None, Some(tx::Instant::At(30))),
                    make_put(&another, b"other", Value::Struct(BTreeMap::new()), Some(tx::Instant::At(i64::MIN)), None),
                    tx::Mutation::Stage {
                        table: table.clone(), def: def.clone(),
                        lease: StageLease { owner: b"builder".to_vec(), expires_at_micros: 120 },
                    },
                    tx::Mutation::Add(bounded.clone()),
                ],
                alternative: Some(tx::Alternative {
                    condition,
                    on_false: vec![
                        make_put(
                            &table, b"fallback", Value::List(vec![Value::Id(vec![5])]),
                            Some(tx::Instant::CommitTime { plus_micros: 4 }), None,
                        ),
                        tx::Mutation::RowDeadline(tx::RowDeadlineEdit {
                            address: tx::RowDeadlineAddress {
                                key: tx::Key { table: table.table_ref(), bytes: rtdb_value::place::row_key(b"home", b"fallback").into() },
                                role: "wake".into(),
                            },
                            edit: rtdb_history::row_deadline::Edit::Set { at_micros: 75 },
                        }),
                    ],
                }),
                within: tx::HistoryWindow::between(Timestamp(10), Timestamp(20)),
            };
            let wire = typed_wire::submit_to_wire(&submit, database, "named", Some(4), proto::SealKind::Exact, None).unwrap();
            assert_eq!(wire.database, "named");
            assert_eq!(wire.database_id.as_ref(), database.0);
            assert_eq!(wire.writer_epoch, Some(4));
            assert_eq!(wire.seal_evidence(), proto::SealKind::Exact);
            assert_eq!(wire.rows.len(), 2);
            let binding = WriterBinding { database, db_log, epoch: WriterEpoch(4) };
            assert_eq!(lower_data_submit(&binding, &wire, wire.encoded_len()).unwrap(), submit);
        }
    }

    #[test]
    fn a_wire_duty_tags_only_the_payload_and_arms_the_custody_wake() {
        use rtdb_adapter_api::typed::duty;
        use rtdb_typed::{duty::{DutyAddress, PAYLOAD, PURPOSE}, model::Value};

        let table = TableName::new("app", "duties").unwrap();
        let address = DutyAddress::new(table.clone(), b"custody".to_vec(), uuid::Uuid::from_u128(1)).unwrap();
        assert!(duty::enroll(&address, Vec::new(), Default::default(), 10).is_err());
        let units = [b"source".to_vec()].into();
        let enrollment = duty::enroll(&address, b"opaque".to_vec(), units, 10).unwrap();
        let rows = typed_wire::submit_rows(&[enrollment.rows]).unwrap();
        let [wake, body] = rows[&table].as_slice() else { panic!("expected both duty rows"); };
        let (wake, body) = (wake.image(), body.image());
        let guard = typed_wire::guard(&enrollment.guard).unwrap();
        assert!(guard.predicate().unwrap().matches(wake));
        assert!(!guard.predicate().unwrap().matches(body));
        assert!(wake.units.is_empty());
        assert_eq!(body.units, std::collections::BTreeSet::from([b"source".to_vec()]));
        assert_eq!(body.columns.get(PAYLOAD), Some(&Value::Binary(b"opaque".to_vec())));
        assert_eq!(wake.place, body.place);
        let applied = lower_mutations(&enrollment.mutations, &rows).unwrap();
        let [tx::Mutation::Put { .. }, tx::Mutation::Put { .. }, tx::Mutation::RowDeadline(deadline)] = applied.as_slice()
            else { panic!("expected two puts and an arming"); };
        assert_eq!(deadline.address.role, PURPOSE);
        assert_eq!(deadline.address.key.bytes.as_ref(), wake.key());
        let proto::mutation::Op::RowDeadline(wire) = enrollment.mutations[2].op.clone().unwrap() else { unreachable!() };
        let fired = proto::RowDueEvent { address: wire.address, ..Default::default() };
        assert_eq!(duty::fired_address(&fired).unwrap(), address);
        let (guard, deletes) = duty::complete(&address, wake, 13).unwrap();
        assert!(matches!(typed_wire::guard(&guard).unwrap(), tx::Guard::Unchanged { since: 13, .. }));
        assert_eq!(lower_mutations(&deletes, &rows).unwrap(), address.row_ids().map(|id| tx::Mutation::Delete {
            table: table.clone(), place: b"custody".to_vec(), id,
        }));
    }

    #[test]
    fn source_place_hold_is_distinct_from_a_hold_at_the_empty_place() {
        let fixed = proto::Hold { id: Bytes::from_static(b"hold"), place: Bytes::new(), source_place: None };
        assert_eq!(lower_hold(&fixed).unwrap().at, tx::HoldAt::Place(Vec::new()));
        let mut source = proto::Hold { source_place: Some(proto::Empty {}), ..fixed };
        assert_eq!(lower_hold(&source).unwrap().at, tx::HoldAt::Source);
        source.place = Bytes::from_static(b"explicit");
        assert!(lower_hold(&source).is_err());
    }
}
