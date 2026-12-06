use bytes::Bytes;
use rtdb_tx::adapter_request as tx;
use {rtdb_value::{id::TableRef, timestamp::Timestamp}, rtdb_budget::kernel::Digest};
use tonic::Status;

use crate::protocol::{DatabaseId, Outcome, Rows, SubmitResult, WriterBinding, proto};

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

#[cfg(test)]
enum SubmitDecision {
    Reply(SubmitResult),
    Append(rtdb_tx::adapter::PreparedBatch),
}

/// Resolve a lowered request against the predecessor confirmed by the writer.
/// A predecessor in another log than the binding's has superseded it and refuses `Fenced`.
#[cfg(test)]
fn resolve_submit(
    writer: &WriterBinding,
    predecessor: &impl tx::Predecessor,
    principal: Digest,
    request: &tx::Submit,
    observed: Timestamp,
    lead_micros: u64,
) -> Outcome<SubmitDecision> {
    if predecessor.head().cut.database_id != writer.db_log
        || request.database_id != writer.db_log.0
    {
        return Err(proto::refusal::Reason::Fenced(proto::refusal::Fenced {
            epoch: None,
        }));
    }
    let database = writer.database;
    match rtdb_tx::adapter::resolve(predecessor, principal, request, observed, lead_micros)
        .map_err(|refusal| submit_refusal(database, refusal))?
    {
        rtdb_tx::adapter::Resolution::Replay(recorded) => {
            Ok(SubmitDecision::Reply(complete_submit(database, recorded)))
        }
        rtdb_tx::adapter::Resolution::Validated {
            head,
            branch,
            requested,
        } => Ok(SubmitDecision::Reply(SubmitResult::Validated(
            proto::Validated {
                cut: Some(cut(database, head)),
                took_alternative: branch == tx::Branch::Alternative,
                requested_micros: Some(requested.0),
            },
        ))),
        rtdb_tx::adapter::Resolution::Append(batch) => Ok(SubmitDecision::Append(batch)),
    }
}

/// Convert the outcome of an already applied record or a retained receipt of `database`.
pub fn complete_submit(database: DatabaseId, recorded: tx::Recorded) -> SubmitResult {
    match recorded {
        tx::Recorded::Applied {
            head,
            branch,
            batch_digest,
            saturating_adds,
            row_deadlines,
        } => SubmitResult::Applied(proto::Applied {
            cut: Some(cut(database, head)),
            took_alternative: branch == tx::Branch::Alternative,
            batch_digest: Bytes::copy_from_slice(&batch_digest),
            sealed: None,
            saturating_adds: saturating_adds.into_iter().map(|add| proto::SaturatingAddResult {
                mutation_ordinal: add.mutation_ordinal,
                effective_delta: add.effective_delta,
                crossed: add.crossed,
            }).collect(),
            row_deadlines: row_deadlines.into_iter().map(|edit| proto::RowDeadlineEdited {
                mutation_ordinal: edit.mutation_ordinal,
                address: Some(proto::RowDeadlineAddress {
                    table: Some(proto::Table { schema: edit.address.key.table.schema, name: edit.address.key.table.table }),
                    row_key: edit.address.key.bytes,
                    purpose: edit.address.role,
                }),
                outcome: Some(match edit.armed {
                    Some(armed) => proto::row_deadline_edited::Outcome::Armed(proto::ArmedRowDeadline {
                        at_millis: armed.at_millis,
                        event_id: Bytes::copy_from_slice(armed.event_id.as_bytes()),
                        edit_generation: Bytes::copy_from_slice(armed.event_id.as_bytes()),
                    }),
                    None => proto::row_deadline_edited::Outcome::Cancelled(proto::Empty {}),
                }),
            }).collect(),
        }),
        tx::Recorded::Refused { head, cause } => SubmitResult::RecordedRefusal {
            cut: cut(database, head),
            reason: submit_refusal(database, cause),
        },
    }
}

/// The reply to a submission the ordered transaction pipeline answered or recorded, from the receipt it returned.
/// A receipt from another database or without an adapter outcome leaves the outcome unknown.
pub fn receipt_submit(
    database: DatabaseId,
    receipt: &rtdb_tx::adapter_request::AdapterReceipt,
) -> Outcome<SubmitResult> {
    use {rtdb_budget::kernel::Cut, rtdb_value::position::Pos};

    let unavailable = || proto::refusal::Reason::Unavailable(proto::Empty {});
    if receipt.basis.database_id() != database.0 {
        return Err(unavailable());
    }
    let db_log = rtdb_budget::kernel::log_database_id(database.0);
    let applied = tx::Head {
        cut: Cut {
            database_id: db_log,
            through: Pos(receipt.basis.position()),
        },
        time: Some(receipt.system_time),
    };
    match &receipt.adapter {
        Some(tx::Evidence::Validated {
            head,
            branch,
            requested,
        }) if head.cut.database_id == db_log => Ok(SubmitResult::Validated(proto::Validated {
            cut: Some(cut(database, *head)),
            took_alternative: *branch == tx::Branch::Alternative,
            requested_micros: Some(requested.0),
        })),
        Some(tx::Evidence::Unrecorded(refusal)) => Err(submit_refusal(database, *refusal)),
        Some(evidence) => evidence
            .recorded(applied)
            .map(|recorded| complete_submit(database, recorded))
            .ok_or_else(unavailable),
        None => Err(unavailable()),
    }
}

fn cut(database: DatabaseId, head: tx::Head) -> proto::Cut {
    proto::Cut {
        database_id: database.to_wire(),
        position: head.cut.through.0,
        time_micros: head.time.map(|time| time.0),
    }
}

fn submit_refusal(database: DatabaseId, refusal: tx::Refusal) -> proto::refusal::Reason {
    use proto::{
        Empty,
        refusal::{self, Reason},
    };

    let index = |index: usize| u32::try_from(index).ok();
    match refusal {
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
        tx::Refusal::RowDeadline { mutation } => Reason::Unsupported(refusal::Unsupported {
            feature: format!("invalid row deadline edit at mutation {mutation}"),
        }),
        tx::Refusal::RetryUnverifiable { position } => {
            Reason::RetryUnverifiable(refusal::RetryUnverifiable {
                position: position.0,
            })
        }
        tx::Refusal::KeyConflict => Reason::KeyConflict(Empty {}),
        tx::Refusal::KeyExpired => Reason::KeyExpired(Empty {}),
        tx::Refusal::InvalidKey | tx::Refusal::EvidenceUnavailable => {
            Reason::IncompleteHistory(Empty {})
        }
        tx::Refusal::HistoryRegressed { head } => {
            Reason::LogRegressed(refusal::LogRegressed {
                head: Some(cut(database, head)),
            })
        }
    }
}

/// Lower a data-only program for the bound writer's log while retaining its Arrow byte buffers.
/// A permit-backed operation in either branch requires the ordered control port.
pub fn lower_data_submit(
    writer: &WriterBinding,
    request: &proto::SubmitRequest,
    rows: &Rows,
) -> Result<tx::Submit, DataSubmitError> {
    use proto::alternative::Condition;

    crate::protocol::validate::submit(request, rows, 0).map_err(|error| match error {
        super::validate::SubmitError::Malformed(status) => DataSubmitError::Malformed(status),
        super::validate::SubmitError::EnvelopeExceeded => DataSubmitError::EnvelopeExceeded,
    })?;
    writer
        .database
        .admit(&request.database_id)
        .map_err(|_| Status::invalid_argument("adapter submission names another database"))?;
    let invalid = || Status::invalid_argument("invalid adapter submission");
    let alternative = request
        .alternative
        .as_ref()
        .map(|alternative| {
            let condition = match alternative.condition.as_ref().ok_or_else(invalid)? {
                Condition::Assert(guard) => tx::Condition::Assert(lower_guard(guard, rows)?),
                Condition::Add(add) => tx::Condition::Add(lower_add(add, rows)?),
                Condition::AddGroup(group) => {
                    let adds = group
                        .adds
                        .iter()
                        .map(|add| lower_add(add, rows))
                        .collect::<Result<Vec<_>, _>>()?;
                    tx::Condition::AddGroup(tx::BoundedAddGroup::new(adds).ok_or_else(invalid)?)
                }
                Condition::AssertAll(group) => {
                    let guards = group
                        .guards
                        .iter()
                        .map(|guard| lower_guard(guard, rows))
                        .collect::<Result<Vec<_>, _>>()?;
                    tx::Condition::AssertAll(tx::AssertionGroup::new(guards).ok_or_else(invalid)?)
                }
            };
            Ok::<_, DataSubmitError>(tx::Alternative {
                condition,
                on_false: lower_mutations(&alternative.on_false, rows)?,
            })
        })
        .transpose()?;
    Ok(tx::Submit {
        database_id: writer.db_log.0,
        retry_key: request.retry_key.to_vec(),
        requested: Timestamp(request.requested_micros.ok_or_else(invalid)?),
        guards: request
            .guards
            .iter()
            .map(|guard| lower_guard(guard, rows))
            .collect::<Result<_, _>>()?,
        ops: lower_mutations(&request.mutations, rows)?,
        alternative,
        anchor: request.anchor.as_ref().map(lower_anchor),
    })
}

/// A submission's anchor as the native request names one: its locality value is the adapter's opaque bytes.
fn lower_anchor(anchor: &proto::Anchor) -> rtdb_tx::transaction_api::request::Anchor {
    rtdb_tx::transaction_api::request::Anchor {
        group: anchor.group.clone(),
        locality: rtdb_value::id::EntityId::Binary(anchor.locality.to_vec()),
    }
}

/// An anchored submission is refused `Unsupported{rtdb.place/anchor-unsupported}` until the adapter receipt path is
/// placed (SHARD-v1 §11 F8); its anchor is still lowered and fingerprinted. An unanchored one passes unchanged.
pub fn refuse_anchored(submit: &tx::Submit) -> Result<(), proto::refusal::Reason> {
    match submit.anchor {
        None => Ok(()),
        Some(_) => Err(proto::refusal::Reason::Unsupported(proto::refusal::Unsupported {
            feature: rtdb_tx::transact::ANCHOR_UNSUPPORTED.into(),
        })),
    }
}

fn lower_key(key: &proto::Key, rows: &Rows) -> Result<(tx::Key, Option<Bytes>), Status> {
    let table = lower_table(key.table.as_ref())?;
    let (key, value) = rows
        .shared_bytes(key.row as usize)
        .ok_or_else(|| Status::invalid_argument("missing adapter row"))?;
    Ok((tx::Key { table, bytes: key }, value))
}

fn lower_table(table: Option<&proto::Table>) -> Result<TableRef, Status> {
    let table = table.ok_or_else(|| Status::invalid_argument("missing adapter table"))?;
    Ok(TableRef::new(&table.schema, &table.name))
}

fn lower_guard(guard: &proto::Guard, rows: &Rows) -> Result<tx::Guard, Status> {
    use proto::guard::Predicate;

    match &guard.predicate {
        Some(Predicate::Unchanged(unchanged)) => {
            let invalid = || Status::invalid_argument("invalid adapter guard range");
            let range = unchanged.range.as_ref().ok_or_else(invalid)?;
            Ok(tx::Guard::Unchanged {
                table: lower_table(range.table.as_ref())?,
                range: tx::ByteRange::new(
                    range.start.to_vec(),
                    range.end.as_ref().map(|end| end.to_vec()),
                )
                .ok_or_else(invalid)?,
                since: unchanged.since,
            })
        }
        Some(Predicate::Absent(key)) => Ok(tx::Guard::Absent(lower_key(key, rows)?.0)),
        None => Err(Status::invalid_argument("missing adapter guard")),
    }
}

fn lower_add(add: &proto::BoundedAdd, rows: &Rows) -> Result<tx::BoundedAdd, Status> {
    let key = add
        .key
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("missing adapter counter key"))?;
    Ok(tx::BoundedAdd {
        key: lower_key(key, rows)?.0,
        delta: add.delta,
        min: add.min,
        max: add.max,
    })
}

fn lower_saturating_add(add: &proto::SaturatingBoundedAdd, rows: &Rows) -> Result<tx::SaturatingBoundedAdd, Status> {
    let key = add.key.as_ref().ok_or_else(|| Status::invalid_argument("missing adapter counter key"))?;
    let crossing = add.crossing.as_ref().map(|crossing| {
        let put = crossing.put.as_ref().ok_or_else(|| Status::invalid_argument("missing adapter crossing key"))?;
        let (put, value) = lower_key(put, rows)?;
        let value = value.ok_or_else(|| Status::invalid_argument("missing adapter crossing value"))?;
        Ok::<_, Status>(tx::CounterCrossing { at: crossing.at, put, value })
    }).transpose()?;
    Ok(tx::SaturatingBoundedAdd {
        key: lower_key(key, rows)?.0,
        requested_delta: add.requested_delta,
        min: add.min,
        max: add.max,
        if_predecessor_at_least: add.if_predecessor_at_least,
        crossing,
    })
}

fn lower_row_deadline(edit: &proto::RowDeadlineEdit) -> Result<tx::RowDeadlineEdit, Status> {
    use proto::row_deadline_edit::Edit as Wire;
    use rtdb_log::deadline::row::Edit;
    let invalid = || Status::invalid_argument("invalid row deadline");
    let address = edit.address.as_ref().ok_or_else(invalid)?;
    let table = address.table.as_ref().ok_or_else(invalid)?;
    let event = |bytes: &[u8]| uuid::Uuid::from_slice(bytes).map_err(|_| invalid());
    Ok(tx::RowDeadlineEdit {
        address: tx::RowDeadlineAddress {
            key: tx::Key { table: TableRef::new(&table.schema, &table.name), bytes: address.row_key.clone() },
            role: address.purpose.clone(),
        },
        edit: match edit.edit.as_ref().ok_or_else(invalid)? {
            Wire::SetAtMillis(at_millis) => Edit::Set { at_millis: *at_millis },
            Wire::Move(value) => Edit::Move { event_id: event(&value.event_id)?, at_millis: value.at_millis },
            Wire::Cancel(value) => Edit::Cancel { event_id: event(&value.event_id)? },
        },
    })
}

fn lower_mutations(
    mutations: &[proto::Mutation],
    rows: &Rows,
) -> Result<Vec<tx::Op>, DataSubmitError> {
    use proto::mutation::Op;

    mutations
        .iter()
        .map(|mutation| match &mutation.op {
            Some(Op::Put(put)) => {
                let (key, value) = lower_key(put, rows)?;
                Ok(tx::Op::Put {
                    key,
                    value: value
                        .ok_or_else(|| Status::invalid_argument("missing adapter value"))?,
                })
            }
            Some(Op::Delete(delete)) => Ok(tx::Op::Delete(lower_key(delete, rows)?.0)),
            Some(Op::Add(add)) => Ok(tx::Op::Add(lower_add(add, rows)?)),
            Some(Op::SaturatingAdd(add)) => Ok(tx::Op::SaturatingAdd(lower_saturating_add(add, rows)?)),
            Some(Op::RowDeadline(edit)) => Ok(tx::Op::RowDeadline(lower_row_deadline(edit)?)),
            Some(Op::Floor(_) | Op::DropTable(_)) => {
                Err(DataSubmitError::RequiresOrderedControl)
            }
            None => Err(Status::invalid_argument("missing adapter mutation").into()),
        })
        .collect()
}

#[cfg(test)]
mod tests;
