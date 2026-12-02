use bytes::Bytes;
use rtdb_tx::adapter as tx;
use rtdb_types::{TableRef, Timestamp, kernel::Digest};
use tonic::Status;

use crate::{Outcome, Rows, SubmitResult, proto};

#[derive(Debug)]
pub enum DataSubmitError {
    Malformed(Status),
    RequiresOrderedControl,
}

impl From<Status> for DataSubmitError {
    fn from(error: Status) -> Self {
        Self::Malformed(error)
    }
}

pub enum SubmitDecision {
    Reply(SubmitResult),
    Append(tx::PreparedBatch),
}

/// Resolve a lowered request against the predecessor confirmed by the writer.
pub fn resolve_submit(
    predecessor: &impl tx::Predecessor,
    principal: Digest,
    request: &tx::Submit,
    observed: Timestamp,
    lead_micros: u64,
) -> Outcome<SubmitDecision> {
    if predecessor.head().cut.incarnation.0 != request.incarnation {
        return Err(proto::refusal::Reason::IncarnationMismatch(proto::Empty {}));
    }
    match tx::resolve(predecessor, principal, request, observed, lead_micros)
        .map_err(submit_refusal)?
    {
        tx::Resolution::Replay(recorded) => Ok(SubmitDecision::Reply(complete_submit(recorded))),
        tx::Resolution::Validated {
            head,
            branch,
            requested,
        } => Ok(SubmitDecision::Reply(SubmitResult::Validated(
            proto::Validated {
                cut: Some(cut(head)),
                took_alternative: branch == tx::Branch::Alternative,
                requested_micros: Some(requested.0),
            },
        ))),
        tx::Resolution::Append(batch) => Ok(SubmitDecision::Append(batch)),
    }
}

/// Convert the outcome of an already applied record or a retained receipt.
pub fn complete_submit(recorded: tx::Recorded) -> SubmitResult {
    match recorded {
        tx::Recorded::Applied {
            head,
            branch,
            batch_digest,
        } => SubmitResult::Applied(proto::Applied {
            cut: Some(cut(head)),
            took_alternative: branch == tx::Branch::Alternative,
            batch_digest: Bytes::copy_from_slice(&batch_digest),
        }),
        tx::Recorded::Refused { head, cause } => SubmitResult::RecordedRefusal {
            cut: cut(head),
            reason: submit_refusal(cause),
        },
    }
}

fn cut(head: tx::Head) -> proto::Cut {
    proto::Cut {
        incarnation: Bytes::copy_from_slice(&head.cut.incarnation.0),
        position: head.cut.through.0,
        time_micros: head.time.map(|time| time.0),
    }
}

fn submit_refusal(refusal: tx::Refusal) -> proto::refusal::Reason {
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
            Reason::JournalRegressed(refusal::JournalRegressed {
                head: Some(cut(head)),
            })
        }
    }
}

/// Lower a data-only program while retaining its Arrow byte buffers.
/// A permit-backed operation in either branch requires the ordered control port.
pub fn lower_data_submit(
    request: &proto::SubmitRequest,
    rows: &Rows,
) -> Result<tx::Submit, DataSubmitError> {
    use proto::alternative::Condition;

    crate::validate::submit(request, rows)?;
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
        incarnation: request
            .incarnation
            .as_ref()
            .try_into()
            .map_err(|_| invalid())?,
        retry_key: request.retry_key.to_vec(),
        requested: Timestamp(request.requested_micros.ok_or_else(invalid)?),
        guards: request
            .guards
            .iter()
            .map(|guard| lower_guard(guard, rows))
            .collect::<Result<_, _>>()?,
        ops: lower_mutations(&request.mutations, rows)?,
        alternative,
    })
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
            Some(Op::Erase(_) | Op::Floor(_) | Op::DropTable(_)) => {
                Err(DataSubmitError::RequiresOrderedControl)
            }
            None => Err(Status::invalid_argument("missing adapter mutation").into()),
        })
        .collect()
}

#[cfg(test)]
mod tests;
