use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_adapter_api::{data::v1 as wire, typed};
use rtdb_history::row_deadline::Edit;
use rtdb_index::total::Overflow;
use rtdb_typed::{
    model::{Defined, Row, TableName, ValidTime},
    submit::{
        HistoryWindow, HoldAt, Instant, Mutation, PutRow, Refusal, SubmitSite, Term, WindowSide,
    },
};
use rtdb_value::{
    coord::{DatabaseId, LogCut, LogId, Version},
    timestamp::Timestamp,
};

use super::{Adapter, Reason, status_reason, stream};
use crate::{Batch, Decision, Receipt, Result};

impl Adapter {
    pub(super) async fn submit_batch(&mut self, batch: &Batch) -> Result<Decision> {
        use wire::submit_reply::Outcome;

        let (mutations, rows, definitions) = encode_mutations(batch, &self.definitions)?;
        let mut retry = self.scope.as_bytes().to_vec();
        retry.push(batch.retry);
        let body = wire::SubmitRequest {
            database: self.target.name.clone(),
            database_id: Bytes::copy_from_slice(&self.target.id),
            writer_epoch: self.target.writer_epoch,
            retry_key: retry.into(),
            guards: batch.guards.iter().map(typed::guard_to_wire).collect(),
            mutations,
            alternative: None,
            within: batch.within.map(window_to_wire),
            rows,
            seal_evidence: wire::SealKind::Exact as i32,
        };
        let request = self.request(stream::iter([body]));
        let mut replies = match self.data.submit(request).await {
            Ok(reply) => reply.into_inner(),
            Err(status) => return Ok(Decision::Refused(cause(status_reason(&status)?)?)),
        };
        let reply = match replies.message().await {
            Ok(reply) => reply.ok_or("empty adapter submit stream")?,
            Err(status) => return Ok(Decision::Refused(cause(status_reason(&status)?)?)),
        };
        if reply.database_id.as_ref() != self.target.id || replies.message().await?.is_some() {
            return Err("expected one reply for the submitted database".into());
        }
        Ok(
            match reply.outcome.ok_or("missing adapter submit outcome")? {
                Outcome::Applied(applied) => {
                    let cut = applied.cut.ok_or("applied receipt lacks its cut")?;
                    let seal = applied
                        .sealed
                        .ok_or("applied receipt lacks its exact seal")?;
                    if applied.frame.is_none()
                        || applied.took_alternative
                        || cut.database_id.as_ref() != self.target.id
                    {
                        return Err("invalid applied receipt".into());
                    }
                    let position = cut.position;
                    if let Some(previous) =
                        self.receipts.insert(position, (cut.clone(), seal.clone()))
                    {
                        assert_eq!(previous, (cut, seal), "an exact receipt changed on replay");
                    }
                    self.definitions = definitions;
                    Decision::Applied(Receipt {
                        position,
                        digest: applied.batch_digest.as_ref().try_into()?,
                        adds: applied
                            .adds
                            .into_iter()
                            .map(|add| add.effective_delta)
                            .collect(),
                    })
                }
                Outcome::Validated(_) => Decision::Validated,
                Outcome::Refusal(refusal) => {
                    let reason = refusal.reason.ok_or("submit refusal lacks its reason")?;
                    let refusal = cause(reason)?;
                    Decision::Refused(
                        match reply
                            .refusal_site
                            .map(wire::SubmitSite::try_from)
                            .transpose()?
                        {
                            Some(wire::SubmitSite::Condition) => refusal.at(SubmitSite::Condition),
                            Some(wire::SubmitSite::Primary) => refusal.at(SubmitSite::Primary),
                            Some(wire::SubmitSite::Alternative) => {
                                refusal.at(SubmitSite::Alternative)
                            }
                            Some(wire::SubmitSite::Unspecified) => {
                                return Err("unspecified submit refusal site".into());
                            }
                            None => refusal,
                        },
                    )
                }
            },
        )
    }
}

fn window_to_wire(window: HistoryWindow) -> wire::HistoryWindow {
    let (not_before, before) = match window {
        HistoryWindow::NotBefore(not_before) => (Some(not_before.0), None),
        HistoryWindow::Before(before) => (None, Some(before.0)),
        HistoryWindow::Between { not_before, before } => (Some(not_before.0), Some(before.0)),
    };
    wire::HistoryWindow {
        not_before_micros: not_before,
        before_micros: before,
    }
}

type Definitions = BTreeMap<TableName, Defined>;

fn encode_mutations(
    batch: &Batch,
    committed: &Definitions,
) -> Result<(Vec<wire::Mutation>, Vec<wire::TableRows>, Definitions)> {
    use wire::mutation::Op;

    let mut definitions = committed.clone();
    let mut rows = BTreeMap::<TableName, Vec<Row>>::new();
    let mut mutations = Vec::new();
    for mutation in &batch.ops {
        let op = match mutation {
            Mutation::Define(def) => {
                definitions.insert(def.table.clone(), Defined::fresh(def.clone()));
                Op::Define(typed::definition_to_wire(def, None))
            }
            Mutation::DefineGoverned { def, visibility } => {
                definitions.insert(def.table.clone(), Defined::fresh(def.clone()));
                Op::Define(typed::definition_to_wire(def, Some(&visibility.column)))
            }
            Mutation::Stage { table, def, lease } => {
                mutations.push(typed::stage_to_wire(table, def, lease));
                continue;
            }
            Mutation::DropTable { table, permit } => {
                definitions.remove(table);
                Op::DropTable(wire::DropTable {
                    table: Some(typed::table_to_wire(table)),
                    permit_digest: Bytes::copy_from_slice(permit),
                })
            }
            Mutation::Put { table, row } => {
                let table_rows = rows.entry(table.clone()).or_default();
                let index = u32::try_from(table_rows.len())?;
                let (row, terms) = put(row);
                table_rows.push(row);
                Op::Put(wire::Put {
                    table: Some(typed::table_to_wire(table)),
                    row: index,
                    terms,
                })
            }
            Mutation::Delete { table, place, id } => Op::Delete(row_id(table, place, id)),
            Mutation::Add(add) => Op::Add(wire::BoundedAdd {
                table: Some(typed::table_to_wire(&add.table)),
                place: Bytes::copy_from_slice(&add.place),
                id: Bytes::copy_from_slice(&add.id),
                column: add.column.clone(),
                delta: add.delta,
                min: add.min,
                max: add.max,
                overflow: match add.overflow {
                    Overflow::Clamp => wire::Overflow::Clamp,
                    Overflow::Refuse => wire::Overflow::Refuse,
                } as i32,
                expires_at_micros: add.expires,
                units_on_create: add
                    .units_on_create
                    .iter()
                    .cloned()
                    .map(Bytes::from)
                    .collect(),
            }),
            Mutation::Erase(erase) => Op::Erase(wire::EraseUnits {
                units: erase.units.iter().cloned().map(Bytes::from).collect(),
                permit_digest: Bytes::copy_from_slice(&erase.permit),
                hold: erase.hold.as_ref().map(|hold| {
                    let (place, source_place) = match &hold.at {
                        HoldAt::Place(place) => (Bytes::copy_from_slice(place), None),
                        HoldAt::Source => (Bytes::new(), Some(wire::Empty {})),
                    };
                    wire::Hold {
                        id: hold.id.clone().into(),
                        place,
                        source_place,
                    }
                }),
            }),
            Mutation::RowDeadline(deadline) => {
                use wire::row_deadline_edit::{Cancel, Edit as Wire, Move};
                let key = &deadline.address.key;
                Op::RowDeadline(wire::RowDeadlineEdit {
                    address: Some(wire::RowDeadlineAddress {
                        table: Some(wire::Table {
                            schema: key.table.schema.clone(),
                            name: key.table.table.clone(),
                        }),
                        row_key: key.bytes.clone(),
                        purpose: deadline.address.role.clone(),
                    }),
                    edit: Some(match deadline.edit {
                        Edit::Set { at_micros } => Wire::SetAtMicros(at_micros),
                        Edit::Move {
                            event_id,
                            at_micros,
                        } => Wire::Move(Move {
                            event_id: Bytes::copy_from_slice(event_id.as_bytes()),
                            at_micros,
                        }),
                        Edit::Cancel { event_id } => Wire::Cancel(Cancel {
                            event_id: Bytes::copy_from_slice(event_id.as_bytes()),
                        }),
                    }),
                })
            }
            Mutation::Retract {
                table,
                place,
                id,
                from,
                to,
            } => {
                let bound = |instant| wire::ValidTimeBound {
                    bound: Some(match instant {
                        Instant::At(at) => wire::valid_time_bound::Bound::AtMicros(at),
                        Instant::CommitTime { plus_micros } => {
                            wire::valid_time_bound::Bound::CommitTimePlusMicros(plus_micros)
                        }
                    }),
                };
                Op::Retract(wire::Retract {
                    row: Some(row_id(table, place, id)),
                    from: from.map(bound),
                    to: to.map(bound),
                })
            }
            Mutation::SweepExpired(_) => {
                return Err("writers sweep expiry through their maintenance port".into());
            }
        };
        mutations.push(wire::Mutation { op: Some(op) });
    }
    let rows = rows
        .into_iter()
        .map(|(table, rows)| {
            let def = definitions
                .get(&table)
                .or_else(|| committed.get(&table))
                .ok_or("missing fixture put definition")?;
            Ok(wire::TableRows {
                table: Some(typed::table_to_wire(&table)),
                arrow_ipc: typed::rows::encode(&def.def, &rows, None)?,
            })
        })
        .collect::<Result<_>>()?;
    Ok((mutations, rows, definitions))
}

fn row_id(table: &TableName, place: &[u8], id: &[u8]) -> wire::RowId {
    wire::RowId {
        table: Some(typed::table_to_wire(table)),
        id: Bytes::copy_from_slice(id),
        place: Bytes::copy_from_slice(place),
    }
}

fn put(row: &PutRow) -> (Row, Vec<wire::CommitTerm>) {
    use wire::commit_term::Term as Wire;

    let mut terms = Vec::new();
    let columns = row
        .columns
        .iter()
        .filter_map(|(column, value)| {
            let term = match value {
                Term::Value(value) => return Some((column.clone(), value.clone())),
                Term::CommitTime { plus_micros } => Wire::CommitTimePlusMicros(*plus_micros),
                Term::CommitPosition => Wire::CommitPosition(wire::Empty {}),
            };
            terms.push(wire::CommitTerm {
                column: column.clone(),
                term: Some(term),
            });
            None
        })
        .collect();
    let mut instant = |column: &str, instant| match instant {
        None => None,
        Some(Instant::At(at)) => Some(at),
        Some(Instant::CommitTime { plus_micros }) => {
            terms.push(wire::CommitTerm {
                column: column.into(),
                term: Some(Wire::CommitTimePlusMicros(plus_micros)),
            });
            None
        }
    };
    let valid = ValidTime {
        from: instant("_valid_from", row.valid_from).unwrap_or(ValidTime::ALWAYS.from),
        to: instant("_valid_to", row.valid_to),
    };
    let expires = instant("_expires", row.expires);
    (
        Row {
            id: row.id.clone(),
            place: row.place.clone(),
            units: row.units.clone(),
            valid,
            expires,
            columns,
        },
        terms,
    )
}

fn cause(reason: Reason) -> Result<Refusal> {
    let ordinal = |value: Option<u32>| -> Result<usize> {
        Ok(value.ok_or("missing refusal ordinal")? as usize)
    };
    Ok(match reason {
        Reason::OutsideWindow(window) => Refusal::OutsideWindow(
            match wire::refusal::outside_window::Side::try_from(window.side)? {
                wire::refusal::outside_window::Side::Early => WindowSide::Early,
                wire::refusal::outside_window::Side::Late => WindowSide::Late,
                wire::refusal::outside_window::Side::Unspecified => {
                    return Err("missing history window side".into());
                }
            },
        ),
        Reason::NotAfterPredecessor(reason) => Refusal::NotAfterPredecessor {
            predecessor: Timestamp(
                reason
                    .predecessor_micros
                    .ok_or("missing predecessor time")?,
            ),
        },
        Reason::LeadsTooFar(_) => Refusal::LeadsTooFar,
        Reason::ClockExhausted(_) => Refusal::ClockExhausted,
        Reason::BasisRetired(reason) => Refusal::BasisRetired {
            guard: ordinal(reason.guard_index)?,
            floor: Version(reason.floor.ok_or("missing retired floor")?),
        },
        Reason::BasisAfterPredecessor(reason) => Refusal::BasisAfterPredecessor {
            guard: reason.guard_index as usize,
            predecessor: Version(reason.predecessor),
        },
        Reason::AssertFailed(reason) => Refusal::AssertFailed {
            guard: reason.guard_index as usize,
        },
        Reason::CounterBound(reason) => Refusal::CounterBound {
            mutation: reason.mutation_index as usize,
        },
        Reason::CounterType(reason) => Refusal::CounterType {
            mutation: reason.mutation_index as usize,
        },
        Reason::Expired(reason) => Refusal::Expired {
            mutation: ordinal(reason.mutation_index)?,
        },
        Reason::RowAbsent(reason) => Refusal::RowAbsent {
            mutation: ordinal(reason.mutation_index)?,
        },
        Reason::UnknownTable(reason) => Refusal::UnknownTable {
            table: typed::table(reason.table.as_ref())?,
        },
        Reason::IndexBuilding(reason) => Refusal::IndexBuilding {
            mutation: reason.mutation_index as usize,
            coverage: typed::coverage(
                reason
                    .coverage
                    .as_ref()
                    .ok_or("index building lacks coverage")?,
            ),
        },
        Reason::StageHeld(reason) => Refusal::StageHeld {
            mutation: reason.mutation_index as usize,
            owner: reason.owner.to_vec(),
        },
        Reason::InvalidMutation(reason) => Refusal::InvalidMutation {
            mutation: reason.mutation_index as usize,
        },
        Reason::IncompatibleDefinition(reason) => Refusal::IncompatibleDefinition {
            mutation: reason.mutation_index as usize,
            table: typed::table(reason.table.as_ref())?,
        },
        Reason::RetryUnverifiable(reason) => Refusal::RetryUnverifiable {
            position: Version(reason.position),
        },
        Reason::KeyConflict(_) => Refusal::KeyConflict,
        Reason::KeyExpired(_) => Refusal::KeyExpired,
        Reason::Erased(reason) => Refusal::Erased {
            mutation: ordinal(reason.mutation_index)?,
            unit: reason.unit.to_vec(),
        },
        Reason::LogRegressed(reason) => {
            let head = reason.head.ok_or("regression lacks head")?;
            Refusal::HistoryRegressed {
                head: rtdb_typed::submit::Head {
                    cut: LogCut {
                        log: LogId::of(
                            DatabaseId::from_slice(&head.database_id)
                                .ok_or("invalid head database")?,
                        ),
                        through: Version(head.position),
                    },
                    time: head.time_micros.map(Timestamp),
                },
            }
        }
        Reason::ProtectedRowUnreadable(_) => Refusal::ProtectedRowUnreadable,
        Reason::InvalidReadWitness(_) => Refusal::InvalidReadWitness,
        Reason::ErasedAggregateField(_) => Refusal::ErasedAggregateField,
        other => return Err(format!("unexpected submit refusal {other:?}").into()),
    })
}

#[cfg(test)]
mod tests {
    use rtdb_adapter_server::protocol::{SubmitResult, complete_submit};
    use rtdb_typed::submit::{Head, Recorded};

    use crate::{RefusalKind, refusal_catalogue};

    use super::*;

    #[test]
    fn server_carries_the_refusal_catalogue_and_its_structured_payloads() {
        let database = DatabaseId([1; 16]);
        let head = Head {
            cut: LogCut {
                log: LogId::of(database),
                through: Version(2),
            },
            time: Some(Timestamp(10)),
        };
        for (kind, refusal) in refusal_catalogue() {
            let SubmitResult::Refused {
                recorded_at,
                reason,
                site,
            } = complete_submit(
                database,
                Recorded::Refused {
                    head,
                    cause: refusal.clone(),
                },
            )
            else {
                panic!("{kind:?} did not produce an adapter refusal");
            };
            assert_eq!(recorded_at.unwrap().position, 2);
            match kind {
                RefusalKind::RowDeadline => assert!(matches!(reason, Reason::InvalidRequest(_))),
                RefusalKind::InvalidKey | RefusalKind::EvidenceUnavailable => {
                    assert!(matches!(reason, Reason::IncompleteHistory(_)))
                }
                RefusalKind::At => {
                    assert_eq!(site, Some(wire::SubmitSite::Alternative));
                    assert_eq!(&cause(reason).unwrap(), refusal.site_and_cause().1);
                }
                _ => {
                    assert_eq!(site, None);
                    assert_eq!(cause(reason).unwrap(), refusal, "{kind:?}");
                }
            }
        }
    }
}
