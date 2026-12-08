//! The typed change feed's projection of a database's touches, shared by the attached feed and the sealed feed, and
//! the refusals and seals the adapter routes share.
//!
//! A page reads each selected table's touches after the cursor under the table's definition, matches them against
//! each selection's places and filter, and pages them by batch, or returns the marker of the restore the cursor sits
//! in.

use std::collections::BTreeMap;

use rtdb_session::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, retained_changes::feed::{Poll, Wait}};
use rtdb_tx::typed::model::{Defined, Row, TableName};
use rtdb_value::labels::LabelScope;

use crate::protocol::{ChangePoll, DatabaseId, Outcome, RowChangeResponse, proto::{self, refusal::Reason}, typed_rows, typed_wire};

/// The groups one change page selects when the request names no smaller limit.
const MAX_CHANGE_GROUPS: usize = 1024;

/// The head a typed change page reads: an attached database's, or a terminally sealed history's.
#[async_trait::async_trait]
pub trait TypedChangeSource: Send + Sync {
    /// The definition of a typed table at the head; an undefined table is refused `UnknownTable`.
    async fn definition(&self, table: &TableName) -> Outcome<Defined>;

    /// The touches of one table the request selects.
    async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges>;
}

/// One typed change page's selection: the selections, the exclusive cursor, the optional inclusive upper cut and the
/// group limit (zero selects the server default).
pub struct TypedChangesRead<'a> {
    pub selections: &'a [proto::Selection],
    pub after: u64,
    pub through: Option<u64>,
    pub limit_groups: u32,
}

/// One selected event before its group is encoded.
struct Selected {
    selection: u32,
    table: TableName,
    place: Vec<u8>,
    id: Vec<u8>,
    event: SelectedEvent,
}

enum SelectedEvent {
    Put(Row),
    Touched,
    Delete,
    Erased,
}

/// The typed change page `read` selects from `source`, read as `scope` reads it, or as an unscoped principal does.
pub async fn project_typed_changes(
    source: &dyn TypedChangeSource,
    database: DatabaseId,
    scope: Option<LabelScope>,
    read: TypedChangesRead<'_>,
    wait: Wait,
) -> Outcome<ChangePoll> {
    let selections = read.selections.iter().map(typed_wire::selection).collect::<Result<Vec<_>, _>>()
        .map_err(|_| Reason::InvalidPredicate(proto::Empty {}))?;
    let mut tables = BTreeMap::new();
    for selection in &selections {
        if tables.contains_key(&selection.table) { continue; }
        let def = source.definition(&selection.table).await?;
        tables.insert(selection.table.clone(), def);
    }
    let mut seen = u64::MAX;
    let mut through = u64::MAX;
    let mut touched = Vec::with_capacity(tables.len());
    let mut times = BTreeMap::new();
    for name in tables.keys() {
        let changes = source.touches(AdapterChangesRequest {
            table: name.table_ref(), ranges: Vec::new(), after: read.after, through: read.through, scope: scope.clone(),
        }).await?;
        match changes {
            AdapterChanges::Restored { cap, at, cap_time } => {
                return Ok(Poll::Ready(RowChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) }));
            }
            AdapterChanges::Expired { floor, floor_time, last_restore } => {
                let floor = proto::Cut { database_id: database.to_wire(), position: floor, time_micros: floor_time.map(|time| time.0) };
                return Err(cursor_expired(floor, last_restore));
            }
            AdapterChanges::Touches { seen: table_seen, through: table_through, touches, times: table_times } => {
                seen = seen.min(table_seen);
                through = through.min(table_through);
                times.extend(table_times);
                touched.push((name, touches));
            }
        }
    }
    if read.through.is_some_and(|requested| requested > seen) {
        return match wait {
            Wait::BeforeDeadline => Ok(Poll::Pending { observed: seen }),
            Wait::Immediate | Wait::Expired => Err(Reason::Unindexed(proto::Empty {})),
        };
    }
    let incomplete = || Reason::IncompleteHistory(proto::Empty {});
    let mut groups = BTreeMap::<u64, Vec<Selected>>::new();
    for (name, touches) in touched {
        let def = &tables[name];
        for touch in touches {
            if touch.at <= read.after || touch.at > through || !touch.visible || touch.withheld { continue; }
            // A typed row's storage key names its place and id.
            let (place, id) = rtdb_tx::typed::model::split_key(&touch.key).ok_or_else(incomplete)?;
            let row = match &touch.change {
                AdapterChange::Put { cells, valid } => {
                    let row = rtdb_tx::typed::cells::row(def, &touch.key, *valid, cells).map_err(|_| incomplete())?;
                    let live = row.expires.is_none_or(|expires| times.get(&touch.at).is_none_or(|time| expires > time.0));
                    if !live { continue; }
                    Some(row)
                }
                AdapterChange::Delete | AdapterChange::Erase { .. } => None,
            };
            for (index, selection) in selections.iter().enumerate().filter(|(_, selection)| selection.table == *name) {
                let event = match (&touch.change, &row) {
                    (AdapterChange::Put { .. }, Some(row)) => {
                        let placed = selection.admits(&row.place);
                        if !placed || selection.filter.as_ref().is_some_and(|filter| !filter.matches(row)) { continue; }
                        if selection.ids_only { SelectedEvent::Touched } else { SelectedEvent::Put(row.clone()) }
                    }
                    (AdapterChange::Put { .. }, None) => continue,
                    (AdapterChange::Delete | AdapterChange::Erase { .. }, _) => {
                        if !selection.admits(place) { continue; }
                        if matches!(touch.change, AdapterChange::Delete) { SelectedEvent::Delete } else { SelectedEvent::Erased }
                    }
                };
                groups.entry(touch.at).or_default().push(Selected {
                    selection: u32::try_from(index).expect("at most 64 selections"),
                    table: name.clone(),
                    place: place.to_vec(),
                    id: id.to_vec(),
                    event,
                });
            }
        }
    }
    let limit = std::num::NonZeroUsize::new(read.limit_groups as usize).map_or(MAX_CHANGE_GROUPS, |limit| limit.get().min(MAX_CHANGE_GROUPS));
    if groups.len() > limit {
        let last = *groups.keys().nth(limit - 1).expect("a group within the limit");
        groups.retain(|at, _| *at <= last);
        through = last;
    }
    if groups.is_empty() && read.through.is_none() && through == read.after && wait == Wait::BeforeDeadline {
        return Ok(Poll::Pending { observed: seen });
    }
    let time = times.get(&through).ok_or_else(incomplete)?;
    let groups = groups.into_iter().map(|(at, selected)| encode_group(at, selected, &tables)).collect::<Outcome<Vec<_>>>()?;
    let page = proto::RowChangePage {
        after: read.after,
        through: Some(proto::Cut { database_id: database.to_wire(), position: through, time_micros: (through > 0).then_some(time.0) }),
        groups,
        sealed: None,
    };
    Ok(Poll::Ready(RowChangeResponse::Page(page)))
}

/// One batch's selected events, with its put rows as one Arrow stream per table in event order.
fn encode_group(at: u64, selected: Vec<Selected>, tables: &BTreeMap<TableName, Defined>) -> Outcome<proto::RowChangeGroup> {
    use proto::row_event::Event;

    let mut rows = BTreeMap::<TableName, Vec<Row>>::new();
    let mut order = Vec::new();
    let mut events = Vec::with_capacity(selected.len());
    for Selected { selection, table, place, id, event } in selected {
        let event = match event {
            SelectedEvent::Put(row) => {
                let table_rows = rows.entry(table.clone()).or_insert_with(|| { order.push(table.clone()); Vec::new() });
                table_rows.push(row);
                Event::Put(u32::try_from(table_rows.len() - 1).unwrap_or(u32::MAX))
            }
            SelectedEvent::Touched => Event::Touched(proto::Empty {}),
            SelectedEvent::Delete => Event::Delete(proto::Empty {}),
            SelectedEvent::Erased => Event::Erased(proto::Empty {}),
        };
        events.push(proto::RowEvent {
            selection,
            table: Some(typed_wire::table_to_wire(&table)),
            place: place.into(),
            id: id.into(),
            event: Some(event),
        });
    }
    let rows = order.into_iter().map(|table| {
        let arrow_ipc = typed_rows::encode(&tables[&table].def, &rows[&table], None).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
        Ok(proto::TableRows { table: Some(typed_wire::table_to_wire(&table)), arrow_ipc })
    }).collect::<Outcome<Vec<_>>>()?;
    Ok(proto::RowChangeGroup { at, events, rows })
}

/// The refusal of a cursor below the floor, with the newest restore it missed, or the confirmation that it missed none.
pub fn cursor_expired(floor: proto::Cut, last_restore: Option<rtdb_session::feeds::ExpiredRestore>) -> Reason {
    use proto::refusal::cursor_expired::Restores;
    let restores = match last_restore {
        Some(restore) => Restores::LastRestore(proto::ChangesRestored {
            cap: Some(restore.cap),
            at: Some(restore.at),
            cap_time_micros: restore.cap_time.map(|time| time.0),
        }),
        None => Restores::NoRestore(proto::Empty {}),
    };
    Reason::CursorExpired(proto::refusal::CursorExpired { floor: Some(floor), restores: Some(restores) })
}

/// `exact` as a reply carries it, its genesis inlined so that it verifies with nothing else, or `SealUnavailable`.
pub fn sealed_exactly(exact: Option<rtdb_log::writer_seal::WriterSeal>, cut: &proto::Cut) -> Outcome<proto::SealEvidence> {
    let unavailable = || Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut.clone()) });
    let exact = exact.filter(|exact| exact.seal.is_some()).ok_or_else(unavailable)?;
    Ok(crate::protocol::seal_evidence::seal_evidence(&exact.genesis, exact.seal.as_ref(), proto::SealKind::Exact))
}
