//! The typed change feed's projection of a database's touches, shared by the live feed and the sealed feed, and the
//! refusals and seals the adapter routes share.
//!
//! A page reads the touches after the cursor of each table an interest reads, under the table's definition: only the
//! key ranges of the interests' places, unless an interest on the table follows every place or a place family. It finds
//! the interests that read each touched row through the feed's interest index, matches their filters, and pages the
//! events by batch, or returns the marker of the restore the cursor sits in.

use std::collections::BTreeMap;

use rtdb_session::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
use rtdb_tx::typed::model::{Defined, Row, TableName};
use rtdb_value::labels::LabelScope;

use crate::protocol::{
    DatabaseId, Outcome, RowChangeResponse, interests::{InterestId, InterestIndex, TableRead}, proto::{self, refusal::Reason},
    typed_rows, typed_wire,
};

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

/// One typed change page's selection: the feed's interests, the exclusive cursor, the optional inclusive upper cut and
/// the group limit (zero selects the server default).
pub struct TypedChangesRead<'a> {
    pub interests: &'a InterestIndex,
    pub after: u64,
    pub through: Option<u64>,
    pub limit_groups: u32,
}

/// One selected event before its group is encoded.
struct Selected {
    interest: InterestId,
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

/// The typed change page `read` selects from `source`, read as `scope` reads it, or as an unscoped principal does. A
/// page reaching past the head is refused `Unindexed`; an index with no interest reads no table and is refused
/// `InvalidRequest`.
pub async fn project_typed_changes(
    source: &dyn TypedChangeSource,
    database: DatabaseId,
    scope: Option<LabelScope>,
    read: TypedChangesRead<'_>,
) -> Outcome<RowChangeResponse> {
    if read.interests.is_empty() {
        return Err(Reason::InvalidRequest(proto::Empty {}));
    }
    let mut tables = BTreeMap::new();
    for table in read.interests.tables() {
        let def = source.definition(table).await?;
        tables.insert(table.clone(), def);
    }
    let mut seen = u64::MAX;
    let mut through = u64::MAX;
    let mut touched = Vec::with_capacity(tables.len());
    let mut times = BTreeMap::new();
    for name in tables.keys() {
        let ranges = match read.interests.table_read(name) {
            TableRead::Whole => Vec::new(),
            TableRead::Places(ranges) => ranges,
        };
        let changes = source.touches(AdapterChangesRequest {
            table: name.table_ref(), ranges, after: read.after, through: read.through, scope: scope.clone(),
        }).await?;
        match changes {
            AdapterChanges::Restored { cap, at, cap_time } => {
                return Ok(RowChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) });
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
        return Err(Reason::Unindexed(proto::Empty {}));
    }
    let incomplete = || Reason::IncompleteHistory(proto::Empty {});
    let mut groups = BTreeMap::<u64, Vec<Selected>>::new();
    for (name, touches) in touched {
        let def = &tables[name];
        for touch in touches {
            if touch.at <= read.after || touch.at > through || !touch.visible || touch.withheld { continue; }
            // A typed row's storage key names its place and id.
            let (place, id) = rtdb_format::place::split_key(&touch.key).ok_or_else(incomplete)?;
            let row = match &touch.change {
                AdapterChange::Put { cells, valid } => {
                    let row = rtdb_tx::typed::cells::row(def, &touch.key, *valid, cells).map_err(|_| incomplete())?;
                    let live = row.expires.is_none_or(|expires| times.get(&touch.at).is_none_or(|time| expires > time.0));
                    if !live { continue; }
                    Some(row)
                }
                AdapterChange::Delete | AdapterChange::Erase { .. } => None,
            };
            for (interest, selection) in read.interests.reading(name, place) {
                let event = match (&touch.change, &row) {
                    (AdapterChange::Put { .. }, Some(row)) => {
                        if selection.filter.as_ref().is_some_and(|filter| !filter.matches(row)) { continue; }
                        if selection.ids_only { SelectedEvent::Touched } else { SelectedEvent::Put(row.clone()) }
                    }
                    (AdapterChange::Put { .. }, None) => continue,
                    (AdapterChange::Delete, _) => SelectedEvent::Delete,
                    (AdapterChange::Erase { .. }, _) => SelectedEvent::Erased,
                };
                groups.entry(touch.at).or_default().push(Selected {
                    interest,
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
    let time = times.get(&through).ok_or_else(incomplete)?;
    let groups = groups.into_iter().map(|(at, selected)| encode_group(at, selected, &tables)).collect::<Outcome<Vec<_>>>()?;
    let page = proto::RowChangePage {
        after: read.after,
        through: Some(proto::Cut { database_id: database.to_wire(), position: through, time_micros: (through > 0).then_some(time.0) }),
        groups,
        sealed: None,
    };
    Ok(RowChangeResponse::Page(page))
}

/// One batch's selected events, with its put rows as one Arrow stream per table in event order.
fn encode_group(at: u64, selected: Vec<Selected>, tables: &BTreeMap<TableName, Defined>) -> Outcome<proto::RowChangeGroup> {
    use proto::row_event::Event;

    let mut rows = BTreeMap::<TableName, Vec<Row>>::new();
    let mut order = Vec::new();
    let mut events = Vec::with_capacity(selected.len());
    for Selected { interest, table, place, id, event } in selected {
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
            interest,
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

/// An applied submit's Exact evidence as its reply carries it: the seal of the batch holding its frame, genesis
/// inlined, and the inclusion proof of the frame itself under that seal; or `SealUnavailable`.
pub fn frame_sealed_exactly(
    exact: Option<rtdb_log::sealed_frame::SealedFrame>, cut: &proto::Cut,
) -> Outcome<(proto::SealEvidence, proto::FrameEvidence)> {
    let unavailable = || Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut.clone()) });
    let exact = exact.ok_or_else(unavailable)?;
    let frame = crate::protocol::seal_evidence::frame_evidence(&exact.frame).map_err(|_| unavailable())?;
    Ok((sealed_exactly(Some(exact.witness), cut)?, frame))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_tx::typed::model::TableDef;
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    /// A source with no touches that records the key ranges each table's read asks for.
    #[derive(Default)]
    struct Recording(Mutex<Vec<(String, Vec<(Vec<u8>, Option<Vec<u8>>)>)>>);

    #[async_trait::async_trait]
    impl TypedChangeSource for Recording {
        async fn definition(&self, table: &TableName) -> Outcome<Defined> {
            Ok(Defined::fresh(TableDef { table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false }))
        }

        async fn touches(&self, request: AdapterChangesRequest) -> Outcome<AdapterChanges> {
            self.0.lock().unwrap().push((request.table.table.clone(), request.ranges));
            Ok(AdapterChanges::Touches { seen: 0, through: 0, touches: Vec::new(), times: BTreeMap::from([(0, Timestamp(0))]) })
        }
    }

    fn selection(name: &str, places: &[&[u8]]) -> typed_wire::Selection {
        typed_wire::Selection {
            table: TableName::new("public", name).unwrap(),
            places: places.iter().map(|place| place.to_vec()).collect(),
            families: Default::default(),
            filter: None,
            ids_only: false,
        }
    }

    fn place_range(place: &[u8]) -> (Vec<u8>, Option<Vec<u8>>) {
        let start = rtdb_format::place::row_key(place, &[]);
        let mut end = start.clone();
        *end.last_mut().unwrap() += 1;
        (start, Some(end))
    }

    async fn read(interests: &InterestIndex) -> Vec<(String, Vec<(Vec<u8>, Option<Vec<u8>>)>)> {
        let source = Recording::default();
        let read = TypedChangesRead { interests, after: 0, through: None, limit_groups: 0 };
        project_typed_changes(&source, DatabaseId([1; 16]), None, read).await.unwrap();
        source.0.into_inner().unwrap()
    }

    #[tokio::test]
    async fn a_feed_whose_interests_name_two_places_reads_only_their_keys() {
        let mut interests = InterestIndex::default();
        interests.register(1, selection("items", &[b"home"]), None).unwrap();
        interests.register(2, selection("items", &[b"away"]), None).unwrap();
        assert_eq!(read(&interests).await, vec![("items".to_owned(), vec![place_range(b"away"), place_range(b"home")])]);
    }

    #[tokio::test]
    async fn an_every_place_interest_widens_its_table_to_every_key() {
        let mut interests = InterestIndex::default();
        interests.register(1, selection("items", &[b"home"]), None).unwrap();
        interests.register(2, selection("items", &[]), None).unwrap();
        interests.register(3, selection("other", &[b"home"]), None).unwrap();
        assert_eq!(read(&interests).await, vec![
            ("items".to_owned(), Vec::new()),
            ("other".to_owned(), vec![place_range(b"home")]),
        ]);
    }
}
