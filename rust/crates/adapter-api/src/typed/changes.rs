//! Codec for the before and after rows of one committed change group.

pub mod keyed;

use std::collections::BTreeMap;

use bytes::Bytes;
use rtdb_typed::{
    changes::{ChangeAction, ChangeGroup, RowChange},
    model::{Defined, Row, TableName},
};
use rtdb_value::coord::Version;
use tonic::Status;

use crate::{data::v1 as proto, status::invalid_request_status};

/// Register a credential on a feed before registering interests under its handle.
pub fn register_authority(handle: u64, credential: proto::InterestAuthority) -> proto::ChangesCommand {
    proto::ChangesCommand {
        command: Some(proto::changes_command::Command::RegisterAuthority(proto::RegisterAuthority {
            handle, credential: Some(credential),
        })),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct InterestChange {
    pub interest: u64,
    pub change: HostedChange,
    pub writer_receipt: Option<proto::ChangeWriterReceipt>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum HostedChange {
    Row(RowChange),
    /// The end is a storage-key bound and may be the successor of a place prefix rather than a row key.
    ErasedRange { table: TableName, place: Vec<u8>, id: Vec<u8>, end: Option<Vec<u8>> },
    /// An erased image identified only by the event's table and writer receipt.
    ErasedAddress { table: TableName },
}

/// Encode one group, including each interest's projected rows.
pub fn to_wire(group: ChangeGroup<InterestChange>, tables: &BTreeMap<TableName, Defined>) -> Result<proto::RowChangeGroup, Status> {
    use proto::row_event::Event;

    let invalid = || invalid_request_status("invalid typed change group");
    let mut rows = BTreeMap::<TableName, Vec<Row>>::new();
    let mut events = Vec::with_capacity(group.events.len());
    for InterestChange { interest, change, writer_receipt } in group.events {
        let (table, place, id, before, event) = match change {
            HostedChange::Row(RowChange { table, place, id, before, action }) => {
                let mut append = |row| {
                    let table_rows = rows.entry(table.clone()).or_default();
                    let index = u32::try_from(table_rows.len()).map_err(|_| invalid())?;
                    table_rows.push(row);
                    Ok(index)
                };
                let before = before.into_iter().map(&mut append).collect::<Result<Vec<_>, Status>>()?;
                let event = match action {
                    ChangeAction::Put(row) => Event::Put(append(row)?),
                    ChangeAction::Touched => Event::Touched(proto::Empty {}),
                    ChangeAction::Delete => Event::Delete(proto::Empty {}),
                    ChangeAction::Erased => Event::Erased(proto::Empty {}),
                    ChangeAction::ErasedAddress => {
                        if writer_receipt.is_none() || !place.is_empty() || !id.is_empty() || !before.is_empty() {
                            return Err(invalid());
                        }
                        Event::ErasedAddress(proto::Empty {})
                    }
                    ChangeAction::Schema => Event::Schema(proto::Empty {}),
                };
                (table, place, id, before, event)
            }
            HostedChange::ErasedRange { table, place, id, end } => {
                let start = rtdb_value::place::row_key(&place, &id);
                let range = proto::ByteRange { start: start.into(), end: end.map(Into::into) };
                (table, place, id, Vec::new(), Event::ErasedRange(range))
            }
            HostedChange::ErasedAddress { table } => {
                if writer_receipt.is_none() {
                    return Err(invalid());
                }
                (table, Vec::new(), Vec::new(), Vec::new(), Event::ErasedAddress(proto::Empty {}))
            }
        };
        events.push(proto::RowEvent {
            interest, table: Some(super::table_to_wire(&table)), place: place.into(), id: id.into(), before, event: Some(event), writer_receipt,
        });
    }
    let rows = rows.into_iter().map(|(table, rows)| {
        let def = tables.get(&table).ok_or_else(invalid)?;
        let arrow_ipc = super::rows::encode(&def.def, &rows, None)?;
        Ok(proto::TableRows { table: Some(super::table_to_wire(&table)), arrow_ipc })
    }).collect::<Result<_, Status>>()?;
    Ok(proto::RowChangeGroup { at: group.at.0, events, rows })
}

/// Decode one group with each row reference bound to the event's table, place and id.
pub fn from_wire(group: &proto::RowChangeGroup, tables: &BTreeMap<TableName, Defined>) -> Result<ChangeGroup<InterestChange>, Status> {
    use proto::row_event::Event;

    let invalid = || invalid_request_status("invalid typed change group");
    let mut rows = BTreeMap::new();
    for stream in &group.rows {
        let table = super::table(stream.table.as_ref())?;
        let def = tables.get(&table).ok_or_else(invalid)?;
        if rows.insert(table, super::rows::decode(&def.def, &stream.arrow_ipc)?).is_some() {
            return Err(invalid());
        }
    }
    let events = group.events.iter().map(|event| {
        if event.writer_receipt.as_ref().is_some_and(|receipt| {
            receipt.event_key.len() != 32 || receipt.commit.as_ref().is_none_or(|cut| {
                cut.database_id.len() != 16 || cut.position != group.at
            })
        }) {
            return Err(invalid());
        }
        let table = super::table(event.table.as_ref())?;
        let image = |index: u32| {
            rows.get(&table).and_then(|rows| rows.get(index as usize))
                .filter(|row| row.place.as_slice() == event.place.as_ref() && row.id.as_slice() == event.id.as_ref() && row.units.is_empty())
                .cloned().ok_or_else(invalid)
        };
        let action = match event.event.as_ref().ok_or_else(invalid)? {
            Event::Put(index) => ChangeAction::Put(image(*index)?),
            Event::Touched(_) => ChangeAction::Touched,
            Event::Delete(_) => ChangeAction::Delete,
            Event::Erased(_) => ChangeAction::Erased,
            Event::Schema(_) => ChangeAction::Schema,
            Event::ErasedAddress(_) => {
                if event.writer_receipt.is_none() || !event.place.is_empty() || !event.id.is_empty() || !event.before.is_empty() {
                    return Err(invalid());
                }
                return Ok(InterestChange {
                    interest: event.interest,
                    change: HostedChange::ErasedAddress { table },
                    writer_receipt: event.writer_receipt.clone(),
                });
            }
            Event::ErasedRange(range) => {
                let Some((place, id)) = rtdb_value::place::split_key(range.start.as_ref()) else { return Err(invalid()) };
                if place != event.place.as_ref() || id != event.id.as_ref() || !event.before.is_empty()
                    || range.end.as_ref().is_some_and(|end| end <= &range.start)
                {
                    return Err(invalid());
                }
                return Ok(InterestChange {
                    interest: event.interest,
                    change: HostedChange::ErasedRange {
                        table, place: place.to_vec(), id: id.to_vec(), end: range.end.as_ref().map(|end| end.to_vec()),
                    },
                    writer_receipt: event.writer_receipt.clone(),
                });
            }
        };
        if !event.before.is_empty() && matches!(action, ChangeAction::Touched | ChangeAction::Erased | ChangeAction::Schema) {
            return Err(invalid());
        }
        let before = event.before.iter().copied().map(image).collect::<Result<Vec<_>, Status>>()?;
        let bytes = |value: &Bytes| value.to_vec();
        Ok(InterestChange {
            interest: event.interest,
            change: HostedChange::Row(RowChange { table, place: bytes(&event.place), id: bytes(&event.id), before, action }),
            writer_receipt: event.writer_receipt.clone(),
        })
    }).collect::<Result<_, Status>>()?;
    Ok(ChangeGroup { at: Version(group.at), events })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, ValidTime, Value};

    #[test]
    fn a_change_group_round_trips_both_images_and_binds_their_address() {
        let table = TableName::new("app", "records").unwrap();
        let tables = BTreeMap::from([(table.clone(), Defined::fresh(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: Vec::new(), valid_time: false, expires: false,
            place_by: None,
        }))]);
        let row = |id: u8, text: &str| Row {
            id: vec![id], place: b"one".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("text".into(), Value::Utf8(text.into()))]),
        };
        let event = |before: Vec<Row>, after: Row| InterestChange {
            interest: 7,
            writer_receipt: Some(proto::ChangeWriterReceipt {
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: 9, time_micros: Some(12) }),
                event_key: Bytes::from(vec![after.id[0]; 32]),
            }),
            change: HostedChange::Row(RowChange {
                table: table.clone(), place: after.place.clone(), id: after.id.clone(), before, action: ChangeAction::Put(after),
            }),
        };
        let mut delete = event(Vec::new(), row(2, "last version"));
        let HostedChange::Row(change) = &mut delete.change else { panic!("a row change") };
        change.before.push(row(2, "last version"));
        change.action = ChangeAction::Delete;
        let group = ChangeGroup { at: Version(9), events: vec![event(vec![row(1, "before")], row(1, "after")), delete] };
        let mut wire = to_wire(group.clone(), &tables).unwrap();
        assert_eq!(wire.events[0].before, [0]);
        assert_eq!(wire.events[0].event, Some(proto::row_event::Event::Put(1)));
        assert_eq!(wire.events[1].before, [2]);
        assert_eq!(wire.events[1].event, Some(proto::row_event::Event::Delete(proto::Empty {})));
        assert_eq!(from_wire(&wire, &tables).unwrap(), group);

        wire.events[0].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().position = 8;
        assert!(from_wire(&wire, &tables).is_err());
        wire.events[0].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().position = 9;
        wire.events[0].before = vec![2];
        assert!(from_wire(&wire, &tables).is_err());
    }

    #[test]
    fn an_erased_address_requires_a_receipt_and_rejects_row_material() {
        let event = InterestChange {
            interest: 7,
            change: HostedChange::ErasedAddress { table: TableName::new("app", "records").unwrap() },
            writer_receipt: Some(proto::ChangeWriterReceipt {
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: 9, time_micros: Some(12) }),
                event_key: Bytes::from_static(&[2; 32]),
            }),
        };
        let group = ChangeGroup { at: Version(9), events: vec![event] };
        let mut wire = to_wire(group.clone(), &BTreeMap::new()).unwrap();
        assert_eq!(from_wire(&wire, &BTreeMap::new()).unwrap(), group);
        for change in [
            (Bytes::from_static(b"place"), Bytes::new(), vec![]),
            (Bytes::new(), Bytes::from_static(b"key"), vec![]),
            (Bytes::new(), Bytes::new(), vec![0]),
        ] {
            (wire.events[0].place, wire.events[0].id, wire.events[0].before) = change;
            assert!(from_wire(&wire, &BTreeMap::new()).is_err());
        }
        wire.events[0].before.clear();
        wire.events[0].writer_receipt = None;
        assert!(from_wire(&wire, &BTreeMap::new()).is_err());
    }
}
