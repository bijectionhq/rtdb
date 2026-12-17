//! Codec for the before and after rows of one committed change group.

pub mod keyed;

use std::{borrow::Borrow, collections::{BTreeMap, HashMap}};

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
pub struct InterestChange<Image = Row> {
    pub interest: u64,
    pub change: HostedChange<Image>,
    pub writer_receipt: Option<proto::ChangeWriterReceipt>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum HostedChange<Image = Row> {
    Row(RowChange<Image>),
    /// The end is a storage-key bound and may be the successor of a place prefix rather than a row key.
    ErasedRange { table: TableName, place: Vec<u8>, id: Vec<u8>, end: Option<Vec<u8>> },
    /// An erased image identified only by the event's table and writer receipt.
    ErasedAddress { table: TableName },
}

pub struct EncodedChanges {
    pub groups: Vec<proto::RowChangeGroup>,
    pub rows: Vec<proto::TableRows>,
}

impl EncodedChanges {
    /// The encoded event and image fields of a page.
    pub fn encoded_len(&self) -> usize {
        encoded_fields_len(&self.groups, &self.rows)
    }
}

/// Encoded size of the event groups and shared image streams in `RowChangePage`.
pub fn encoded_fields_len(groups: &[proto::RowChangeGroup], rows: &[proto::TableRows]) -> usize {
    use prost::encoding::message;
    groups.iter().map(|group| message::encoded_len(3, group)).sum::<usize>()
        + rows.iter().map(|table| message::encoded_len(16, table)).sum::<usize>()
}

type ImageKey<'a> = (
    &'a [u8], &'a [u8], i64, Option<i64>, Option<i64>, &'a BTreeMap<String, rtdb_typed::model::Value>,
);

#[derive(Default)]
struct Images<'a> {
    by_ref: HashMap<*const Row, u32>,
    by_value: HashMap<ImageKey<'a>, u32>,
    rows: Vec<&'a Row>,
}

impl<'a> Images<'a> {
    fn intern(&mut self, row: &'a Row) -> Result<u32, Status> {
        let address = std::ptr::from_ref(row);
        if let Some(&index) = self.by_ref.get(&address) {
            return Ok(index);
        }
        let key = (row.place.as_slice(), row.id.as_slice(), row.valid.from, row.valid.to, row.expires, &row.columns);
        let index = match self.by_value.entry(key) {
            std::collections::hash_map::Entry::Occupied(held) => *held.get(),
            std::collections::hash_map::Entry::Vacant(slot) => {
                let index = u32::try_from(self.rows.len()).map_err(|_| invalid())?;
                self.rows.push(row);
                slot.insert(index);
                index
            }
        };
        self.by_ref.insert(address, index);
        Ok(index)
    }
}

fn invalid() -> Status { invalid_request_status("invalid typed change page") }

/// Encode events in cursor order, sharing each visible image throughout the page's table stream.
pub fn to_wire<'a, Image: Borrow<Row> + 'a>(
    groups: impl IntoIterator<Item = (Version, &'a [InterestChange<Image>])>, tables: &BTreeMap<TableName, Defined>,
) -> Result<EncodedChanges, Status> {
    use proto::row_event::Event;

    let mut images = BTreeMap::<&TableName, Images<'_>>::new();
    let groups = groups.into_iter().map(|(at, group)| {
        let mut events = Vec::with_capacity(group.len());
        for InterestChange { interest, change, writer_receipt } in group {
            let (table, place, id, before, event) = match change {
                HostedChange::Row(RowChange { table, place, id, before, action }) => {
                    let mut image = |row: &'a Image| images.entry(table).or_default().intern(row.borrow());
                    let before = before.iter().map(&mut image).collect::<Result<Vec<_>, Status>>()?;
                    let event = match action {
                        ChangeAction::Put(row) => Event::Put(image(row)?),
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
                    (table, place.as_slice(), id.as_slice(), before, event)
                }
                HostedChange::ErasedRange { table, place, id, end } => {
                    let start = rtdb_value::place::row_key(place, id);
                    let range = proto::ByteRange { start: start.into(), end: end.as_ref().map(|end| Bytes::copy_from_slice(end)) };
                    (table, place.as_slice(), id.as_slice(), Vec::new(), Event::ErasedRange(range))
                }
                HostedChange::ErasedAddress { table } => {
                    if writer_receipt.is_none() { return Err(invalid()); }
                    (table, &[][..], &[][..], Vec::new(), Event::ErasedAddress(proto::Empty {}))
                }
            };
            events.push(proto::RowEvent {
                interest: *interest, table: Some(super::table_to_wire(table)), place: Bytes::copy_from_slice(place),
                id: Bytes::copy_from_slice(id), before, event: Some(event), writer_receipt: writer_receipt.clone(),
            });
        }
        Ok(proto::RowChangeGroup { at: at.0, events })
    }).collect::<Result<_, Status>>()?;
    let rows = images.into_iter().map(|(table, images)| {
        let def = tables.get(table).ok_or_else(invalid)?;
        let rows = images.rows.into_iter().map(|row| {
            let mut row = row.clone();
            row.units.clear();
            row
        }).collect::<Vec<_>>();
        let arrow_ipc = super::rows::encode(&def.def, &rows, None)?;
        Ok(proto::TableRows { table: Some(super::table_to_wire(table)), arrow_ipc })
    }).collect::<Result<_, Status>>()?;
    Ok(EncodedChanges { groups, rows })
}

/// Decode a page with each image reference bound to the event's table, place and id.
pub fn from_wire(page: &proto::RowChangePage, tables: &BTreeMap<TableName, Defined>) -> Result<Vec<ChangeGroup<InterestChange>>, Status> {
    let mut rows = BTreeMap::new();
    for stream in &page.rows {
        let table = super::table(stream.table.as_ref())?;
        let def = tables.get(&table).ok_or_else(invalid)?;
        if rows.insert(table, super::rows::decode(&def.def, &stream.arrow_ipc)?).is_some() {
            return Err(invalid());
        }
    }
    page.groups.iter().map(|group| decode_group(group, &rows)).collect()
}

fn decode_group(group: &proto::RowChangeGroup, rows: &BTreeMap<TableName, Vec<Row>>) -> Result<ChangeGroup<InterestChange>, Status> {
    use proto::row_event::Event;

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
            domain: None,
        }))]);
        let row = |id: u8, text: &str| Row {
            id: vec![id], place: b"one".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("text".into(), Value::Utf8(text.into()))]),
        };
        let event = |before: Vec<Row>, after: Row| InterestChange {
            interest: 7,
            writer_receipt: Some(proto::ChangeWriterReceipt {
                write_admission: None,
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
        let EncodedChanges { groups, rows } = to_wire([(group.at, group.events.as_slice())], &tables).unwrap();
        let mut wire = proto::RowChangePage { groups, rows, ..Default::default() };
        assert_eq!(wire.groups[0].events[0].before, [0]);
        assert_eq!(wire.groups[0].events[0].event, Some(proto::row_event::Event::Put(1)));
        assert_eq!(wire.groups[0].events[1].before, [2]);
        assert_eq!(wire.groups[0].events[1].event, Some(proto::row_event::Event::Delete(proto::Empty {})));
        assert_eq!(from_wire(&wire, &tables).unwrap(), [group]);

        wire.groups[0].events[0].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().position = 8;
        assert!(from_wire(&wire, &tables).is_err());
        wire.groups[0].events[0].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().position = 9;
        wire.groups[0].events[0].before = vec![2];
        assert!(from_wire(&wire, &tables).is_err());
    }

    #[test]
    fn an_erased_address_requires_a_receipt_and_rejects_row_material() {
        let event: InterestChange = InterestChange {
            interest: 7,
            change: HostedChange::ErasedAddress { table: TableName::new("app", "records").unwrap() },
            writer_receipt: Some(proto::ChangeWriterReceipt {
                write_admission: None,
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: 9, time_micros: Some(12) }),
                event_key: Bytes::from_static(&[2; 32]),
            }),
        };
        let group = ChangeGroup { at: Version(9), events: vec![event] };
        let EncodedChanges { groups, rows } = to_wire([(group.at, group.events.as_slice())], &BTreeMap::new()).unwrap();
        let mut wire = proto::RowChangePage { groups, rows, ..Default::default() };
        assert_eq!(from_wire(&wire, &BTreeMap::new()).unwrap(), [group]);
        for change in [
            (Bytes::from_static(b"place"), Bytes::new(), vec![]),
            (Bytes::new(), Bytes::from_static(b"key"), vec![]),
            (Bytes::new(), Bytes::new(), vec![0]),
        ] {
            (wire.groups[0].events[0].place, wire.groups[0].events[0].id, wire.groups[0].events[0].before) = change;
            assert!(from_wire(&wire, &BTreeMap::new()).is_err());
        }
        wire.groups[0].events[0].before.clear();
        wire.groups[0].events[0].writer_receipt = None;
        assert!(from_wire(&wire, &BTreeMap::new()).is_err());
    }
}
