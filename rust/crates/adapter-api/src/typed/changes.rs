//! Codec for the before and after rows of one committed change group.

pub mod keyed;

use std::{borrow::Borrow, collections::{BTreeMap, BTreeSet, HashMap}};

use bytes::Bytes;
use rtdb_typed::{
    changes::{ChangeAction, ChangeGroup, ChangeTransition, LeftOut, Replaced, RowChange},
    interest::{ChangeProjection, Selection},
    model::{Defined, Row, TableName, Value},
};
use rtdb_value::coord::{Cut, Version};
use tonic::Status;

use crate::{data::v1 as proto, status::{field_refused, invalid_request_status}};

/// Register a credential on a feed before registering interests under its handle.
pub fn register_authority(handle: u64, credential: proto::InterestAuthority) -> proto::ChangesCommand {
    proto::ChangesCommand {
        command: Some(proto::changes_command::Command::RegisterAuthority(proto::RegisterAuthority {
            handle: Some(handle), credential: Some(credential),
        })),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct InterestChange<Image = Row> {
    pub interest: u64,
    pub change: HostedChange<Image>,
    pub transition: Option<ChangeTransition>,
    /// Not stated for anything but a put, and by a server that does not know the statement.
    pub replaced: Replaced,
    pub writer_receipt: Option<proto::ChangeWriterReceipt>,
}

impl InterestChange {
    /// Compare with the caller's registration and writer group before using a transition.
    /// This does not establish the page's starting cursor, coverage, authority or custody.
    pub fn check_transition(&self, selection: &Selection, commit: Cut) -> Result<Option<ChangeTransition>, Status> {
        let Some(transition) = self.transition else { return Ok(None); };
        let receipt = self.writer_receipt.as_ref().ok_or_else(invalid)?;
        let cut = receipt.commit.as_ref().ok_or_else(invalid)?.told().map_err(field_refused)?;
        let HostedChange::Row(row) = &self.change else { return Err(invalid()); };
        if cut.database != commit.database_id() || cut.position != commit.position()
            || row.transition(selection, rtdb_typed::filter::ValidSelect::All, commit, self.interest, &receipt.event_key)
                != Some(transition)
        {
            return Err(invalid());
        }
        Ok(Some(transition))
    }
}

/// A split group never supplies evidence, including the suffix at the next page's opening.
pub fn transition_shape(event: &proto::RowEvent, partial: bool) -> bool {
    use proto::row_event::Event;
    event.transition.as_ref().is_none_or(|transition| {
        !partial && transition.binding.len() == 32 && event.writer_receipt.is_some()
            && transition.matched <= 1 && transition.matched as usize == event.before.len()
            && (matches!(event.event, Some(Event::Put(_)))
                || transition.matched == 1 && matches!(event.event, Some(Event::Delete(_))))
    })
}

fn replaced_to_wire(replaced: Replaced) -> proto::Replaced {
    match replaced {
        Replaced::NotStated => proto::Replaced::Unspecified,
        Replaced::Nothing => proto::Replaced::Nothing,
        Replaced::Shown => proto::Replaced::Shown,
        Replaced::Masked => proto::Replaced::Masked,
        Replaced::Expired => proto::Replaced::Expired,
        Replaced::Unselected => proto::Replaced::Unselected,
        Replaced::PutAgain => proto::Replaced::PutAgain,
    }
}

/// What the event says of the images that it replaces. A statement that this reader does not know states nothing to it.
fn replaced(event: &proto::RowEvent) -> Replaced {
    match proto::Replaced::try_from(event.replaced) {
        Ok(proto::Replaced::Unspecified) | Err(_) => Replaced::NotStated,
        Ok(proto::Replaced::Nothing) => Replaced::Nothing,
        Ok(proto::Replaced::Shown) => Replaced::Shown,
        Ok(proto::Replaced::Masked) => Replaced::Masked,
        Ok(proto::Replaced::Expired) => Replaced::Expired,
        Ok(proto::Replaced::Unselected) => Replaced::Unselected,
        Ok(proto::Replaced::PutAgain) => Replaced::PutAgain,
    }
}

/// Only an erased address says that its rows are named later.
pub fn named_later_shape(event: &proto::RowEvent) -> bool {
    !event.rows_named_later || matches!(event.event, Some(proto::row_event::Event::ErasedAddress(_)))
}

/// Only a put says what it replaced, and it does not contradict the images that it shows.
pub fn replaced_shape(event: &proto::RowEvent) -> bool {
    let put = matches!(event.event, Some(proto::row_event::Event::Put(_)));
    match replaced(event) {
        Replaced::NotStated => true,
        Replaced::Nothing | Replaced::PutAgain => put && event.before.is_empty(),
        Replaced::Shown => put && !event.before.is_empty(),
        Replaced::Masked | Replaced::Expired | Replaced::Unselected => put,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum HostedChange<Image = Row> {
    Row(RowChange<Image>),
    /// The end is a storage-key bound and may be the successor of a place prefix rather than a row key.
    ErasedRange { table: TableName, place: Vec<u8>, id: Vec<u8>, end: Option<Vec<u8>> },
    /// An erased image identified only by the event's table and writer receipt.
    ErasedAddress { table: TableName },
    /// An erase by unit hid rows before a record named them. It is no write. Each row of the table that it
    /// took has an event of its own, at this version or a later one.
    ErasedUnnamed { table: TableName },
}

pub struct EncodedChanges {
    pub groups: Vec<proto::RowChangeGroup>,
    pub rows: Vec<proto::ChangeImages>,
}

impl EncodedChanges {
    /// The encoded event and image fields of a page.
    pub fn encoded_len(&self) -> usize {
        encoded_fields_len(&self.groups, &self.rows)
    }
}

/// Encoded size of the event groups and shared image streams in `RowChangePage`.
pub fn encoded_fields_len(groups: &[proto::RowChangeGroup], rows: &[proto::ChangeImages]) -> usize {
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
pub fn to_wire<'a, 'p, Image: Borrow<Row> + 'a>(
    groups: impl IntoIterator<Item = (Version, &'a [InterestChange<Image>])>, tables: &BTreeMap<TableName, Defined>,
    projection: impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<EncodedChanges, Status> {
    use proto::row_event::Event;

    let mut images = BTreeMap::<(&TableName, &ChangeProjection), Images<'_>>::new();
    let mut streams = BTreeMap::new();
    let mut groups: Vec<proto::RowChangeGroup> = groups.into_iter().map(|(at, group)| {
        let mut events = Vec::with_capacity(group.len());
        for InterestChange { interest, change, writer_receipt, transition, replaced } in group {
            let (table, place, id, before, event) = match change {
                HostedChange::Row(RowChange { table, place, id, before, action }) => {
                    let demand = projection(*interest).ok_or_else(invalid)?;
                    let mut image = |image: &'a Image| {
                        let row: &Row = image.borrow();
                        if !row.units.is_empty() || !matches_projection(row, demand) {
                            return Err(invalid());
                        }
                        let stream = (table, demand);
                        if streams.insert(*interest, stream).is_some_and(|prior| prior != stream) {
                            return Err(invalid());
                        }
                        images.entry(stream).or_default().intern(row)
                    };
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
                        ChangeAction::InstantSeries(edit) => {
                            if demand != &ChangeProjection::Full || !before.is_empty() || edit.table != *table
                                || edit.place != *place || edit.series_id != *id
                                || matches!(&edit.op, rtdb_typed::instant::Op::Put(sample) if !sample.units.is_empty())
                            { return Err(invalid()); }
                            Event::InstantSeries(super::instant_edit_to_wire(edit))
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
                HostedChange::ErasedUnnamed { table } | HostedChange::ErasedAddress { table } => {
                    if writer_receipt.is_none() { return Err(invalid()); }
                    (table, &[][..], &[][..], Vec::new(), Event::ErasedAddress(proto::Empty {}))
                }
            };
            let delivery = proto::RowEvent {
                transition: transition.map(|value| proto::ChangeTransition {
                    binding: Bytes::copy_from_slice(&value.binding), matched: value.matched,
                }),
                replaced: replaced_to_wire(*replaced).into(),
                rows_named_later: matches!(change, HostedChange::ErasedUnnamed { .. }),
                interest: Some(*interest), table: Some(super::table_to_wire(table)), place: Bytes::copy_from_slice(place),
                id: Bytes::copy_from_slice(id), before, event: Some(event), writer_receipt: writer_receipt.clone(),
            };
            if !transition_shape(&delivery, false) || !replaced_shape(&delivery) { return Err(invalid()); }
            events.push(delivery);
        }
        Ok(proto::RowChangeGroup { at: Some(at.0), events })
    }).collect::<Result<_, Status>>()?;
    // Intern within each projection first. Only the concatenated per-table positions go on the wire.
    let mut offsets = BTreeMap::new();
    let mut lengths = BTreeMap::<&TableName, u32>::new();
    let mut rows = Vec::with_capacity(images.len());
    for ((table, demand), images) in images {
        let length = lengths.entry(table).or_default();
        offsets.insert((table, demand), *length);
        *length = length.checked_add(u32::try_from(images.rows.len()).map_err(|_| invalid())?).ok_or_else(invalid)?;
        let def = &tables.get(table).ok_or_else(invalid)?.def;
        demand.check(def).map_err(|_| invalid())?;
        let projected = matches!(demand, ChangeProjection::Columns(_));
        let columns = def.columns.iter().filter(|column| match demand {
            ChangeProjection::Columns(names) => names.contains(&column.name),
            ChangeProjection::Full => true,
            ChangeProjection::Ids => false,
        });
        let arrow_ipc = super::rows::encode_columns(columns, images.rows.iter().copied(), None, None)?;
        rows.push(proto::ChangeImages { table: Some(super::table_to_wire(table)), arrow_ipc, projected });
    }
    for event in groups.iter_mut().flat_map(|group| &mut group.events) {
        if let Some(stream) = event.interest.and_then(|id| streams.get(&id)) {
            let offset = *offsets.get(stream).ok_or_else(invalid)?;
            for index in &mut event.before { *index += offset; }
            if let Some(Event::Put(index)) = &mut event.event { *index += offset; }
        }
    }
    Ok(EncodedChanges { groups, rows })
}

fn matches_projection(row: &Row, projection: &ChangeProjection) -> bool {
    match projection {
        ChangeProjection::Ids => false,
        ChangeProjection::Full => true,
        ChangeProjection::Columns(names) => row.columns.keys().eq(names),
    }
}

/// Keep projected evidence distinct even when its keys happen to cover the current table.
pub struct ChangeImage {
    pub row: Row,
    pub projected: bool,
}

pub fn decode_images_untyped(streams: &[proto::ChangeImages]) -> Result<BTreeMap<TableName, Vec<ChangeImage>>, Status> {
    decode_images(streams, None, std::convert::identity)
}

fn decode_images<T>(
    streams: &[proto::ChangeImages], tables: Option<&BTreeMap<TableName, Defined>>, keep: impl Fn(ChangeImage) -> T,
) -> Result<BTreeMap<TableName, Vec<T>>, Status> {
    let mut rows = BTreeMap::<TableName, Vec<T>>::new();
    let mut seen = BTreeSet::new();
    for stream in streams {
        let table = super::table(stream.table.as_ref())?;
        let layout = super::rows::change_layout(&stream.arrow_ipc)?;
        let names = layout.columns.iter().map(|column| column.name.clone()).collect::<BTreeSet<_>>();
        let projection = stream.projected.then_some(names);
        if !seen.insert((table.clone(), projection)) { return Err(invalid()); }
        let def = tables.map(|tables| tables.get(&table).map(|defined| &defined.def).ok_or_else(invalid)).transpose()?;
        if let Some(def) = def
            && ((!stream.projected && def.columns.len() != layout.columns.len())
                || layout.columns.iter().any(|column| def.column(&column.name).is_none_or(|declared| declared.ty != column.ty)))
        {
            return Err(invalid());
        }
        let decoded = super::rows::decode(&layout, &stream.arrow_ipc)?;
        if decoded.is_empty() { return Err(invalid()); }
        let images = rows.entry(table).or_default();
        for mut row in decoded {
            if !row.units.is_empty() { return Err(invalid()); }
            if stream.projected {
                for column in &layout.columns {
                    if !row.columns.contains_key(&column.name) {
                        if def.is_some_and(|def| def.column(&column.name).is_some_and(|declared| !declared.nullable)) {
                            return Err(invalid());
                        }
                        row.columns.insert(column.name.clone(), Value::Null);
                    }
                }
            }
            images.push(keep(ChangeImage { row, projected: stream.projected }));
        }
    }
    Ok(rows)
}

/// The owned decoder can transfer the final reference, including a single
/// use, after checking the address and demand of that particular event.
struct ImageSlot {
    image: Option<ChangeImage>,
    remaining: usize,
}

impl ImageSlot {
    fn take(&mut self, demand: &ChangeProjection, place: &[u8], id: &[u8]) -> Result<Row, Status> {
        let image = self.image.as_ref().ok_or_else(invalid)?;
        let row = &image.row;
        if image.projected != matches!(demand, ChangeProjection::Columns(_))
            || !matches_projection(row, demand) || row.place != place || row.id != id || !row.units.is_empty()
        {
            return Err(invalid());
        }
        self.remaining = self.remaining.checked_sub(1).ok_or_else(invalid)?;
        if self.remaining == 0 {
            Ok(self.image.take().ok_or_else(invalid)?.row)
        } else {
            Ok(row.clone())
        }
    }
}

/// What the start of `page` leaves out. A page that does not say, and one that names a loss outside its range, is refused.
pub fn left_out(page: &proto::RowChangePage) -> Result<LeftOut, Status> {
    use proto::row_change_page::LeftOut as Wire;
    Ok(match page.left_out.as_ref().ok_or_else(invalid)? {
        Wire::NothingLeftOut(_) => LeftOut::Nothing,
        Wire::LossUnrecorded(_) => LeftOut::Unrecorded,
        Wire::Lost(lost) => {
            let lost = keyed::lost_history(lost)?;
            let through = page.through.as_ref().ok_or_else(invalid)?.told().map_err(field_refused)?.position;
            if lost.through.0 < page.after || lost.through.0 > through { return Err(invalid()); }
            LeftOut::Lost(lost)
        }
    })
}

pub fn left_out_to_wire(left_out: LeftOut) -> proto::row_change_page::LeftOut {
    use proto::row_change_page::LeftOut as Wire;
    match left_out {
        LeftOut::Nothing => Wire::NothingLeftOut(proto::Empty {}),
        LeftOut::Lost(lost) => Wire::Lost(keyed::lost_history_to_wire(lost)),
        LeftOut::Unrecorded => Wire::LossUnrecorded(proto::Empty {}),
    }
}

/// Bind every reference to the requested image shape as well as the table and row address. A page that does not say what it
/// leaves out is refused, and [`left_out`] reads what it says.
pub fn from_wire<'p>(
    page: &proto::RowChangePage, tables: &BTreeMap<TableName, Defined>,
    projection: impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<Vec<ChangeGroup<InterestChange>>, Status> {
    left_out(page)?;
    for group in &page.groups {
        let at = group.at.ok_or_else(invalid)?;
        let partial = page.after_event.is_some() && at == page.after
            || page.through_event.is_some() && page.through.as_ref().and_then(|cut| cut.position).is_none_or(|through| through == at);
        if group.events.iter().any(|event| !transition_shape(event, partial) || !replaced_shape(event) || !named_later_shape(event)) {
            return Err(invalid());
        }
    }
    let mut rows = decode_images(&page.rows, Some(tables), |image| ImageSlot { image: Some(image), remaining: 0 })?;
    for event in page.groups.iter().flat_map(|group| &group.events) {
        let put = match &event.event {
            Some(proto::row_event::Event::Put(index)) => Some(index),
            _ => None,
        };
        if event.before.is_empty() && put.is_none() { continue; }
        let table = super::table(event.table.as_ref())?;
        let images = rows.get_mut(&table).ok_or_else(invalid)?;
        for &index in event.before.iter().chain(put) {
            let slot = images.get_mut(index as usize).ok_or_else(invalid)?;
            slot.remaining = rtdb_value::counter::next_usize(slot.remaining, invalid)?;
        }
    }
    if rows.values().flatten().any(|slot| slot.remaining == 0) { return Err(invalid()); }
    page.groups.iter().map(|group| decode_group(group, &mut rows, &projection)).collect()
}

fn decode_group<'p>(
    group: &proto::RowChangeGroup, rows: &mut BTreeMap<TableName, Vec<ImageSlot>>,
    projection: &impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<ChangeGroup<InterestChange>, Status> {
    use proto::row_event::Event;

    let at = group.at.ok_or_else(invalid)?;
    let events = group.events.iter().map(|event| {
        if event.writer_receipt.as_ref().is_some_and(|receipt| {
            receipt.event_key.len() != 32 || receipt.commit.as_ref().is_none_or(|cut| {
                cut.told().map_or(true, |cut| cut.position != at)
            })
        }) {
            return Err(invalid());
        }
        let table = super::table(event.table.as_ref())?;
        let interest = event.interest.ok_or_else(invalid)?;
        let demand = projection(interest).ok_or_else(invalid)?;
        let mut image = |index: u32| {
            rows.get_mut(&table).and_then(|rows| rows.get_mut(index as usize)).ok_or_else(invalid)?
                .take(demand, &event.place, &event.id)
        };
        let action = match event.event.as_ref().ok_or_else(invalid)? {
            Event::Put(index) => ChangeAction::Put(image(*index)?),
            Event::Touched(_) if *demand == ChangeProjection::Ids => ChangeAction::Touched,
            Event::Touched(_) => return Err(invalid()),
            Event::Delete(_) => ChangeAction::Delete,
            Event::Erased(_) => ChangeAction::Erased,
            Event::InstantSeries(wire) => {
                let edit = super::instant_edit(wire)?;
                if demand != &ChangeProjection::Full || !event.before.is_empty() || edit.table != table
                    || edit.place.as_slice() != event.place.as_ref() || edit.series_id.as_slice() != event.id.as_ref()
                    || matches!(&edit.op, rtdb_typed::instant::Op::Put(sample) if !sample.units.is_empty())
                { return Err(invalid()); }
                ChangeAction::InstantSeries(edit)
            }
            Event::Schema(_) => ChangeAction::Schema,
            Event::ErasedAddress(_) => {
                if event.writer_receipt.is_none() || !event.place.is_empty() || !event.id.is_empty() || !event.before.is_empty() {
                    return Err(invalid());
                }
                return Ok(InterestChange {
                    transition: None, replaced: Replaced::NotStated, interest,
                    change: if event.rows_named_later { HostedChange::ErasedUnnamed { table } } else { HostedChange::ErasedAddress { table } },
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
                    transition: None, replaced: Replaced::NotStated, interest,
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
        let row = RowChange { table, place: bytes(&event.place), id: bytes(&event.id), before, action };
        let transition = if let Some(value) = &event.transition {
            Some(ChangeTransition {
                binding: value.binding.as_ref().try_into().map_err(|_| invalid())?, matched: value.matched,
            })
        } else { None };
        Ok(InterestChange {
            transition, replaced: replaced(event), interest,
            change: HostedChange::Row(row),
            writer_receipt: event.writer_receipt.clone(),
        })
    }).collect::<Result<_, Status>>()?;
    Ok(ChangeGroup { at: Version(at), events })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, ValidTime, Value};

    #[test]
    fn only_the_last_valid_reference_takes_the_decoded_image() {
        let value = "x".repeat(1 << 18);
        let original = value.as_ptr();
        let row = Row {
            id: b"k".to_vec(), place: b"p".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("notes".into(), Value::Utf8(value))]),
        };
        let mut slot = ImageSlot { image: Some(ChangeImage { row, projected: true }), remaining: 2 };
        let selected = ChangeProjection::Columns(["notes".into()].into());
        let first = slot.take(&selected, b"p", b"k").unwrap();
        assert!(slot.take(&selected, b"other", b"k").is_err());
        assert!(slot.take(&ChangeProjection::Full, b"p", b"k").is_err());
        let last = slot.take(&selected, b"p", b"k").unwrap();
        assert_eq!(first, last);
        let Value::Utf8(notes) = &last.columns["notes"] else { unreachable!() };
        assert_eq!(notes.as_ptr(), original);
        assert!(slot.take(&selected, b"p", b"k").is_err());
    }

    #[test]
    fn vacant_series_span_keeps_its_half_open_extent_and_bound_address() {
        use rtdb_typed::instant::{Edit, Op};
        let table = TableName::new("app", "ticks").unwrap();
        let edit = Edit { table: table.clone(), place: vec![1], series_id: vec![2], key_payload: vec![3],
            label: vec![1], op: Op::Span { from: -10, to: Some(11) } };
        let event: InterestChange = InterestChange {
            interest: 7, transition: None, replaced: Replaced::NotStated, writer_receipt: Some(proto::ChangeWriterReceipt {
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: Some(9), time_micros: Some(12) }),
                event_key: Bytes::from(vec![1; 32]), write_admission: None,
            }),
            change: HostedChange::Row(RowChange {
                table, place: vec![1], id: vec![2], before: Vec::new(), action: ChangeAction::InstantSeries(edit),
            }),
        };
        let group = ChangeGroup { at: Version(9), events: vec![event] };
        let tables = BTreeMap::new();
        let EncodedChanges { groups, rows } = to_wire([(group.at, group.events.as_slice())], &tables, |_| Some(&ChangeProjection::Full)).unwrap();
        let mut wire = proto::RowChangePage { groups, rows, left_out: Some(left_out_to_wire(LeftOut::Nothing)), ..Default::default() };
        assert_eq!(from_wire(&wire, &tables, |_| Some(&ChangeProjection::Full)).unwrap(), [group]);
        assert!(from_wire(&wire, &tables, |_| Some(&ChangeProjection::Ids)).is_err());
        wire.groups[0].events[0].id = Bytes::from_static(&[3]);
        assert!(from_wire(&wire, &tables, |_| Some(&ChangeProjection::Full)).is_err());
    }

    #[test]
    fn a_page_that_does_not_say_what_it_leaves_out_is_refused() {
        use rtdb_typed::changes::{LossReason, LostHistory};
        let read = |page: &proto::RowChangePage| (left_out(page).ok(), from_wire(page, &BTreeMap::new(), |_| None).is_ok());
        let page = |stated| proto::RowChangePage {
            after: 3, through: Some(proto::Cut { position: Some(9), ..Default::default() }), left_out: stated, ..Default::default()
        };
        assert_eq!(read(&page(None)), (None, false));
        let lost = |through| LeftOut::Lost(LostHistory { through: Version(through), reason: LossReason::Inherited });
        for stated in [LeftOut::Nothing, LeftOut::Unrecorded, lost(4), lost(9)] {
            assert_eq!(read(&page(Some(left_out_to_wire(stated)))), (Some(stated), true));
        }
        for outside in [lost(2), lost(10)] {
            assert_eq!(read(&page(Some(left_out_to_wire(outside)))), (None, false), "{outside:?}");
        }
    }

    #[test]
    fn a_change_group_round_trips_both_images_and_binds_their_address() {
        let table = TableName::new("app", "records").unwrap();
        let tables = BTreeMap::from([(table.clone(), Defined::fresh(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: Vec::new(), valid_mode: false.into(), expires: false,
            place_by: None,
            domain: None,
        }))]);
        let row = |id: u8, text: &str| Row {
            id: vec![id], place: b"one".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("text".into(), Value::Utf8(text.into()))]),
        };
        let event = |before: Vec<Row>, after: Row| InterestChange {
            transition: None, replaced: Replaced::NotStated, interest: 7,
            writer_receipt: Some(proto::ChangeWriterReceipt {
                write_admission: None,
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: Some(9), time_micros: Some(12) }),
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
        let EncodedChanges { groups, rows } = to_wire([(group.at, group.events.as_slice())], &tables, |_| Some(&ChangeProjection::Full)).unwrap();
        let mut wire = proto::RowChangePage { groups, rows, left_out: Some(left_out_to_wire(LeftOut::Nothing)), ..Default::default() };
        assert_eq!(wire.groups[0].events[0].before, [0]);
        assert_eq!(wire.groups[0].events[0].event, Some(proto::row_event::Event::Put(1)));
        assert_eq!(wire.groups[0].events[1].before, [2]);
        assert_eq!(wire.groups[0].events[1].event, Some(proto::row_event::Event::Delete(proto::Empty {})));
        assert_eq!(from_wire(&wire, &tables, |_| Some(&ChangeProjection::Full)).unwrap(), [group]);

        let reads = |replaced: Replaced, at: usize| {
            let mut page = wire.clone();
            page.groups[0].events[at].replaced = replaced_to_wire(replaced).into();
            from_wire(&page, &tables, |_| Some(&ChangeProjection::Full)).ok().map(|groups| groups[0].events[at].replaced)
        };
        for stated in [Replaced::Shown, Replaced::Masked, Replaced::Expired, Replaced::Unselected] {
            assert_eq!(reads(stated, 0), Some(stated));
            assert_eq!(reads(stated, 1), None, "only a put says what it replaced");
        }
        for contradicted in [Replaced::Nothing, Replaced::PutAgain] { assert_eq!(reads(contradicted, 0), None); }
        let mut later = wire.clone();
        later.groups[0].events[0].replaced = 1000;
        assert_eq!(from_wire(&later, &tables, |_| Some(&ChangeProjection::Full)).unwrap()[0].events[0].replaced, Replaced::NotStated);

        let mut orphan = wire.clone();
        orphan.groups[0].events.pop();
        assert!(from_wire(&orphan, &tables, |_| Some(&ChangeProjection::Full)).is_err());

        wire.groups[0].events[0].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().position = Some(8);
        assert!(from_wire(&wire, &tables, |_| Some(&ChangeProjection::Full)).is_err());
        wire.groups[0].events[0].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().position = Some(9);
        wire.groups[0].events[0].before = vec![2];
        wire.groups[0].events[1].before = vec![0];
        assert!(from_wire(&wire, &tables, |_| Some(&ChangeProjection::Full)).is_err());
    }

    #[test]
    fn an_erased_address_requires_a_receipt_and_rejects_row_material() {
        let table = TableName::new("app", "records").unwrap();
        rejects_row_material(HostedChange::ErasedAddress { table: table.clone() }, false);
        rejects_row_material(HostedChange::ErasedUnnamed { table }, true);
    }

    fn rejects_row_material(change: HostedChange, rows_named_later: bool) {
        let event: InterestChange = InterestChange {
            transition: None, replaced: Replaced::NotStated, interest: 7, change,
            writer_receipt: Some(proto::ChangeWriterReceipt {
                write_admission: None,
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: Some(9), time_micros: Some(12) }),
                event_key: Bytes::from_static(&[2; 32]),
            }),
        };
        let group = ChangeGroup { at: Version(9), events: vec![event] };
        let EncodedChanges { groups, rows } = to_wire([(group.at, group.events.as_slice())], &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).unwrap();
        let mut wire = proto::RowChangePage { groups, rows, left_out: Some(left_out_to_wire(LeftOut::Nothing)), ..Default::default() };
        assert_eq!(wire.groups[0].events[0].rows_named_later, rows_named_later);
        assert_eq!(from_wire(&wire, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).unwrap(), [group]);
        let mut touched = wire.clone();
        touched.groups[0].events[0].event = Some(proto::row_event::Event::Touched(proto::Empty {}));
        assert_eq!(from_wire(&touched, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).is_err(), rows_named_later);
        for change in [
            (Bytes::from_static(b"place"), Bytes::new(), vec![]),
            (Bytes::new(), Bytes::from_static(b"key"), vec![]),
            (Bytes::new(), Bytes::new(), vec![0]),
        ] {
            (wire.groups[0].events[0].place, wire.groups[0].events[0].id, wire.groups[0].events[0].before) = change;
            assert!(from_wire(&wire, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).is_err());
        }
        wire.groups[0].events[0].before.clear();
        wire.groups[0].events[0].writer_receipt = None;
        assert!(from_wire(&wire, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).is_err());
    }
}
