//! Codec for the before and after rows of one committed change group.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod changes_step;
pub mod keyed;

use std::{borrow::Borrow, collections::{BTreeMap, BTreeSet}};

use bytes::Bytes;
use rtdb_changes::{
    changes::{ChangeAction, ChangeGroup, ChangeLimits, ChangeTransition, LeftOut, Replaced, RowChange,
        page::{InvalidPage, Order, may_name_events, partly_shown, within_limits}},
    interest::{ChangeProjection, Selection},
};
use rtdb_schema::model::{Defined, Row, TableDef, TableName, Value};
use rtdb_storage_encoding::coord::{Cut, Version};
use rtdb_wire::status::Status;

use crate::{v1::tables as proto, status::{field_refused, invalid_request_status}};
use changes_step::{Kind, Statement, Taken};

/// Register a credential on a feed before registering interests under its handle.
pub fn register_authority(handle: u64, credential: proto::InterestAuthority) -> crate::v1::ChangesRequest {
    crate::v1::ChangesRequest {
        command: Some(crate::v1::changes_request::Command::RegisterAuthority(proto::RegisterAuthority {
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
            || row.transition(selection, rtdb_read::filter::ValidSelect::All, commit, self.interest, &receipt.event_key)
                != Some(transition)
        {
            return Err(invalid());
        }
        Ok(Some(transition))
    }
}

/// A range is a redacted erase with a storage-key bound.
pub fn row_action(action: &proto::row_event::Event) -> rtdb_changes::changes::page::ChangeActionTag {
    use proto::row_event::Event;
    use rtdb_changes::changes::page::ChangeActionTag as Tag;
    match action {
        Event::Put(_) => Tag::Put,
        Event::Delete(_) => Tag::Delete,
        Event::ErasedAddress(_) => Tag::ErasedAddress,
        Event::Touched(_) => Tag::Touched,
        Event::Erased(_) | Event::ErasedRange(_) => Tag::Erased,
        Event::Schema(_) => Tag::Schema,
        Event::InstantSeries(_) => Tag::InstantSeries,
    }
}

/// What the statements beside an event depend on.
fn kind(event: &proto::RowEvent) -> Kind {
    use proto::row_event::Event;
    match event.event {
        Some(Event::Put(_)) => Kind::Put,
        Some(Event::Delete(_)) => Kind::Delete,
        Some(Event::ErasedAddress(_)) => Kind::ErasedAddress,
        Some(Event::Touched(_) | Event::Erased(_) | Event::Schema(_)) => Kind::Imageless,
        Some(Event::InstantSeries(_) | Event::ErasedRange(_)) | None => Kind::Other,
    }
}

/// A split group never supplies evidence, including the suffix at the next page's opening.
pub fn transition_shape(event: &proto::RowEvent, partial: bool) -> bool {
    event.transition.as_ref().is_none_or(|transition| changes_step::transition_stands(
        partial, transition.binding.len(), event.writer_receipt.is_some(), transition.matched, event.before.len(), kind(event),
    ))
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
pub fn replaced(event: &proto::RowEvent) -> Replaced {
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
    changes_step::naming_stands(event.rows_named_later, kind(event))
}

/// Only a put says what it replaced, and it does not contradict the images that it shows.
pub fn replaced_shape(event: &proto::RowEvent) -> bool {
    let statement = match replaced(event) {
        Replaced::NotStated => Statement::Silent,
        Replaced::Nothing | Replaced::PutAgain => Statement::Nothing,
        Replaced::Shown => Statement::Shown,
        Replaced::Masked | Replaced::Expired | Replaced::Unselected => Statement::Withheld,
    };
    changes_step::statement_stands(statement, kind(event), event.before.len())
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

impl rtdb_changes::changes::assembly::DeliveryPosition for proto::ChangeEventPosition {
    fn precedes(&self, next: &Self) -> bool {
        crate::evidence::certificate::event_follows(self.event_key.cmp(&next.event_key), self.interest, next.interest)
    }
}

/// Bind a released notice to a live witness and the consumer's exact
/// cursor. A captured selection may have no destinations. The authenticated
/// server states that fact, so even an indexed selection with rows must
/// finish its invalidating commit before the notice can be admitted.
pub fn admit_invalidation(
    notice: &proto::WitnessInvalidated, database: &[u8], registered_since: Option<u64>,
    row_cursor: Option<(u64, bool)>,
) -> bool {
    let (Some(since), Some(cut), Some(drains)) = (registered_since, &notice.observed, notice.drains_rows) else {
        return false;
    };
    let Ok(named) = cut.told() else { return false; };
    let at = named.position;
    let covered = row_cursor.is_some_and(|(cursor, partial)| rtdb_changes::interest::told_through(cursor, partial, at));
    changes_step::notice_admitted(
        named.database.as_slice() == database, named.time_micros.is_some(), since, at, drains, covered,
    )
}

type Delivery = ([u8; 32], u64);

fn page_order(
    page: &proto::RowChangePage, after_event: Option<&proto::ChangeEventPosition>, limits: Option<ChangeLimits>,
) -> Result<Order<Delivery>, InvalidPage> {
    if page.after_event.as_ref() != after_event || !may_name_events(limits.is_some(), after_event.is_some(), page.through_event.is_some()) {
        return Err(InvalidPage::Continuation);
    }
    let position = |cursor: &proto::ChangeEventPosition| -> Result<Delivery, InvalidPage> {
        Ok((cursor.event_key.as_ref().try_into().map_err(|_| InvalidPage::Continuation)?, cursor.interest))
    };
    Ok(match limits {
        Some(limits) => Order::Positioned {
            after: after_event.map(position).transpose()?,
            end: page.through_event.as_ref().map(position).transpose()?, events: limits.events,
        },
        None => Order::Whole,
    })
}

fn event_key(event: &proto::RowEvent) -> Option<(Vec<u8>, &[u8])> {
    use proto::row_event::Event;
    use changes_step::EventKey;
    let action = event.event.as_ref()?;
    match changes_step::event_key_mode(
        matches!(action, Event::ErasedAddress(_)), matches!(action, Event::Schema(_)), event.primary_key.is_empty(),
    ) {
        EventKey::Bare => Some((Vec::new(), &[])),
        EventKey::Split => rtdb_storage_encoding::row_key::split_key(&event.primary_key),
        EventKey::Refuse => None,
    }
}

fn admit_event(event: &proto::RowEvent, partial: bool, positioned: bool) -> Result<(), InvalidPage> {
    let action = row_action(event.event.as_ref().ok_or(InvalidPage::Group)?);
    let (prefix, suffix) = event_key(event).ok_or(InvalidPage::PartialEvidence)?;
    action.admit_delivery(positioned, event.writer_receipt.is_some(), false, (&prefix, suffix), event.before.len())?;
    if !changes_step::event_evidence(
        event.table.is_some(), matches!(event.event, Some(proto::row_event::Event::Erased(_))), suffix.len(),
        transition_shape(event, partial), replaced_shape(event), named_later_shape(event),
    ) {
        return Err(InvalidPage::PartialEvidence);
    }
    Ok(())
}

fn group_entries<'a>(
    group: &'a proto::RowChangeGroup, cut: &'a proto::Cut, through: u64,
    at: u64, partial: bool, limits: Option<ChangeLimits>,
) -> impl ExactSizeIterator<Item = Result<Option<Delivery>, InvalidPage>> + 'a {
    let mut writer_time = None;
    let mut previous = None::<&proto::RowEvent>;
    group.events.iter().map(move |event| {
        admit_event(event, partial, limits.is_some())?;
        let interest = event.interest.ok_or(InvalidPage::Receipt)?;
        let Some(receipt) = &event.writer_receipt else { return Ok(None); };
        if limits.is_some() && let Some(prior) = previous.replace(event)
            && !changes_step::fragment_address(
                prior.interest == event.interest,
                prior.writer_receipt.as_ref().is_some_and(|writer| writer.event_key == receipt.event_key),
                prior.table == event.table, prior.primary_key == event.primary_key,
            )
        {
            return Err(InvalidPage::Receipt);
        }
        let commit = receipt.commit.as_ref().ok_or(InvalidPage::Receipt)?;
        writer_time = Some(changes_step::receipt_time(
            writer_time, commit.time_micros, at, through, cut.time_micros,
        ).ok_or(InvalidPage::Receipt)?);
        let delivery = writer_delivery(receipt, commit, cut, at, interest)?;
        Ok(limits.map(|_| delivery))
    })
}

fn writer_delivery(
    receipt: &proto::ChangeWriterReceipt, commit: &proto::Cut, cut: &proto::Cut, at: u64, interest: u64,
) -> Result<Delivery, InvalidPage> {
    changes_step::page_delivery(
        receipt.event_key.as_ref().try_into().ok(), commit.database_id == cut.database_id, commit.position, at, interest,
    ).ok_or(InvalidPage::Receipt)
}

/// Check the cursor, ordering, receipt fragments and bounds before a client
/// decodes images or a server publishes the page. Interest authority, seal
/// verification and the hard framed transport limit belong to the caller.
pub fn admit_page(
    page: &proto::RowChangePage, window: rtdb_changes::changes::page::Window,
    after_event: Option<&proto::ChangeEventPosition>, limits: Option<ChangeLimits>,
) -> Result<rtdb_changes::changes::page::Admitted, rtdb_changes::changes::page::InvalidPage> {
    let cut = page.through.as_ref().ok_or(InvalidPage::Window)?;
    let through = cut.position.ok_or(InvalidPage::Window)?;
    let order = page_order(page, after_event, limits)?;
    let admitted = window.admit(page.after, through, order, page.groups.iter().map(|group| {
        let at = group.at.ok_or(InvalidPage::Group)?;
        let partial = partly_shown(after_event.is_some(), page.after, page.through_event.is_some(), through, at);
        Ok((at, group_entries(group, cut, through, at, partial, limits)))
    }))?;
    if page.range_completeness.iter().any(|mark| !changes_step::range_agrees(mark.complete_through, admitted.complete_through)) {
        return Err(InvalidPage::PartialEvidence);
    }
    if let Some(limits) = limits && !within_limits(
        admitted.deliveries, limits.event_limit(), encoded_fields_len(&page.groups, &page.rows), limits.byte_limit(),
    ) {
        return Err(InvalidPage::ByteLimit);
    }
    Ok(admitted)
}

type ImageKey<'a> = (
    &'a [u8], &'a [u8], i64, Option<i64>, Option<i64>, &'a BTreeMap<String, rtdb_schema::model::Value>,
);

#[derive(Default)]
struct Images<'a> {
    by_ref: BTreeMap<*const Row, u32>,
    by_value: BTreeMap<ImageKey<'a>, u32>,
    rows: Vec<&'a Row>,
}

impl<'a> Images<'a> {
    fn intern(&mut self, row: &'a Row) -> Result<u32, Status> {
        let address = std::ptr::from_ref(row);
        if let Some(&index) = self.by_ref.get(&address) {
            return Ok(index);
        }
        let key = (row.key.prefix.as_slice(), row.key.suffix.as_slice(), row.valid.from, row.valid.to, row.expires, &row.columns);
        let index = match self.by_value.entry(key) {
            std::collections::btree_map::Entry::Occupied(held) => *held.get(),
            std::collections::btree_map::Entry::Vacant(slot) => {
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

/// The images of one table under one demand.
type Stream<'a, 'p> = (&'a TableName, &'p ChangeProjection);

/// The table, the place, the id, the prior images and the event that a change sends.
type Parts<'a> = (&'a TableName, &'a [u8], &'a [u8], Vec<u32>, proto::row_event::Event);

/// The images that a page shares, and the stream that each interest reads.
#[derive(Default)]
struct Streams<'a, 'p> {
    images: BTreeMap<Stream<'a, 'p>, Images<'a>>,
    of: BTreeMap<u64, Stream<'a, 'p>>,
}

impl<'a, 'p> Streams<'a, 'p> {
    /// The place of `row` in the stream of the interest. An interest reads one stream.
    fn intern(&mut self, interest: u64, stream: Stream<'a, 'p>, row: &'a Row) -> Result<u32, Status> {
        if !row.units.is_empty() || !matches_projection(row, stream.1) { return Err(invalid()); }
        if self.of.insert(interest, stream).is_some_and(|prior| prior != stream) { return Err(invalid()); }
        self.images.entry(stream).or_default().intern(row)
    }
}

/// Encode events in cursor order, sharing each visible image throughout the page's table stream.
pub fn to_wire<'a, 'p, Image: Borrow<Row> + 'a>(
    groups: impl IntoIterator<Item = (Version, &'a [InterestChange<Image>])>, tables: &BTreeMap<TableName, Defined>,
    projection: impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<EncodedChanges, Status> {
    let mut streams = Streams::default();
    let mut groups = groups.into_iter().map(|(at, group)| {
        let events = group.iter().map(|change| encode_event(change, &projection, &mut streams)).collect::<Result<_, Status>>()?;
        Ok(proto::RowChangeGroup { at: Some(at.0), events })
    }).collect::<Result<Vec<_>, Status>>()?;
    // Intern within each projection first. Only the concatenated per-table positions go on the wire.
    let (offsets, rows) = encode_images(streams.images, tables)?;
    for event in groups.iter_mut().flat_map(|group| &mut group.events) { place_images(event, &streams.of, &offsets)?; }
    Ok(EncodedChanges { groups, rows })
}

fn encode_event<'a, 'p, Image: Borrow<Row>>(
    change: &'a InterestChange<Image>, projection: &impl Fn(u64) -> Option<&'p ChangeProjection>, streams: &mut Streams<'a, 'p>,
) -> Result<proto::RowEvent, Status> {
    let (table, place, id, before, event) = event_parts(change, projection, streams)?;
    let primary_key = if place.is_empty() && id.is_empty() {
        Bytes::new()
    } else {
        rtdb_storage_encoding::row_key::row_key(place, id).into()
    };
    let delivery = proto::RowEvent {
        transition: change.transition.map(|value| proto::ChangeTransition {
            binding: Bytes::copy_from_slice(&value.binding), matched: value.matched,
        }),
        replaced: replaced_to_wire(change.replaced).into(),
        rows_named_later: matches!(change.change, HostedChange::ErasedUnnamed { .. }),
        interest: Some(change.interest), table: Some(super::table_to_wire(table)), primary_key,
        before, event: Some(event), writer_receipt: change.writer_receipt.clone(),
    };
    if !transition_shape(&delivery, false) || !replaced_shape(&delivery) { return Err(invalid()); }
    Ok(delivery)
}

fn event_parts<'a, 'p, Image: Borrow<Row>>(
    delivered: &'a InterestChange<Image>, projection: &impl Fn(u64) -> Option<&'p ChangeProjection>, streams: &mut Streams<'a, 'p>,
) -> Result<Parts<'a>, Status> {
    use proto::row_event::Event;

    let InterestChange { interest, change, writer_receipt, .. } = delivered;
    Ok(match change {
        HostedChange::Row(row) => {
            let demand = projection(*interest).ok_or_else(invalid)?;
            row_parts(row, writer_receipt.is_some(), demand, |image| streams.intern(*interest, (&row.table, demand), image))?
        }
        HostedChange::ErasedRange { table, place, id, end } => {
            let start = rtdb_storage_encoding::row_key::row_key(place, id);
            let range = proto::ByteRange { start: start.into(), end: end.as_ref().map(|end| Bytes::copy_from_slice(end)) };
            (table, place.as_slice(), id.as_slice(), Vec::new(), Event::ErasedRange(range))
        }
        HostedChange::ErasedUnnamed { table } | HostedChange::ErasedAddress { table } => {
            if writer_receipt.is_none() { return Err(invalid()); }
            (table, &[][..], &[][..], Vec::new(), Event::ErasedAddress(proto::Empty {}))
        }
    })
}

/// The parts of a change of one row. `intern` gives the place of an image in the stream of the change.
fn row_parts<'a, Image: Borrow<Row>>(
    row: &'a RowChange<Image>, receipt: bool, demand: &ChangeProjection, mut intern: impl FnMut(&'a Row) -> Result<u32, Status>,
) -> Result<Parts<'a>, Status> {
    use proto::row_event::Event;

    let RowChange { table, place, id, before, action } = row;
    let before = before.iter().map(|image| intern(<Image as Borrow<Row>>::borrow(image))).collect::<Result<Vec<_>, Status>>()?;
    let event = match action {
        ChangeAction::Put(image) => Event::Put(intern(<Image as Borrow<Row>>::borrow(image))?),
        ChangeAction::Touched => Event::Touched(proto::Empty {}),
        ChangeAction::Delete => Event::Delete(proto::Empty {}),
        ChangeAction::Erased => Event::Erased(proto::Empty {}),
        ChangeAction::ErasedAddress => erased_address(receipt, place, id, &before)?,
        ChangeAction::InstantSeries(edit) => {
            check_series(edit, demand, (table, place, id), before.len())?;
            Event::InstantSeries(super::instant_edit_to_wire(edit))
        }
        ChangeAction::Schema => Event::Schema(proto::Empty {}),
    };
    Ok((table, place.as_slice(), id.as_slice(), before, event))
}

fn erased_address(receipt: bool, place: &[u8], id: &[u8], before: &[u32]) -> Result<proto::row_event::Event, Status> {
    if !changes_step::address_stands(receipt, place.len(), id.len(), before.len()) { return Err(invalid()); }
    Ok(proto::row_event::Event::ErasedAddress(proto::Empty {}))
}

/// Refuses the edit of a series that does not fit its event at `(table, place, id)`.
fn check_series(
    edit: &rtdb_series::instant::Edit, demand: &ChangeProjection, (table, place, id): (&TableName, &[u8], &[u8]), before: usize,
) -> Result<(), Status> {
    let units = if let rtdb_series::instant::Op::Put(sample) = &edit.op { sample.units.len() } else { 0 };
    let addressed = edit.table == *table && edit.place.as_slice() == place && edit.series_id.as_slice() == id;
    if !changes_step::series_stands(demand == &ChangeProjection::Full, before, addressed, units) { return Err(invalid()); }
    Ok(())
}

/// The image streams of a page, and where each begins among the images of its table.
#[allow(clippy::type_complexity, reason = "The offsets are read once, by the caller.")]
fn encode_images<'a, 'p>(
    images: BTreeMap<Stream<'a, 'p>, Images<'a>>, tables: &BTreeMap<TableName, Defined>,
) -> Result<(BTreeMap<Stream<'a, 'p>, u32>, Vec<proto::ChangeImages>), Status> {
    let mut offsets = BTreeMap::new();
    let mut lengths = BTreeMap::<&TableName, u32>::new();
    let mut rows = Vec::with_capacity(images.len());
    for (stream, images) in images {
        let length = lengths.entry(stream.0).or_default();
        offsets.insert(stream, *length);
        *length = changes_step::stream_end(*length, images.rows.len()).ok_or_else(invalid)?;
        rows.push(encode_stream(stream, &images.rows, tables)?);
    }
    Ok((offsets, rows))
}

fn encode_stream(
    (table, demand): Stream<'_, '_>, rows: &[&Row], tables: &BTreeMap<TableName, Defined>,
) -> Result<proto::ChangeImages, Status> {
    let def = &tables.get(table).ok_or_else(invalid)?.def;
    demand.check(def).map_err(|_| invalid())?;
    let columns = def.columns.iter().filter(|column| match demand {
        ChangeProjection::Columns(names) => names.contains(&column.name),
        ChangeProjection::Full => true,
        ChangeProjection::Ids => false,
    });
    let arrow_ipc = super::rows::encode_columns(columns, rows.iter().copied(), None, None)?;
    let projected = matches!(demand, ChangeProjection::Columns(_));
    Ok(proto::ChangeImages { table: Some(super::table_to_wire(table)), arrow_ipc, projected })
}

/// Moves the references of an event from their stream to the images of its table.
fn place_images<'a, 'p>(
    event: &mut proto::RowEvent, streams: &BTreeMap<u64, Stream<'a, 'p>>, offsets: &BTreeMap<Stream<'a, 'p>, u32>,
) -> Result<(), Status> {
    let Some(stream) = event.interest.and_then(|id| streams.get(&id)) else { return Ok(()); };
    let offset = *offsets.get(stream).ok_or_else(invalid)?;
    for index in &mut event.before { *index = changes_step::image_place(*index, offset).ok_or_else(invalid)?; }
    if let Some(proto::row_event::Event::Put(index)) = &mut event.event {
        *index = changes_step::image_place(*index, offset).ok_or_else(invalid)?;
    }
    Ok(())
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
        if !seen.insert((table.clone(), stream.projected.then_some(names))) { return Err(invalid()); }
        let def = tables.map(|tables| tables.get(&table).map(|defined| &defined.def).ok_or_else(invalid)).transpose()?;
        let decoded = decode_stream(stream, &layout, def)?;
        rows.entry(table).or_default().extend(decoded.into_iter().map(|row| keep(ChangeImage { row, projected: stream.projected })));
    }
    Ok(rows)
}

/// The rows of one stream, of which there is at least one. `def` is the declared table, where the reader knows it.
fn decode_stream(stream: &proto::ChangeImages, layout: &TableDef, def: Option<&TableDef>) -> Result<Vec<Row>, Status> {
    if let Some(def) = def { check_layout(def, layout, stream.projected)?; }
    let mut decoded = super::rows::decode(layout, &stream.arrow_ipc)?;
    if decoded.is_empty() { return Err(invalid()); }
    for row in &mut decoded {
        if !row.units.is_empty() { return Err(invalid()); }
        if stream.projected { fill_columns(row, layout, def)?; }
    }
    Ok(decoded)
}

/// Refuses a stream whose columns are not those that the table declares.
fn check_layout(def: &TableDef, layout: &TableDef, projected: bool) -> Result<(), Status> {
    if !changes_step::columns_complete(projected, def.columns.len(), layout.columns.len())
        || layout.columns.iter().any(|column| def.column(&column.name).is_none_or(|declared| declared.ty != column.ty))
    {
        return Err(invalid());
    }
    Ok(())
}

/// States the null of each column that a projected row lacks.
fn fill_columns(row: &mut Row, layout: &TableDef, def: Option<&TableDef>) -> Result<(), Status> {
    for column in &layout.columns {
        if row.columns.contains_key(&column.name) { continue; }
        let nullable = def.and_then(|def| def.column(&column.name)).map(|declared| declared.nullable);
        if !changes_step::may_lack(nullable) { return Err(invalid()); }
        row.columns.insert(column.name.clone(), Value::Null);
    }
    Ok(())
}

impl ChangeImage {
    /// Whether this is an image of the row at `place` and `id` as `demand` asks for it.
    fn fits(&self, demand: &ChangeProjection, place: &[u8], id: &[u8]) -> bool {
        let row = &self.row;
        self.projected == matches!(demand, ChangeProjection::Columns(_))
            && matches_projection(row, demand) && row.key.prefix == place && row.key.suffix == id && row.units.is_empty()
    }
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
        if !image.fits(demand, place, id) { return Err(invalid()); }
        match changes_step::take_image(self.remaining) {
            Taken::Spent => Err(invalid()),
            Taken::Last => {
                self.remaining = 0;
                Ok(self.image.take().ok_or_else(invalid)?.row)
            }
            Taken::Copy(left) => {
                self.remaining = left;
                Ok(row.clone())
            }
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
            if !changes_step::loss_in_range(page.after, lost.through.0, through) { return Err(invalid()); }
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
    read_page(page, Some(tables), projection)
}

/// Reads a page for a reader that does not hold the definitions of its tables. The types of the images are then those that the
/// page states, and everything else is bound as in [`from_wire`].
pub fn from_wire_untyped<'p>(
    page: &proto::RowChangePage, projection: impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<Vec<ChangeGroup<InterestChange>>, Status> {
    read_page(page, None, projection)
}

fn read_page<'p>(
    page: &proto::RowChangePage, tables: Option<&BTreeMap<TableName, Defined>>,
    projection: impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<Vec<ChangeGroup<InterestChange>>, Status> {
    left_out(page)?;
    for group in &page.groups { check_group(page, group)?; }
    let mut rows = decode_images(&page.rows, tables, |image| ImageSlot { image: Some(image), remaining: 0 })?;
    for event in page.groups.iter().flat_map(|group| &group.events) { count_references(event, &mut rows)?; }
    if rows.values().flatten().any(|slot| slot.remaining == 0) { return Err(invalid()); }
    page.groups.iter().map(|group| decode_group(group, &mut rows, &projection)).collect()
}

/// Refuses a group with an event that contradicts itself, or that supplies evidence where the group may be split.
fn check_group(page: &proto::RowChangePage, group: &proto::RowChangeGroup) -> Result<(), Status> {
    let at = group.at.ok_or_else(invalid)?;
    let through = page.through.as_ref().and_then(|cut| cut.position);
    let partial = changes_step::may_be_split(at, page.after, page.after_event.is_some(), through, page.through_event.is_some());
    if group.events.iter().any(|event| !transition_shape(event, partial) || !replaced_shape(event) || !named_later_shape(event)) {
        return Err(invalid());
    }
    Ok(())
}

/// Counts the references of an event to the images of its table.
fn count_references(event: &proto::RowEvent, rows: &mut BTreeMap<TableName, Vec<ImageSlot>>) -> Result<(), Status> {
    let put = if let Some(proto::row_event::Event::Put(index)) = &event.event { Some(index) } else { None };
    if event.before.is_empty() && put.is_none() { return Ok(()); }
    let table = super::table(event.table.as_ref())?;
    let images = rows.get_mut(&table).ok_or_else(invalid)?;
    for &index in event.before.iter().chain(put) {
        let slot = images.get_mut(index as usize).ok_or_else(invalid)?;
        slot.remaining = rtdb_storage_encoding::counter::next_usize(slot.remaining, invalid)?;
    }
    Ok(())
}

fn decode_group<'p>(
    group: &proto::RowChangeGroup, rows: &mut BTreeMap<TableName, Vec<ImageSlot>>,
    projection: &impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<ChangeGroup<InterestChange>, Status> {
    let at = group.at.ok_or_else(invalid)?;
    let events = group.events.iter().map(|event| {
        check_receipt(event, at)?;
        decode_event(event, rows, projection)
    }).collect::<Result<_, Status>>()?;
    Ok(ChangeGroup { at: Version(at), events })
}

/// Refuses the receipt of another commit than that of its group at `at`.
fn check_receipt(event: &proto::RowEvent, at: u64) -> Result<(), Status> {
    let Some(receipt) = &event.writer_receipt else { return Ok(()); };
    let position = receipt.commit.as_ref().and_then(|cut| cut.told().ok()).map(|cut| cut.position);
    if !changes_step::receipt_stands(receipt.event_key.len(), position, at) { return Err(invalid()); }
    Ok(())
}

fn decode_event<'p>(
    event: &proto::RowEvent, rows: &mut BTreeMap<TableName, Vec<ImageSlot>>,
    projection: &impl Fn(u64) -> Option<&'p ChangeProjection>,
) -> Result<InterestChange, Status> {
    use proto::row_event::Event;

    let table = super::table(event.table.as_ref())?;
    let interest = event.interest.ok_or_else(invalid)?;
    let demand = projection(interest).ok_or_else(invalid)?;
    let said = match event.event.as_ref().ok_or_else(invalid)? {
        Event::ErasedAddress(_) => {
            if event.writer_receipt.is_none() || !event.primary_key.is_empty() || !event.before.is_empty() {
                return Err(invalid());
            }
            return Ok(InterestChange {
                transition: None, replaced: Replaced::NotStated, interest,
                change: if event.rows_named_later { HostedChange::ErasedUnnamed { table } } else { HostedChange::ErasedAddress { table } },
                writer_receipt: event.writer_receipt.clone(),
            });
        }
        Event::ErasedRange(range) => return decode_range(event, range, table, interest),
        said => said,
    };
    decode_row(event, said, table, (interest, demand), rows)
}

fn decode_range(event: &proto::RowEvent, range: &proto::ByteRange, table: TableName, interest: u64) -> Result<InterestChange, Status> {
    let Some((place, id)) = rtdb_storage_encoding::row_key::split_key(range.start.as_ref()) else { return Err(invalid()) };
    let addressed = range.start == event.primary_key;
    let rises = range.end.as_ref().map(|end| end > &range.start);
    if !changes_step::range_stands(addressed, event.before.len(), rises) { return Err(invalid()); }
    Ok(InterestChange {
        transition: None, replaced: Replaced::NotStated, interest,
        change: HostedChange::ErasedRange {
            table, place: place.to_vec(), id: id.to_vec(), end: range.end.as_ref().map(|end| end.to_vec()),
        },
        writer_receipt: event.writer_receipt.clone(),
    })
}

fn decode_row(
    event: &proto::RowEvent, said: &proto::row_event::Event, table: TableName, (interest, demand): (u64, &ChangeProjection),
    rows: &mut BTreeMap<TableName, Vec<ImageSlot>>,
) -> Result<InterestChange, Status> {
    let (place, id) = event_key(event).ok_or_else(invalid)?;
    let mut image = |index: u32| {
        rows.get_mut(&table).and_then(|rows| rows.get_mut(index as usize)).ok_or_else(invalid)?
            .take(demand, &place, id)
    };
    let action = decode_action(event, said, &table, demand, &mut image)?;
    if !changes_step::images_fit(kind(event), event.before.len()) { return Err(invalid()); }
    let before = event.before.iter().copied().map(image).collect::<Result<Vec<_>, Status>>()?;
    Ok(InterestChange {
        transition: event.transition.as_ref().map(decode_transition).transpose()?, replaced: replaced(event), interest,
        change: HostedChange::Row(RowChange { table, place, id: id.to_vec(), before, action }),
        writer_receipt: event.writer_receipt.clone(),
    })
}

/// What an event says of one row. A touch answers a demand for ids alone, and an erased range or address is of no one row.
fn decode_action(
    event: &proto::RowEvent, said: &proto::row_event::Event, table: &TableName, demand: &ChangeProjection,
    image: &mut impl FnMut(u32) -> Result<Row, Status>,
) -> Result<ChangeAction, Status> {
    use proto::row_event::Event;
    Ok(match said {
        Event::Put(index) => ChangeAction::Put(image(*index)?),
        Event::Touched(_) if *demand == ChangeProjection::Ids => ChangeAction::Touched,
        Event::Delete(_) => ChangeAction::Delete,
        Event::Erased(_) => ChangeAction::Erased,
        Event::InstantSeries(wire) => decode_series(event, wire, table, demand)?,
        Event::Schema(_) => ChangeAction::Schema,
        Event::Touched(_) | Event::ErasedAddress(_) | Event::ErasedRange(_) => return Err(invalid()),
    })
}

fn decode_series(
    event: &proto::RowEvent, wire: &proto::InstantSeriesEdit, table: &TableName, demand: &ChangeProjection,
) -> Result<ChangeAction, Status> {
    let edit = super::instant_edit(wire)?;
    let (place, id) = event_key(event).ok_or_else(invalid)?;
    check_series(&edit, demand, (table, &place, id), event.before.len())?;
    Ok(ChangeAction::InstantSeries(edit))
}

fn decode_transition(value: &proto::ChangeTransition) -> Result<ChangeTransition, Status> {
    Ok(ChangeTransition { binding: value.binding.as_ref().try_into().map_err(|_| invalid())?, matched: value.matched })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, ValidTime, Value};

    #[test]
    fn schema_can_name_a_row_but_a_redacted_address_cannot() {
        use proto::row_event::Event;
        let mut event = proto::RowEvent { event: Some(Event::Schema(proto::Empty {})), ..Default::default() };
        assert_eq!(event_key(&event), Some((Vec::new(), &[][..])));
        event.primary_key = rtdb_storage_encoding::row_key::row_key(b"prefix", b"row").into();
        assert_eq!(event_key(&event), Some((b"prefix".to_vec(), &b"row"[..])));
        event.event = Some(Event::ErasedAddress(proto::Empty {}));
        assert_eq!(event_key(&event), None);
        event.primary_key = Bytes::new();
        assert_eq!(event_key(&event), Some((Vec::new(), &[][..])));
    }

    #[test]
    fn delivery_positions_order_by_writer_key_then_interest() {
        use rtdb_changes::changes::assembly::DeliveryPosition;
        let event = |key: u8, interest| proto::ChangeEventPosition { event_key: vec![key; 32].into(), interest };
        assert!(event(1, u64::MAX).precedes(&event(2, 0)));
        assert!(!event(2, 0).precedes(&event(1, u64::MAX)));
        assert!(event(1, 0).precedes(&event(1, 1)));
        assert!(!event(1, 1).precedes(&event(1, 1)));
    }

    #[test]
    fn only_a_released_empty_capture_can_bypass_a_partial_cursor() {
        let database = [9; 16];
        let mut notice = proto::WitnessInvalidated {
            observed: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(&database), position: Some(5), time_micros: Some(50),
            }),
            ..Default::default()
        };
        let valid = |notice: &proto::WitnessInvalidated, cursor| admit_invalidation(notice, &database, Some(4), cursor);
        assert!(!valid(&notice, Some((5, false))));
        notice.drains_rows = Some(true);
        assert!(!valid(&notice, None));
        assert!(!valid(&notice, Some((5, true))));
        assert!(valid(&notice, Some((5, false))));
        assert!(valid(&notice, Some((6, true))));
        notice.drains_rows = Some(false);
        assert!(valid(&notice, Some((4, true))));
        assert!(!admit_invalidation(&notice, &database, None, None));
        assert!(!admit_invalidation(&notice, &[8; 16], Some(4), None));
        assert!(!admit_invalidation(&notice, &database, Some(6), None));
        notice.observed.as_mut().unwrap().time_micros = None;
        assert!(!valid(&notice, None));
        notice.observed.as_mut().unwrap().position = Some(0);
        assert!(admit_invalidation(&notice, &database, Some(0), None));
        notice.observed = None;
        assert!(!admit_invalidation(&notice, &database, Some(0), None));
    }

    #[test]
    fn a_delivery_keeps_its_database_commit_and_interest_across_fragments() {
        use rtdb_changes::changes::{page::{InvalidPage, Window}, ChangeLimits};

        let window = Window { after: 3, through: Some(4), groups: 1 };
        let limits = ChangeLimits { groups: 1, events: 2, bytes: 1 };
        let cut = proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: Some(4), time_micros: Some(41) };
        let event = proto::RowEvent {
            interest: Some(0), event: Some(proto::row_event::Event::Touched(proto::Empty {})),
            table: Some(proto::Table { schema: "app".into(), name: "items".into() }),
            primary_key: rtdb_storage_encoding::row_key::row_key(b"home", b"a").into(),
            writer_receipt: Some(proto::ChangeWriterReceipt {
                commit: Some(cut.clone()), event_key: Bytes::from_static(&[2; 32]), 
            }),
            ..Default::default()
        };
        let mut page = proto::RowChangePage {
            after: 3, through: Some(cut), groups: vec![proto::RowChangeGroup { at: Some(4), events: vec![event.clone(), event] }],
            ..Default::default()
        };
        let read = |page: &proto::RowChangePage| admit_page(page, window, None, Some(limits));
        assert_eq!(read(&page).unwrap().deliveries, 1);
        let mut marked = page.clone();
        marked.range_completeness.push(proto::ChangeRangeCompleteness { complete_through: 4, ..Default::default() });
        assert!(read(&marked).is_ok());
        marked.range_completeness[0].complete_through = 3;
        assert_eq!(read(&marked), Err(InvalidPage::PartialEvidence));
        let mut unnamed = page.clone();
        unnamed.groups[0].events[0].table = None;
        assert_eq!(read(&unnamed), Err(InvalidPage::PartialEvidence));
        let mut displaced = page.clone();
        displaced.groups[0].events[1].primary_key = rtdb_storage_encoding::row_key::row_key(b"home", b"b").into();
        assert_eq!(read(&displaced), Err(InvalidPage::Receipt));
        let mut moved = page.clone();
        moved.groups[0].events[1].primary_key = rtdb_storage_encoding::row_key::row_key(b"away", b"a").into();
        assert_eq!(read(&moved), Err(InvalidPage::Receipt));
        let mut unstamped = page.clone();
        unstamped.groups[0].events[0].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().time_micros = None;
        assert_eq!(read(&unstamped), Err(InvalidPage::Receipt));
        let mut untimed = page.clone();
        untimed.through.as_mut().unwrap().time_micros = None;
        assert_eq!(read(&untimed), Err(InvalidPage::Receipt));
        let mut changed = page.clone();
        changed.through.as_mut().unwrap().time_micros = Some(42);
        assert_eq!(read(&changed), Err(InvalidPage::Receipt));
        let mut earlier = page.clone();
        earlier.through.as_mut().unwrap().position = Some(5);
        earlier.groups[0].events[1].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().time_micros = Some(42);
        assert_eq!(admit_page(&earlier, Window { through: Some(5), ..window }, None, None), Err(InvalidPage::Receipt));
        let mut missing = page.clone();
        missing.groups[0].events[0].writer_receipt = None;
        assert_eq!(admit_page(&missing, window, None, None), Err(InvalidPage::Receipt));
        let mut malformed = page.clone();
        malformed.groups[0].events[1].before.push(1);
        assert_eq!(read(&malformed), Err(InvalidPage::PartialEvidence));
        let redacted = &mut malformed.groups[0].events[1];
        redacted.before.clear();
        redacted.event = Some(proto::row_event::Event::ErasedAddress(proto::Empty {}));
        redacted.primary_key = Bytes::from_static(b"private");
        assert_eq!(read(&malformed), Err(InvalidPage::PartialEvidence));
        page.groups[0].events[1].interest = Some(1);
        assert_eq!(read(&page), Err(InvalidPage::ByteLimit));
        page.groups[0].events[1].interest = Some(0);
        page.groups[0].events[1].writer_receipt.as_mut().unwrap().commit.as_mut().unwrap().position = None;
        assert_eq!(read(&page), Err(InvalidPage::Receipt));
        page.groups[0].events.truncate(1);
        page.through.as_mut().unwrap().database_id = Bytes::from_static(&[3; 16]);
        assert_eq!(read(&page), Err(InvalidPage::Receipt));
    }

    #[test]
    fn only_the_last_valid_reference_takes_the_decoded_image() {
        let value = "x".repeat(1 << 18);
        let original = value.as_ptr();
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"k".to_vec() }, units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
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
        use rtdb_series::instant::{Edit, Op};
        let table = TableName::new("app", "ticks").unwrap();
        let edit = Edit { table: table.clone(), place: vec![1], series_id: vec![2], key_payload: vec![3],
            label: vec![1], op: Op::Span { from: -10, to: Some(11) } };
        let event: InterestChange = InterestChange {
            interest: 7, transition: None, replaced: Replaced::NotStated, writer_receipt: Some(proto::ChangeWriterReceipt {
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: Some(9), time_micros: Some(12) }),
                event_key: Bytes::from(vec![1; 32]), 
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
        wire.groups[0].events[0].primary_key = rtdb_storage_encoding::row_key::row_key(&[1], &[3]).into();
        assert!(from_wire(&wire, &tables, |_| Some(&ChangeProjection::Full)).is_err());
    }

    #[test]
    fn a_page_that_does_not_say_what_it_leaves_out_is_refused() {
        use rtdb_changes::changes::{LossReason, LostHistory};
        let read = |page: &proto::RowChangePage| (left_out(page).ok(), from_wire(page, &BTreeMap::new(), |_| None).is_ok());
        let page = |stated| proto::RowChangePage {
            after: 3, through: Some(proto::Cut { database_id: Bytes::from_static(&[1; 16]), position: Some(9), ..Default::default() }), left_out: stated, ..Default::default()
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
            primary_key: vec!["_id".into()], partition_by: None,
        }))]);
        let row = |id: u8, text: &str| Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![id] }, units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("text".into(), Value::Utf8(text.into()))]),
        };
        let event = |before: Vec<Row>, after: Row| InterestChange {
            transition: None, replaced: Replaced::NotStated, interest: 7,
            writer_receipt: Some(proto::ChangeWriterReceipt {
                commit: Some(proto::Cut { database_id: Bytes::from_static(&[9; 16]), position: Some(9), time_micros: Some(12) }),
                event_key: Bytes::from(vec![after.key.suffix[0]; 32]),
            }),
            change: HostedChange::Row(RowChange {
                table: table.clone(), place: after.key.prefix.clone(), id: after.key.suffix.clone(), before, action: ChangeAction::Put(after),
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
        assert_eq!(from_wire_untyped(&wire, |_| Some(&ChangeProjection::Full)).unwrap(), [group.clone()]);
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
        touched.groups[0].events[0].primary_key = rtdb_storage_encoding::row_key::row_key(b"home", b"key").into();
        touched.groups[0].events[0].event = Some(proto::row_event::Event::Touched(proto::Empty {}));
        assert_eq!(from_wire(&touched, &BTreeMap::new(), |_| Some(&ChangeProjection::Ids)).is_err(), rows_named_later);
        for change in [
            (Bytes::from_static(b"malformed"), vec![]),
            (rtdb_storage_encoding::row_key::row_key(b"home", b"key").into(), vec![]),
            (Bytes::new(), vec![0]),
        ] {
            (wire.groups[0].events[0].primary_key, wire.groups[0].events[0].before) = change;
            assert!(from_wire(&wire, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).is_err());
        }
        wire.groups[0].events[0].before.clear();
        wire.groups[0].events[0].writer_receipt = None;
        assert!(from_wire(&wire, &BTreeMap::new(), |_| Some(&ChangeProjection::Full)).is_err());
    }
}
