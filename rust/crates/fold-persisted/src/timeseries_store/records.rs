//! One independently addressable register record. The address excludes the
//! payload, including masks, so replacing a block edits the same radix path.
use super::*;
use imbl::ordmap::DiffItem;
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod records_w43_step;
use records_w43_step::{
    Address, Header, HeaderEdit, Payload, Shape, additional_bytes, block_allocation, header_edit, observe_block,
    payload, record_charge, single_record, unit_slack, vector_charge,
};

type Digest = [u8; 32];

fn address(kind: Address, fields: &[&[u8]]) -> Digest {
    let mut hash = Sha256::new_with_prefix(b"rtdb.series.record/v1");
    hash.update([records_w43_step::address_tag(kind)]);
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    hash.finalize().into()
}

fn table_id(kind: Address, table: &TableRef) -> Digest {
    address(kind, &[table.schema.as_bytes(), table.table.as_bytes()])
}

fn block_id(key: &InstantSeriesKey, created: u64) -> Digest {
    address(Address::Block, &[key.table.schema.as_bytes(), key.table.table.as_bytes(), &key.place, &key.series_id, &created.to_be_bytes()])
}

fn event_id(at: u64, ordinal: u64) -> Digest { address(Address::Event, &[&at.to_be_bytes(), &ordinal.to_be_bytes()]) }
fn time_id(at: u64) -> Digest { address(Address::Time, &[&at.to_be_bytes()]) }

pub(super) fn changed<'a, K: Clone + Ord, V: Clone + PartialEq>(
    old: &'a OrdMap<K, V>, new: &'a OrdMap<K, V>,
) -> impl Iterator<Item = &'a K> {
    old.diff(new).map(|change| match change {
        DiffItem::Add(k, _) | DiffItem::Remove(k, _) | DiffItem::Update { new: (k, _), .. } => k,
    })
}

type Patch = BTreeMap<Digest, Option<Vec<u8>>>;

impl InstantSeriesManifest {
    pub(crate) fn records_since(&self, old: &Self) -> Result<Patch> {
        let mut patch = Patch::new();
        self.patch_header(old, &mut patch);
        self.patch_tables(old, &mut patch);
        self.patch_times(old, &mut patch);
        self.patch_events(old, &mut patch);
        self.patch_blocks(old, &mut patch)?;
        Ok(patch)
    }

    fn patch_header(&self, old: &Self, patch: &mut Patch) {
        let header = |manifest: &Self| Header {
            empty: manifest.is_empty(), through: manifest.value_through,
            floor: manifest.retained_floor, erased: manifest.erased.len(),
        };
        let current = header(self);
        let value = match header_edit(header(old), current) {
            HeaderEdit::Keep => return,
            HeaderEdit::Remove => None,
            HeaderEdit::Write => Some(proto::InstantSeriesManifest {
                value_through: Some(current.through), retained_floor: Some(current.floor),
                erased_count: Some(current.erased as u64), ..Default::default()
            }.encode_to_vec()),
        };
        patch.insert(address(Address::Header, &[]), value);
    }

    fn patch_tables(&self, old: &Self, patch: &mut Patch) {
        for table in changed(&old.registered_tables, &self.registered_tables) {
            patch.insert(table_id(Address::Table, table), self.registered_tables.get(table).map(|at| proto::InstantSeriesManifest {
                registered_tables: vec![manifest_wire::TableName { schema: table.schema.clone(), table: table.table.clone(),
                    registered_at: Some(at.0) }], ..Default::default()
            }.encode_to_vec()));
        }
        for table in self.erased.by_table.changed(&old.erased.by_table) {
            patch.insert(table_id(Address::Marks, table), self.erased.get(table).map(|marks| proto::InstantSeriesManifest {
                erased: vec![encode_marks(table, marks)], ..Default::default()
            }.encode_to_vec()));
        }
    }

    fn patch_times(&self, old: &Self, patch: &mut Patch) {
        for (time, at) in changed(&old.edit_times, &self.edit_times) {
            let item = patch.entry(time_id(at.0)).or_default();
            let current = self.edit_times.contains_key(&(*time, *at)).then(|| {
                proto::InstantSeriesManifest {
                    edit_times: vec![manifest_wire::EditTime { version: Some(at.0), time: Some(time.0) }], ..Default::default()
                }.encode_to_vec()
            });
            *item = records_w43_step::merge_time(item.take(), current);
        }
    }

    fn patch_events(&self, old: &Self, patch: &mut Patch) {
        let empty = Revisions::default();
        for at in self.events.changed(&old.events) {
            let before = old.events.get(at).unwrap_or(&empty);
            let after = self.events.get(at).unwrap_or(&empty);
            for &ordinal in after.changed(before) {
                patch.insert(event_id(at.0, ordinal), after.get(&ordinal).map(|edit| proto::InstantSeriesManifest {
                    events: vec![manifest_wire::FeedEdit { version: Some(at.0), ordinal: Some(ordinal), edit: Some(encode_edit(edit)) }],
                    ..Default::default()
                }.encode_to_vec()));
            }
        }
    }

    fn patch_blocks(&self, old: &Self, patch: &mut Patch) -> Result<()> {
        let empty = Blocks::default();
        for key in self.series.changed(&old.series) {
            let before = old.series.get(key).map_or(&empty, PersistedTimeSeriesStore::blocks);
            let after = self.series.get(key).map_or(&empty, PersistedTimeSeriesStore::blocks);
            for at in after.entries.changed(&before.entries) {
                let Some(block) = after.entries.get(at) else {
                    patch.insert(block_id(key, at.0), None);
                    continue;
                };
                if before.entries.get(at) == Some(block) { continue; }
                patch.insert(block_id(key, block.created_at.0), Some(proto::InstantSeriesManifest {
                    series: vec![manifest_wire::SeriesEntry {
                        schema: key.table.schema.clone(), table: key.table.table.clone(), place: Some(key.place.clone()),
                        series_id: Some(key.series_id.clone()), blocks: vec![encode_block_entry(block)?],
                    }], ..Default::default()
                }.encode_to_vec()));
            }
        }
        Ok(())
    }
}

/// Cold restore accepts one record per address and restores creation
/// order before using the same validators as standalone snapshots.
#[derive(Default)]
pub(crate) struct SeriesRecords {
    header: Option<proto::InstantSeriesManifest>,
    tables: Vec<manifest_wire::TableName>,
    marks: Vec<manifest_wire::ErasedTable>,
    blocks: BTreeMap<InstantSeriesKey, Vec<manifest_wire::BlockEntry>>,
    events: Vec<manifest_wire::FeedEdit>,
    times: Vec<manifest_wire::EditTime>,
}

/// Visit length-delimited fields without constructing a message or copying
/// its bytes. Prost still checks types and the canonical encoding below.
fn fields(mut raw: &[u8], mut visit: impl FnMut(u32, &[u8]) -> Result<()>) -> Result<()> {
    use prost::encoding::{WireType, decode_key, skip_field};
    while !raw.is_empty() {
        let (tag, wire) = decode_key(&mut raw).map_err(malformed)?;
        if wire == WireType::LengthDelimited {
            let len = prost::decode_length_delimiter(&mut raw).map_err(malformed)?;
            let (field, rest) = raw.split_at_checked(len).ok_or_else(|| invalid("Short series record field"))?;
            visit(tag, field)?;
            raw = rest;
        } else {
            skip_field(wire, tag, &mut raw, Default::default()).map_err(malformed)?;
        }
    }
    Ok(())
}

/// Prost pushes one element at a time. Include the spare slots of the
/// growing vector, including its initial allocation for short lists.
pub(super) fn repeated_bytes<T>(count: usize) -> usize {
    vector_charge(count, count.checked_next_power_of_two(), size_of::<T>())
}

fn growth<T>(count: usize) -> Option<usize> {
    additional_bytes(repeated_bytes::<T>(count), repeated_bytes::<T>(count + 1))
}

/// Follow a schema path, counting across every occurrence of an enclosing
/// message because prost can merge several occurrences into the same field.
fn repeated<T>(
    raw: &[u8], path: &[u32], count: &mut usize, slack: fn(usize) -> usize, budget: &mut DecodeBudget<'_>,
) -> Result<()> {
    let Some((&wanted, rest)) = path.split_first() else {
        let extra = records_w43_step::repeated_charge(growth::<T>(*count), slack(raw.len()));
        *count += 1;
        if let Some(bytes) = extra { budget.charge(bytes, 0)?; }
        return Ok(());
    };
    fields(raw, |tag, bytes| {
        if records_w43_step::path_matches(tag, wanted) { repeated::<T>(bytes, rest, count, slack, budget)?; }
        Ok(())
    })
}

fn entry_size<T>(entries: &[T]) -> (usize, usize) {
    records_w43_step::entry_allocation(growth::<T>(entries.len()), size_of::<T>())
}

fn block_size(bytes: &[u8]) -> Result<(usize, usize)> {
    let mut seen = false;
    fields(bytes, |tag, _| {
        seen = observe_block(seen, tag).ok_or_else(|| invalid("Expected one series block per catalog record"))?;
        Ok(())
    })?;
    Ok(block_allocation(size_of::<manifest_wire::SeriesEntry>(), size_of::<manifest_wire::BlockEntry>()))
}

/// An address carries at most one top-level entry and one block.
/// Bound those before prost runs and admit every growing list inside the entry.
fn admit_record(records: &SeriesRecords, raw: &[u8], budget: &mut DecodeBudget<'_>) -> Result<()> {
    let mut entry = None;
    fields(raw, |tag, bytes| {
        let sizes = match payload(tag) {
            Payload::Table => entry_size(&records.tables),
            Payload::Series => block_size(bytes)?,
            Payload::Event => {
                // FeedEdit.edit -> InstantSeriesEdit.put -> Sample.units.
                repeated::<Vec<u8>>(bytes, &[3, 4, 4], &mut 0, unit_slack, budget)?;
                entry_size(&records.events)
            }
            Payload::Marks => {
                repeated::<manifest_wire::EraseSpan>(bytes, &[4], &mut 0, |_| 0, budget)?;
                entry_size(&records.marks)
            }
            Payload::Time => entry_size(&records.times),
            Payload::Other => return Ok(()),
        };
        entry = records_w43_step::first_payload(entry, sizes);
        if entry.is_none() { return Err(invalid("Multiple series catalog entries")); }
        Ok(())
    })?;
    let (resident, scratch) = record_charge(raw.len(), entry);
    budget.charge(resident, scratch)
}

fn decode_record(raw: &[u8]) -> Result<proto::InstantSeriesManifest> {
    let record = proto::InstantSeriesManifest::decode(raw).map_err(malformed)?;
    let shape = Shape {
        floor: record.retained_floor.is_some(),
        erased_count: record.erased_count.is_some(),
        through: record.value_through.is_some(),
        tables: record.registered_tables.len(),
        marks: record.erased.len(),
        series: record.series.len(),
        events: record.events.len(),
        times: record.edit_times.len(),
    };
    if !records_w43_step::canonical_record(single_record(shape), || record.encode_to_vec() == raw) {
        return Err(invalid("Invalid series catalog record"));
    }
    Ok(record)
}

impl SeriesRecords {
    pub(crate) fn take(&mut self, raw: &[u8], budget: &mut DecodeBudget<'_>) -> Result<Digest> {
        admit_record(self, raw, budget)?;
        let record = decode_record(raw)?;
        let id = self.insert(record)?;
        budget.charge(0, 0)?;
        Ok(id)
    }

    fn insert(&mut self, mut record: proto::InstantSeriesManifest) -> Result<Digest> {
        if let Some(table) = record.registered_tables.pop() {
            let id = table_id(Address::Table, &TableRef::new(&table.schema, &table.table));
            self.tables.push(table);
            return Ok(id);
        }
        if let Some(mark) = record.erased.pop() {
            let id = table_id(Address::Marks, &TableRef::new(&mark.schema, &mark.table));
            self.marks.push(mark);
            return Ok(id);
        }
        if let Some(series) = record.series.pop() { return self.take_block(series); }
        if let Some(event) = record.events.pop() {
            let at = SNAPSHOT.required(event.version, "the version of a series edit")?;
            let id = event_id(at, SNAPSHOT.required(event.ordinal, "the ordinal of a series edit")?);
            self.events.push(event);
            return Ok(id);
        }
        if let Some(time) = record.edit_times.pop() {
            let id = time_id(SNAPSHOT.required(time.version, "the version of a series commit")?);
            self.times.push(time);
            return Ok(id);
        }
        if self.header.replace(record).is_some() { return Err(invalid("Repeated series catalog header")); }
        Ok(address(Address::Header, &[]))
    }

    fn take_block(&mut self, mut series: manifest_wire::SeriesEntry) -> Result<Digest> {
        let key = series_key(decode_table_ref(series.schema, series.table)?, series.place, series.series_id)?;
        if !records_w43_step::single_block(series.blocks.len()) { return Err(invalid("Expected one series block per catalog record")); }
        let block = series.blocks.pop().ok_or_else(|| invalid("Missing series block"))?;
        let id = block_id(&key, SNAPSHOT.required(block.created_at, "the creation of a series block")?);
        self.blocks.entry(key).or_insert_with(|| Vec::with_capacity(1)).push(block);
        Ok(id)
    }

    pub(crate) fn finish(mut self, budget: &mut DecodeBudget<'_>) -> Result<InstantSeriesManifest> {
        let mut image = self.header.ok_or_else(|| invalid("Missing series catalog header"))?;
        image.registered_tables = self.tables;
        image.erased = self.marks;
        image.series = self.blocks.into_iter().map(|(key, mut blocks)| {
            blocks.sort_unstable_by_key(|block| block.created_at);
            manifest_wire::SeriesEntry { schema: key.table.schema, table: key.table.table,
                place: Some(key.place), series_id: Some(key.series_id), blocks }
        }).collect();
        self.events.sort_unstable_by_key(|event| (event.version, event.ordinal));
        image.events = self.events;
        self.times.sort_unstable_by_key(|time| time.version);
        image.edit_times = self.times;
        let manifest = decode_manifest_within(image, budget)?;
        if manifest.is_empty() { return Err(invalid("Empty series subtree")); }
        Ok(manifest)
    }
}

pub(super) fn encode_marks(table: &TableRef, marks: &EraseMarks) -> manifest_wire::ErasedTable {
    manifest_wire::ErasedTable {
        schema: table.schema.clone(), table: table.table.clone(),
        spans: marks.spans().iter().map(|span| manifest_wire::EraseSpan { first: Some(span.first), last: Some(span.last) }).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::{errors::MEMORY_BUDGET_EXCEEDED, memory::MemoryBudget};

    #[test]
    fn vector_charges_follow_allocations_and_cap_overflow() {
        assert_eq!(repeated_bytes::<u64>(0), 0);
        assert_eq!(growth::<u64>(0), Some(32));
        assert_eq!(growth::<u64>(3), None);
        assert_eq!(growth::<u64>(4), Some(32));
        assert_eq!(growth::<u64>(8), Some(64));
        assert_eq!(repeated_bytes::<u64>(usize::MAX), usize::MAX);
        assert_eq!(record_charge(9, Some((64, 8))), (73, 41));
        assert_eq!(record_charge(9, None), (9, 9));
    }

    #[test]
    fn only_a_second_block_field_is_a_duplicate() {
        assert_eq!(observe_block(false, 5), Some(true));
        assert_eq!(observe_block(true, 4), Some(true));
        assert_eq!(observe_block(true, 5), None);
    }

    fn refused_before_decode(message: proto::InstantSeriesManifest) {
        let mut raw = message.encode_to_vec();
        let node = MemoryBudget::new(4 * raw.len());
        let require = |held: usize, scratch| node.reserve(held.saturating_add(scratch)).map(drop);
        // A trailing invalid key would win if the decoder reached the end.
        raw.push(0);
        let mut budget = DecodeBudget::Opening { held: 0, require: &require };
        let error = SeriesRecords::default().take(&raw, &mut budget).unwrap_err();
        assert_eq!(error.code, MEMORY_BUDGET_EXCEEDED);
        assert!(node.peak_bytes() > raw.len());
    }

    #[test]
    fn short_feed_units_reserve_their_minimum_capacity_beside_the_wire_bytes() -> Result<()> {
        use rtdb_tx_contract::fold::{InstantSeriesEdit, instant_series_edit};
        let put = instant_series_edit::Sample {
            units: vec![vec![], vec![1], vec![2; 7], vec![3; 8], vec![4; 9]], ..Default::default()
        };
        let edit = InstantSeriesEdit { op: Some(instant_series_edit::Op::Put(put)), ..Default::default() };
        let raw = proto::InstantSeriesManifest {
            events: vec![manifest_wire::FeedEdit { version: Some(1), ordinal: Some(0), edit: Some(edit) }],
            ..Default::default()
        }.encode_to_vec();
        let mut budget = DecodeBudget::Opening { held: 0, require: &|_, _| Ok(()) };
        SeriesRecords::default().take(&raw, &mut budget)?;
        let DecodeBudget::Opening { held, .. } = budget else { unreachable!() };
        let vectors = repeated_bytes::<manifest_wire::FeedEdit>(1) + repeated_bytes::<Vec<u8>>(5);
        assert_eq!(held, raw.len() + vectors + 7 + 1);
        Ok(())
    }

    #[test]
    fn repeated_feed_units_are_admitted_before_prost_expands_the_put() {
        use rtdb_tx_contract::fold::{InstantSeriesEdit, instant_series_edit};
        let put = instant_series_edit::Sample { units: vec![vec![]; 4096], ..Default::default() };
        let edit = InstantSeriesEdit { op: Some(instant_series_edit::Op::Put(put)), ..Default::default() };
        refused_before_decode(proto::InstantSeriesManifest {
            events: vec![manifest_wire::FeedEdit { version: Some(1), ordinal: Some(0), edit: Some(edit) }],
            ..Default::default()
        });
    }

    #[test]
    fn repeated_empty_spans_are_admitted_before_prost_expands_the_table() {
        let mark = manifest_wire::ErasedTable {
            schema: "app".into(), table: "samples".into(), spans: vec![Default::default(); 4096],
        };
        refused_before_decode(proto::InstantSeriesManifest { erased: vec![mark], ..Default::default() });
    }

    #[test]
    fn converting_erase_spans_needs_room_beside_the_wire_vector() {
        let mark = manifest_wire::ErasedTable {
            schema: "app".into(), table: "samples".into(), spans: vec![Default::default(); 64],
        };
        let wire = repeated_bytes::<manifest_wire::EraseSpan>(mark.spans.len());
        let node = MemoryBudget::new(wire + 64 * size_of::<EraseSpan>() - 1);
        let require = |held: usize, scratch| node.reserve(held.saturating_add(scratch)).map(drop);
        let mut budget = DecodeBudget::Opening { held: wire, require: &require };
        let error = decode_manifest_erased(&mut InstantSeriesManifest::new(), Some(1), vec![mark], &mut budget).unwrap_err();
        assert_eq!(error.code, MEMORY_BUDGET_EXCEEDED);
    }
}
