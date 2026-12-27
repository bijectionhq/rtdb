//! One independently addressable register record. The address excludes the
//! payload, including masks, so replacing a block edits the same radix path.
use super::*;
use imbl::ordmap::DiffItem;
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod records_w43_step;
use records_w43_step::{Header, HeaderEdit, Shape, header_edit, single_record};

type Digest = [u8; 32];

fn address(kind: u8, fields: &[&[u8]]) -> Digest {
    let mut hash = Sha256::new_with_prefix(b"rtdb.series.record/v1");
    hash.update([kind]);
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    hash.finalize().into()
}

fn table_id(kind: u8, table: &TableRef) -> Digest {
    address(kind, &[table.schema.as_bytes(), table.table.as_bytes()])
}

fn block_id(key: &InstantSeriesKey, created: u64) -> Digest {
    address(2, &[key.table.schema.as_bytes(), key.table.table.as_bytes(), &key.place, &key.series_id, &created.to_be_bytes()])
}

fn event_id(at: u64, ordinal: u64) -> Digest { address(3, &[&at.to_be_bytes(), &ordinal.to_be_bytes()]) }
fn time_id(at: u64) -> Digest { address(4, &[&at.to_be_bytes()]) }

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
        patch.insert(address(0, &[]), value);
    }

    fn patch_tables(&self, old: &Self, patch: &mut Patch) {
        for table in changed(&old.registered_tables, &self.registered_tables) {
            patch.insert(table_id(1, table), self.registered_tables.get(table).map(|at| proto::InstantSeriesManifest {
                registered_tables: vec![manifest_wire::TableName { schema: table.schema.clone(), table: table.table.clone(),
                    registered_at: Some(at.0) }], ..Default::default()
            }.encode_to_vec()));
        }
        for table in self.erased.by_table.changed(&old.erased.by_table) {
            patch.insert(table_id(5, table), self.erased.get(table).map(|marks| proto::InstantSeriesManifest {
                erased: vec![encode_marks(table, marks)], ..Default::default()
            }.encode_to_vec()));
        }
    }

    fn patch_times(&self, old: &Self, patch: &mut Patch) {
        for (time, at) in changed(&old.edit_times, &self.edit_times) {
            let item = patch.entry(time_id(at.0)).or_default();
            if self.edit_times.contains_key(&(*time, *at)) {
                *item = Some(proto::InstantSeriesManifest {
                    edit_times: vec![manifest_wire::EditTime { version: Some(at.0), time: Some(time.0) }], ..Default::default()
                }.encode_to_vec());
            }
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
    if !single_record(shape) || record.encode_to_vec() != raw {
        return Err(invalid("Invalid series catalog record"));
    }
    Ok(record)
}

impl SeriesRecords {
    pub(crate) fn take(&mut self, raw: &[u8]) -> Result<Digest> {
        let mut record = decode_record(raw)?;
        if let Some(table) = record.registered_tables.pop() {
            let id = table_id(1, &TableRef::new(&table.schema, &table.table));
            self.tables.push(table);
            return Ok(id);
        }
        if let Some(mark) = record.erased.pop() {
            let id = table_id(5, &TableRef::new(&mark.schema, &mark.table));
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
        Ok(address(0, &[]))
    }

    fn take_block(&mut self, mut series: manifest_wire::SeriesEntry) -> Result<Digest> {
        let key = series_key(decode_table_ref(series.schema, series.table)?, series.place, series.series_id)?;
        if series.blocks.len() != 1 { return Err(invalid("Expected one series block per catalog record")); }
        let block = series.blocks.pop().ok_or_else(|| invalid("Missing series block"))?;
        let id = block_id(&key, SNAPSHOT.required(block.created_at, "the creation of a series block")?);
        self.blocks.entry(key).or_default().push(block);
        Ok(id)
    }

    pub(crate) fn finish(mut self, charge: &mut dyn FnMut(usize, usize) -> Result<()>) -> Result<InstantSeriesManifest> {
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
        let manifest = decode_manifest_within(image, &mut DecodeBudget::Opening(charge))?;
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
