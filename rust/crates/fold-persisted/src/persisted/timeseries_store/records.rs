//! One independently addressable register record. The address excludes the
//! payload, including masks, so replacing a block edits the same radix path.
use super::*;
use imbl::ordmap::DiffItem;
use sha2::{Digest as _, Sha256};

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
        if self.is_empty() != old.is_empty() || self.value_through != old.value_through
            || self.retained_floor != old.retained_floor || self.erased.len() != old.erased.len()
        {
            patch.insert(address(0, &[]), (!self.is_empty()).then(|| proto::InstantSeriesManifest {
                value_through: Some(self.value_through), retained_floor: Some(self.retained_floor),
                erased_count: Some(self.erased.len() as u64), ..Default::default()
            }.encode_to_vec()));
        }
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
        for (time, at) in changed(&old.edit_times, &self.edit_times) {
            let item = patch.entry(time_id(at.0)).or_default();
            if self.edit_times.contains_key(&(*time, *at)) {
                *item = Some(proto::InstantSeriesManifest {
                    edit_times: vec![manifest_wire::EditTime { version: Some(at.0), time: Some(time.0) }], ..Default::default()
                }.encode_to_vec());
            }
        }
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
        Ok(patch)
    }
}

/// Cold installation accepts one record per address and restores creation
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

impl SeriesRecords {
    pub(crate) fn take(&mut self, raw: &[u8]) -> Result<Digest> {
        let mut record = proto::InstantSeriesManifest::decode(raw).map_err(malformed)?;
        let header = record.retained_floor.is_some() || record.erased_count.is_some() || record.value_through.is_some();
        let count = usize::from(header) + record.registered_tables.len() + record.erased.len() + record.series.len()
            + record.events.len() + record.edit_times.len();
        if count != 1 || record.encode_to_vec() != raw { return Err(invalid("Invalid series catalog record")); }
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
        if let Some(mut series) = record.series.pop() {
            let key = series_key(decode_table_ref(series.schema, series.table)?, series.place, series.series_id)?;
            if series.blocks.len() != 1 { return Err(invalid("Expected one series block per catalog record")); }
            let block = series.blocks.pop().ok_or_else(|| invalid("Missing series block"))?;
            let id = block_id(&key, SNAPSHOT.required(block.created_at, "the creation of a series block")?);
            self.blocks.entry(key).or_default().push(block);
            return Ok(id);
        }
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

    pub(crate) fn finish(mut self) -> Result<InstantSeriesManifest> {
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
        let manifest = decode_manifest_proto(image)?;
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
