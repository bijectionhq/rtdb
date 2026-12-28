//! A checkpoint stores a content commitment in place of each binary value.
//! The origin, never the apparent shape of client bytes, distinguishes an
//! indexed slot from a later log put. Packing preserves that origin.
use super::*;
use bytes::Bytes;
use rtdb_typed_model::read::series::Values;
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_w42_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_w43_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_w47_step;

type Directory = BTreeMap<[u8; 32], ValueDelta>;

/// Occurrences in blocks and in the retained feed have independent lifetimes.
#[derive(Debug)]
pub(crate) struct ValueDelta {
    pub(crate) length: u64,
    pub(crate) added: usize,
    pub(crate) removed: usize,
    pub(crate) payload: Option<Bytes>,
}

fn occurrence(values: &mut Directory, (id, length): ([u8; 32], u64)) -> Result<&mut ValueDelta> {
    let entry = values.entry(id).or_insert(ValueDelta { length, added: 0, removed: 0, payload: None });
    if !values_w43_step::same_length(entry.length, length) { return Err(invalid("Inconsistent series value lengths")); }
    Ok(entry)
}

#[derive(Debug)]
struct ProjectedBlock {
    block: PersistedTimeSeriesBlock,
    slots: Arc<[SlotImage]>,
    decode_bytes: u64,
}

pub(super) fn reference(bytes: &[u8]) -> Result<([u8; 32], u64)> {
    let bad = || invalid("Malformed series value reference");
    let (id, length) = bytes.split_first_chunk::<32>().ok_or_else(bad)?;
    Ok((*id, u64::from_be_bytes(length.try_into().map_err(|_| bad())?)))
}

impl Values for InstantSeriesManifest {
    fn reference(&self, origin: Version, sample: &Sample) -> Result<Option<([u8; 32], u64)>> {
        if !values_step::is_committed(origin.0, self.value_through) { return Ok(None); }
        let (id, len) = reference(&sample.value)?;
        if !self.pages.contains(&id, len) { return Err(invalid("Missing series value extent")); }
        Ok(Some((id, len)))
    }

    fn load_scratch(&self, length: u64) -> u64 { crate::catalog::SeriesPages::load_scratch(length) }

    async fn load(&self, id: [u8; 32], length: u64) -> Result<Bytes> { self.pages.load(id, length).await }

    async fn load_prefix(
        &self, id: [u8; 32], length: u64, scratch: &mut impl rtdb_budget::admission::Admission,
        keep: impl FnOnce(&[u8]) -> Result<usize> + Send,
    ) -> Result<Bytes> {
        let width = crate::catalog::SeriesPages::WIDTH as u64;
        scratch.charge(values_w42_step::first_charge(length, width))?;
        self.pages.load_prefix(id, length, |first| {
            let prefix = keep(first)?;
            if let Some(bytes) = values_w42_step::copy_charge(length, width, prefix as u64) {
                scratch.charge(bytes)?;
            }
            Ok(prefix)
        }).await
    }
}

impl PersistedTimeSeriesStore {
    pub(super) fn reserved_bytes(&self, name: usize, routes: usize) -> usize {
        values_step::held_with(0, name, self.catalog_bytes, routes)
    }
}

impl InstantSeriesManifest {
    /// Resolve a retained feed or hold image only after policy admission.
    pub async fn materialize(
        &self, origin: Version, sample: &mut Sample, charge: impl FnOnce(u64) -> Result<()>,
    ) -> Result<()> {
        if let Some((id, len)) = self.reference(origin, sample)? {
            charge(values_step::read_charge(len, self.load_scratch(len)))?;
            sample.value = self.load(id, len).await?.to_vec();
        }
        Ok(())
    }

    fn project(&self, version: Version, sample: &mut Sample, values: &mut Directory) -> Result<()> {
        if let Some((id, len)) = self.reference(version, sample)? {
            occurrence(values, (id, len))?.added += 1;
        } else {
            let payload = std::mem::take(&mut sample.value);
            let id: [u8; 32] = Sha256::digest(&payload).into();
            let len = payload.len() as u64;
            let change = occurrence(values, (id, len))?;
            change.added += 1;
            change.payload.get_or_insert_with(|| Bytes::from(payload));
            sample.value.extend(id);
            sample.value.extend(len.to_be_bytes());
        }
        Ok(())
    }

    fn project_block(&self, block: &PersistedTimeSeriesBlock, through: Version, values: &mut Directory) -> Result<ProjectedBlock> {
        let (_, _, origins, mut samples) = PersistedTimeSeriesStore::decode_block_samples(block, &mut DecodeBudget::Resident)?;
        let mut slots = Vec::with_capacity(samples.len());
        for (&origin, row) in origins.iter().zip(&mut samples) {
            self.project(origin, row, values)?;
            slots.push(SlotImage::new(origin, row, through.0)?);
        }
        let columns = PersistedTimeSeriesBlock::sample_columns(&samples, origins.iter().map(|v| v.0 as i64).collect())?;
        let bytes = columns.encode()?;
        let payload = TimeSeriesExtents::read(&bytes)?.payload_bytes();
        Ok(ProjectedBlock {
            block: PersistedTimeSeriesBlock::describe_samples(block.created_at, &samples, &columns, bytes.into()),
            slots: slots.into(),
            decode_bytes: PersistedTimeSeriesStore::estimate_inline_decode_bytes(payload, &columns, &samples),
        })
    }

    /// Start with the previous projection, whose revision identities correspond
    /// to the writer's raw head. No raw bytes survive in the projection.
    pub(crate) fn checkpoint_values(&self, through: Version, prior: &Self) -> Result<(Self, Directory)> {
        let latest = self.events.iter().next_back().map(|(at, _)| at.0);
        if !values_w47_step::history_fits(self.retained_floor, latest, through.0) {
            return Err(invalid("Series history above checkpoint cut"));
        }
        let mut changes = Directory::new();
        let empty = Revisions::default();
        let events = self.events.projection(&prior.events, |&at, edits, old| {
            let batch = edits.unwrap_or(&empty).projection(old.unwrap_or(&empty), |&ordinal, edit, before| {
                let mut projected = self.checkpoint_edit(at, ordinal, edit, before, &mut changes)?;
                if let Some(Edit { op: Op::Put(row), .. }) = &mut projected { self.project(at, row, &mut changes)?; }
                Ok(projected)
            })?;
            Ok(edits.map(|_| batch))
        })?;
        let series = self.checkpoint_series(prior, through, &mut changes)?;
        let next = Self {
            pages: Default::default(), value_through: self.projection_cut(through), retained_floor: self.retained_floor,
            registered_tables: self.registered_tables.clone(), erased: self.erased.clone(),
            edit_times: self.edit_times.clone(), feed_bytes: self.feed_bytes, catalog_bytes: self.catalog_bytes, events, series,
        };
        Ok((next, changes))
    }

    fn checkpoint_edit(
        &self, at: Version, ordinal: u64, edit: Option<&Edit>, before: Option<&Edit>, changes: &mut Directory,
    ) -> Result<Option<Edit>> {
        if let Some(Edit { op: Op::Put(row), .. }) = before {
            occurrence(changes, reference(&row.value)?)?.removed += 1;
        }
        let Some(edit) = edit else { return Ok(None) };
        let registered = self.registered_tables.get(&edit.table.table_ref()).map(|v| v.0);
        if !store_step::feed_event_position_valid(at.0, ordinal, self.retained_floor, None, registered) {
            return Err(invalid("Invalid checkpoint feed position"));
        }
        Ok(Some(edit.clone()))
    }

    fn checkpoint_series(
        &self, prior: &Self, through: Version, changes: &mut Directory,
    ) -> Result<Revisions<InstantSeriesKey, PersistedTimeSeriesStore>> {
        let empty = PersistedTimeSeriesStore::default();
        self.series.projection(&prior.series, |_, store, old| {
            let old = old.unwrap_or(&empty);
            if let Some(store) = store {
                self.checkpoint_store(store, old, through, changes).map(Some)
            } else {
                for extent in old.inline.values() { extent.release(changes)?; }
                Ok(None)
            }
        })
    }

    fn retain_slots(&self, slots: &[SlotImage], changes: &mut Directory) -> Result<()> {
        for slot in slots {
            let pair = slot.value.ok_or_else(|| invalid("Missing checkpoint commitment"))?;
            if !self.pages.contains(&pair.0, pair.1) { return Err(invalid("Missing series value extent")); }
            occurrence(changes, pair)?.added += 1;
        }
        Ok(())
    }

    /// Independently packed runs can share a projection and its directory counts.
    /// The block pass still installs the latest masks and checks their cut.
    fn reuse_projection(&self, before: &InlineExtent, source: ([u8; 32], u64), slots: &[SlotImage]) -> Result<bool> {
        let previous = before.projected_from.map(|(id, cut)| (id == source.0, cut));
        if !timeseries_store_w43_step::same_projection(previous, source.1) { return Ok(false); }
        for (id, length) in slots.iter().filter_map(|slot| slot.value) {
            if !self.pages.contains(&id, length) { return Err(invalid("Missing series value extent")); }
        }
        Ok(true)
    }

    fn checkpoint_store(
        &self, store: &PersistedTimeSeriesStore, old: &PersistedTimeSeriesStore, through: Version, changes: &mut Directory,
    ) -> Result<PersistedTimeSeriesStore> {
        if !values_step::is_paired(store.inline.len(), store.blocks.len()) { return Err(invalid("Missing inline block extent")); }
        let mut projected = BTreeMap::new();
        let inline = store.inline.projection(&old.inline, |&index, extent, before| {
            let Some(mut extent) = extent.cloned() else {
                if let Some(before) = before { before.release(changes)?; }
                return Ok(None);
            };
            let block = store.blocks.entries.get(&index).ok_or_else(|| invalid("Missing inline block"))?;
            let source = (block.block_id, self.value_through);
            if let Some(before) = before {
                if self.reuse_projection(before, source, &extent.slots)? { return Ok(Some(before.clone())); }
                before.release(changes)?;
            }
            if values_step::is_projected(block.created_at.0, self.value_through) {
                self.retain_slots(&extent.slots, changes)?;
                projected.insert(index, block.clone());
            } else {
                let projection = self.project_block(block, through, changes)?;
                extent.projected_from = Some(source);
                extent.decode_bytes = projection.decode_bytes;
                extent.slots = projection.slots;
                projected.insert(index, projection.block);
            }
            Ok(Some(extent))
        })?;
        let blocks = Self::checkpoint_blocks(&store.blocks, &old.blocks, through, projected)?;
        Ok(PersistedTimeSeriesStore { blocks, inline, ..store.clone() })
    }

    fn checkpoint_blocks(
        current: &Blocks, prior: &Blocks, through: Version, mut projected: BTreeMap<Version, PersistedTimeSeriesBlock>,
    ) -> Result<Blocks> {
        let blocks = current.entries.projection(&prior.entries, |index, block, previous| {
            let Some(block) = block else { return Ok(None) };
            if !values_w47_step::block_fits(block.last_change().0, through.0) { return Err(invalid("Series block above checkpoint cut")); }
            let mut image = projected.remove(index).or_else(|| previous.cloned())
                .ok_or_else(|| invalid("Missing projected block"))?;
            image.retractions = block.retractions.clone();
            Ok(Some(image))
        })?;
        Ok(current.with_entries(blocks))
    }

    fn named_values(&self) -> Result<Directory> {
        let mut named = Directory::new();
        for edit in self.events.values().flat_map(Revisions::values) {
            if let Op::Put(sample) = &edit.op { occurrence(&mut named, reference(&sample.value)?)?.added += 1; }
        }
        for store in self.series.values() {
            for extent in store.inline.values() {
                for slot in extent.slots.iter() {
                    occurrence(&mut named, slot.value.ok_or_else(|| invalid("Unprojected checkpoint sample"))?)?.added += 1;
                }
            }
        }
        Ok(named)
    }

    /// The cold path independently counts every slot, including masked slots,
    /// and every put, including superseded puts without a corresponding slot.
    pub(crate) fn check_directory(&self, pages: &crate::catalog::SeriesPages) -> Result<()> {
        let named = self.named_values()?;
        for (id, value) in &named {
            if !pages.matches(id, value.length, value.added) { return Err(invalid("Series value occurrence count mismatch")); }
        }
        if !values_step::reaches_all(named.len(), pages.len()) { return Err(invalid("Unreachable series value in checkpoint")); }
        Ok(())
    }

    // A floor alone has no value origins. Give its header a stable cut.
    fn projection_cut(&self, through: Version) -> u64 {
        values_step::directory_cut(self.has_tables(), through.0)
    }

    pub(crate) fn check_value_cut(&self, through: Version) -> Result<()> {
        if !values_step::is_same_cut(self.is_empty(), self.value_through, self.projection_cut(through)) {
            return Err(invalid("Series value directory at a different cut"));
        }
        Ok(())
    }

    pub(crate) fn bind_pages(&mut self, pages: crate::catalog::SeriesPages, through: Version, floor: Version) -> Result<()> {
        self.check_value_cut(through)?;
        if !store_step::series_floor_matches_manifest(floor.0, self.retained_floor) {
            return Err(invalid("Series floor differs from register"));
        }
        self.pages = pages;
        Ok(())
    }
}

impl InlineExtent {
    fn release(&self, changes: &mut Directory) -> Result<()> {
        for slot in self.slots.iter() {
            occurrence(changes, slot.value.ok_or_else(|| invalid("Missing projected value commitment"))?)?.removed += 1;
        }
        Ok(())
    }
}

#[test]
fn independently_packed_columns_reuse_the_projection_but_take_the_latest_masks() -> Result<()> {
    let table = rtdb_typed_model::model::TableName::new("app", "samples").unwrap();
    let edit = |op| Edit {
        table: table.clone(), place: vec![1], series_id: vec![2], key_payload: vec![], label: vec![3], op,
    };
    let mut raw = InstantSeriesManifest::new();
    for version in 1..=2 {
        let put = edit(Op::Put(Sample {
            at_micros: version as i64, label: vec![3], value: vec![version as u8], units: [vec![4; 8]].into(),
            accepted_micros: None, expires_micros: None, expires_after_micros: None,
        }));
        raw.apply_delta(&InstantSeriesDelta {
            version: Version(version), registrations: vec![table.table_ref()], edits: vec![put],
        })?;
    }
    let mut prepared = raw.clone();
    prepared.compact_through(Version(2))?;
    let (prior, _) = prepared.checkpoint_values(Version(2), &Default::default())?;
    raw.compact_through(Version(2))?;
    raw.apply_delta(&InstantSeriesDelta {
        version: Version(3), registrations: vec![], edits: vec![edit(Op::Point(1))],
    })?;
    let (next, changes) = raw.checkpoint_values(Version(3), &prior)?;
    let (key, store) = prior.series.iter().next().unwrap();
    let before = &store.blocks()[0];
    let after = &next.series[key].blocks()[0];
    assert!(changes.is_empty());
    assert!(Arc::ptr_eq(&before.bytes, &after.bytes));
    assert_ne!(before.retractions, after.retractions);
    let (full, _) = raw.checkpoint_values(Version(3), &Default::default())?;
    assert_eq!(next.encode_standalone()?, full.encode_standalone()?);
    Ok(())
}
