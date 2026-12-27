//! A checkpoint stores a content commitment in place of each binary value.
//! The origin, never the apparent shape of client bytes, distinguishes an
//! indexed slot from a later log put. Packing preserves that origin.
use super::*;
use bytes::Bytes;
use rtdb_typed::read::series::Values;
use sha2::{Digest as _, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_step;

type Directory = BTreeMap<[u8; 32], (u64, Option<Bytes>)>;

/// The writer can checkpoint a live head repeatedly without installing it.
/// A projection belongs to the catalog that published its extents. Its key
/// binds both the immutable source bytes (including creation) and the cut
/// that distinguished raw values from commitments in those bytes.
#[derive(Clone, Debug, Default)]
pub(crate) struct SeriesProjections(Arc<BTreeMap<([u8; 32], u64), Arc<ProjectedBlock>>>);

#[derive(Debug)]
struct ProjectedBlock {
    block: PersistedTimeSeriesBlock,
    slots: Arc<[SlotImage]>,
    decode_bytes: u64,
}

impl SeriesProjections {
    pub(crate) fn held_bytes(&self) -> usize {
        self.0.values().fold(0usize, |total, image| {
            values_step::held_with(total, std::mem::size_of::<ProjectedBlock>() + 128, image.block.bytes.len(),
                std::mem::size_of_val(image.slots.as_ref()))
        })
    }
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
        scratch.charge(length.min(width))?;
        self.pages.load_prefix(id, length, |first| {
            let prefix = keep(first)?;
            if length > width { scratch.charge(prefix as u64)?; }
            Ok(prefix)
        }).await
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
            values.entry(id).or_insert((len, None));
        } else {
            let payload = std::mem::take(&mut sample.value);
            let id: [u8; 32] = Sha256::digest(&payload).into();
            let len = payload.len() as u64;
            values.entry(id).or_insert_with(|| (len, Some(Bytes::from(payload))));
            sample.value.extend(id);
            sample.value.extend(len.to_be_bytes());
        }
        Ok(())
    }

    fn project_block(&self, block: &PersistedTimeSeriesBlock, through: Version, values: &mut Directory) -> Result<ProjectedBlock> {
        let (_, _, origins, mut samples) = PersistedTimeSeriesStore::decode_block_samples(block)?;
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

    pub(crate) fn checkpoint_values(
        &self, through: Version, prior: &SeriesProjections,
    ) -> Result<(Self, Directory, SeriesProjections)> {
        let mut projections = BTreeMap::new();
        let mut values = Directory::new();
        let mut next = self.clone();
        next.value_through = through.0;
        for (&version, edits) in &mut next.events {
            for (_, edit) in edits {
                if let Op::Put(row) = &mut edit.op { self.project(version, row, &mut values)?; }
            }
        }
        for store in next.series.values_mut() {
            self.checkpoint_store(store, through, prior, &mut values, &mut projections)?;
        }
        Ok((next, values, SeriesProjections(Arc::new(projections))))
    }

    /// Traces what the projected blocks of a store name, and projects the rest of its blocks.
    fn checkpoint_store(
        &self, store: &mut PersistedTimeSeriesStore, through: Version, prior: &SeriesProjections,
        values: &mut Directory, projections: &mut BTreeMap<([u8; 32], u64), Arc<ProjectedBlock>>,
    ) -> Result<()> {
        if !values_step::is_paired(store.inline.len(), store.blocks.len()) { return Err(invalid("Missing inline block extent")); }
        let split = store.blocks.partition_point(|block| values_step::is_projected(block.created_at.0, self.value_through));
        // Erasure, packing and rewind can drop references even in the stable prefix.
        // Trace the retained extents, never the entire previous directory.
        for image in store.inline.iter().take(split).flat_map(|extent| extent.slots.iter()) {
            let (id, len) = image.value.ok_or_else(|| invalid("Missing checkpoint commitment"))?;
            if !self.pages.contains(&id, len) { return Err(invalid("Missing series value extent")); }
            values.entry(id).or_insert((len, None));
        }
        for (block, extent) in store.blocks.iter_mut().zip(&mut store.inline).skip(split) {
            let key = (block.block_id, self.value_through);
            let projection = self.projection(block, through, prior.0.get(&key), values)?;
            // Masks are mutable and never part of the cached immutable descriptor.
            let masks = std::mem::take(&mut block.retractions);
            *block = projection.block.clone();
            block.retractions = masks;
            extent.decode_bytes = projection.decode_bytes;
            extent.slots = Arc::clone(&projection.slots);
            projections.insert(key, projection);
        }
        store.value_through = through.0;
        Ok(())
    }

    /// The projection of a block: the earlier one where there is one, and else a new one.
    fn projection(
        &self, block: &PersistedTimeSeriesBlock, through: Version, previous: Option<&Arc<ProjectedBlock>>, values: &mut Directory,
    ) -> Result<Arc<ProjectedBlock>> {
        let Some(previous) = previous else { return Ok(Arc::new(self.project_block(block, through, values)?)) };
        for slot in previous.slots.iter() {
            let (id, len) = slot.value.ok_or_else(|| invalid("Missing projected value commitment"))?;
            values.entry(id).or_insert((len, None));
        }
        Ok(Arc::clone(previous))
    }

    pub(crate) fn bind_pages(&mut self, pages: crate::catalog::SeriesPages, through: Version) -> Result<()> {
        if !values_step::is_same_cut(self.is_empty(), self.value_through, through.0) {
            return Err(invalid("Series value directory at a different cut"));
        }
        let named = self.named_values(&pages)?;
        if !values_step::reaches_all(named.len(), pages.len()) { return Err(invalid("Unreachable series value in checkpoint")); }
        self.pages = pages;
        Ok(())
    }

    /// The values that the edits and the samples name. `pages` has to hold each of them.
    fn named_values(&self, pages: &crate::catalog::SeriesPages) -> Result<std::collections::BTreeSet<[u8; 32]>> {
        let mut ids = std::collections::BTreeSet::new();
        let mut check = |(id, len)| -> Result<()> {
            if !pages.contains(&id, len) { return Err(invalid("Series index names an absent value")); }
            ids.insert(id);
            Ok(())
        };
        for (_, edit) in self.events.values().flatten() {
            if let Op::Put(sample) = &edit.op { check(reference(&sample.value)?)?; }
        }
        for image in self.series.values().flat_map(|store| &store.inline).flat_map(|extent| extent.slots.iter()) {
            check(image.value.ok_or_else(|| invalid("Unprojected checkpoint sample"))?)?;
        }
        Ok(ids)
    }
}
