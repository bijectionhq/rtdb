use std::{
    collections::{btree_map::Entry, BTreeMap},
    fs::File,
    io::{BufReader, BufWriter, Seek, SeekFrom, Write},
    path::Path,
};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    manifest::{Directory, Disposal, Manifest, Segment},
    record::{self, Record},
};

mod vlog_step;

// Keep the writing descriptors through sync so delayed write failures surface.
// Bound them even for batches spanning many erasure units.
const MAX_DIRTY_FILES: usize = 64;

/// An opaque, never-reused erasure incarnation assigned by the caller.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct UnitId(pub u64);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ValueKey {
    pub unit: UnitId,
    pub key: Vec<u8>,
}

/// The offset addresses the record header. Only the payload counts towards len.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ValuePtr {
    pub segment_id: u32,
    pub offset: u64,
    pub len: u32,
    pub value_sha256: [u8; 32],
}

/// The value that goes in the LSM. The key stays in the LSM in both cases.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum StoredValue {
    Inline(Vec<u8>),
    Pointer(ValuePtr),
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub value_threshold: usize,
    /// Target size in bytes. An oversized record gets its own segment.
    pub segment_bytes: u64,
    /// A segment qualifies only when its stale byte fraction exceeds this.
    pub stale_ratio_threshold: f64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            value_threshold: 1024,
            segment_bytes: 64 * 1024 * 1024,
            stale_ratio_threshold: 0.5,
        }
    }
}

/// One exclusive writer per directory. Call sync before publishing pointers.
pub struct ValueLog {
    pub(crate) config: Config,
    pub(crate) directory: Directory,
    pub(crate) manifest: Manifest,
    pub(crate) heads: BTreeMap<UnitId, u32>,
    dirty: BTreeMap<u32, File>,
    needs_recovery: bool,
}

impl ValueLog {
    /// Initialize an empty directory or recover its last published manifest.
    pub fn open(root: impl AsRef<Path>, config: Config) -> Result<Self> {
        ensure!(config.segment_bytes > 0, "zero segment target");
        ensure!(
            (0.0..=1.0).contains(&config.stale_ratio_threshold),
            "invalid stale ratio"
        );
        let (directory, manifest) = Directory::open(root.as_ref())?;
        let heads = manifest
            .segments
            .iter()
            .map(|(&id, s)| (s.unit, id))
            .collect();
        Ok(Self {
            config,
            directory,
            manifest,
            heads,
            dirty: BTreeMap::new(),
            needs_recovery: false,
        })
    }

    pub(crate) fn ready(&self) -> Result<()> {
        ensure!(
            !self.needs_recovery,
            "reopen the value log after a write failure"
        );
        Ok(())
    }

    /// Append without publishing to the index. Inline bytes never enter the log.
    pub fn append(&mut self, key: &ValueKey, value: &[u8]) -> Result<StoredValue> {
        self.ready()?;
        ensure!(!self.manifest.erased.contains(&key.unit), "erased unit");
        if vlog_step::stays_inline(value.len(), self.config.value_threshold) {
            return Ok(StoredValue::Inline(value.to_vec()));
        }
        let digest = Sha256::digest(value).into();
        self.append_record(key, value, digest)
            .map(StoredValue::Pointer)
    }

    /// Read by key and exact pointer, including the externally stored digest.
    pub fn read(&self, key: &ValueKey, ptr: ValuePtr) -> Result<Vec<u8>> {
        self.ready()?;
        let segment = *self
            .manifest
            .segments
            .get(&ptr.segment_id)
            .context("unknown segment")?;
        ensure!(
            vlog_step::points_into(segment.unit == key.unit, ptr.offset, segment.len),
            "invalid pointer"
        );
        let mut input = BufReader::new(File::open(self.directory.path(ptr.segment_id))?);
        input.seek(SeekFrom::Start(ptr.offset))?;
        let record = Record::read(&mut input, ptr.segment_id, segment, ptr.offset)?;
        ensure!(
            vlog_step::is_asked(&record.key == key, record.ptr == ptr),
            "key or pointer mismatch"
        );
        record.read_value(&mut input)
    }

    // GC preserves pointer storage even if the inline threshold has changed.
    pub(crate) fn append_record(
        &mut self,
        key: &ValueKey,
        value: &[u8],
        value_sha256: [u8; 32],
    ) -> Result<ValuePtr> {
        let len = u32::try_from(value.len())?;
        let size = record::encoded_len(u32::try_from(key.key.len())?, len);
        let head = self.open_segment(key.unit, size);
        let (segment_id, offset) = match head {
            Some(position) => position,
            None => (
                vlog_step::next_segment(self.manifest.last_id).context("segment IDs exhausted")?,
                0,
            ),
        };
        let ptr = ValuePtr {
            segment_id,
            offset,
            len,
            value_sha256,
        };

        // A short write must never become an interior hole in a later append.
        self.needs_recovery = true;
        self.write_record(key, ptr, value, head.is_none())?;
        self.manifest.last_id = vlog_step::newest(self.manifest.last_id, segment_id);
        self.manifest.segments.insert(
            segment_id,
            Segment {
                unit: key.unit,
                len: vlog_step::end_after(offset, size),
            },
        );
        self.heads.insert(key.unit, segment_id);
        self.needs_recovery = false;
        Ok(ptr)
    }

    /// The open segment of `unit` and its end, if a record of `size` bytes still goes into it.
    fn open_segment(&self, unit: UnitId, size: u64) -> Option<(u32, u64)> {
        let id = *self.heads.get(&unit)?;
        let held = self.manifest.segments.get(&id)?.len;
        vlog_step::continued((id, held), size, self.config.segment_bytes)
    }

    /// Writes one record at the end that `ptr` names. A `fresh` segment gets its file here.
    fn write_record(
        &mut self,
        key: &ValueKey,
        ptr: ValuePtr,
        value: &[u8],
        fresh: bool,
    ) -> Result<()> {
        let held = self.dirty.contains_key(&ptr.segment_id);
        if vlog_step::makes_place(self.dirty.len(), MAX_DIRTY_FILES, held)
            && let Some((_, file)) = self.dirty.pop_first()
        {
            file.sync_all()?;
        }
        let file = match self.dirty.entry(ptr.segment_id) {
            Entry::Occupied(slot) => slot.into_mut(),
            Entry::Vacant(slot) => slot.insert(
                File::options()
                    .append(true)
                    .create_new(fresh)
                    .open(self.directory.path(ptr.segment_id))?,
            ),
        };
        ensure!(
            file.metadata()?.len() == ptr.offset,
            "unexpected segment length"
        );
        let mut out = BufWriter::new(file);
        record::write(&mut out, key, ptr, value)?;
        out.flush()?;
        Ok(())
    }

    /// Make the current append boundaries durable before an LSM write batch.
    pub fn sync(&mut self) -> Result<()> {
        self.ready()?;
        if !self.dirty.is_empty() {
            self.needs_recovery = true;
            self.checkpoint()?;
            self.needs_recovery = false;
        }
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<()> {
        for file in self.dirty.values() {
            file.sync_all()?;
        }
        self.directory.publish(&self.manifest)?;
        self.dirty.clear();
        Ok(())
    }

    pub(crate) fn retire(&mut self, ids: &[u32], disposal: Disposal) -> Result<()> {
        self.needs_recovery = true;
        for &id in ids {
            let removed = self
                .manifest
                .segments
                .remove(&id)
                .context("unknown retired segment")?;
            self.dirty.remove(&id);
            if vlog_step::loses_head(self.heads.get(&removed.unit).copied(), id) {
                self.heads.remove(&removed.unit);
            }
        }
        self.checkpoint()?;
        self.directory.discard(ids, disposal)?;
        self.needs_recovery = false;
        Ok(())
    }
}
